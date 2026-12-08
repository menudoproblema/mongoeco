from __future__ import annotations

import sqlite3

from typing import TYPE_CHECKING, Any, Protocol

from mongoeco.compat.base import uses_builtin_comparison
from mongoeco.core.bson_scalars import unwrap_bson_numeric
from mongoeco.core.json_compat import json_dumps_compact
from mongoeco.core.identity import is_valid_root_document_id
from mongoeco.core.operation_limits import enforce_deadline
from mongoeco.core.query_plan import (
    AllCondition,
    AndCondition,
    ElemMatchCondition,
    EqualsCondition,
    InCondition,
    ModCondition,
    NotCondition,
    NotInCondition,
    OrCondition,
)
from mongoeco.engines._sqlite_fast_paths import build_select_statement_with_custom_order
from mongoeco.engines.sqlite_query import index_expressions_sql
from mongoeco.engines._sqlite_identity import (
    candidate_rows_sql,
    indexed,
)
from mongoeco.engines._sqlite_read_execution import (
    compile_read_execution_plan as _sqlite_compile_read_execution_plan,
    plan_find_semantics_sync as _sqlite_plan_find_semantics_sync,
)
from mongoeco.engines.semantic_core import EngineFindSemantics, compile_find_semantics
from mongoeco.engines.sqlite_planner import SQLiteReadExecutionPlan
from mongoeco.types import (
    ExecutionLineageStep,
    Filter,
    PhysicalPlanStep,
    SortSpec,
)


if TYPE_CHECKING:
    from mongoeco.compat import MongoDialect
    from mongoeco.core.query_plan import QueryNode
    from mongoeco.types import IndexKeySpec


class _SQLiteReadRuntimeEngine(Protocol):
    def _dialect_requires_python_fallback(self, dialect: MongoDialect) -> bool: ...
    def _plan_has_array_traversing_paths(
        self, db_name: str, coll_name: str, plan: object
    ) -> bool: ...
    def _plan_requires_python_for_dbref_paths(
        self, db_name: str, coll_name: str, plan: object
    ) -> bool: ...
    def _plan_requires_python_for_array_comparisons(
        self, db_name: str, coll_name: str, plan: object
    ) -> bool: ...
    def _plan_requires_python_for_undefined(
        self, db_name: str, coll_name: str, plan: object
    ) -> bool: ...
    def _plan_requires_python_for_binary_values(
        self, db_name: str, coll_name: str, plan: object
    ) -> bool: ...
    def _plan_requires_python_for_tagged_numeric(
        self, db_name: str, coll_name: str, plan: object
    ) -> bool: ...
    def _sort_requires_python(
        self, db_name: str, coll_name: str, plan: object, sort: object | None
    ) -> bool: ...
    def _build_select_sql(
        self,
        db_name: str,
        coll_name: str,
        plan: QueryNode,
        *,
        select_clause: str,
        sort: SortSpec | None = None,
        skip: int = 0,
        limit: int | None = None,
        hint: str | IndexKeySpec | None = None,
        dialect: MongoDialect,
    ) -> tuple[str, list[object]]: ...
    def _field_has_uniform_scalar_sort_type_in_collection(
        self, db_name: str, coll_name: str, field: str
    ) -> str | None: ...
    def _storage_key(self, value: Any) -> str: ...
    def _find_scalar_fast_path_index(
        self, db_name: str, coll_name: str, field: str
    ): ...
    def _field_is_top_level_array_in_collection(
        self, db_name: str, coll_name: str, field: str
    ) -> bool: ...
    def _field_contains_real_numeric_in_collection(
        self, db_name: str, coll_name: str, field: str
    ) -> bool: ...
    def _field_contains_non_ascii_text_in_collection(
        self, db_name: str, coll_name: str, field: str
    ) -> bool: ...
    def _build_scalar_indexed_top_level_equals_sql(
        self,
        db_name: str,
        coll_name: str,
        *,
        field: str,
        value: Any,
        index_name: str,
        physical_name: str,
        limit: int | None = None,
        null_matches_undefined: bool = False,
    ) -> tuple[str, tuple[object, ...]] | None: ...
    def _build_scalar_indexed_top_level_range_sql(
        self,
        db_name: str,
        coll_name: str,
        *,
        field: str,
        value: Any,
        operator: str,
        index_name: str,
        physical_name: str,
        limit: int | None = None,
    ) -> tuple[str, tuple[object, ...]] | None: ...
    def _require_connection(self) -> sqlite3.Connection: ...
    def _plan_find_semantics_sync(
        self, db_name: str, coll_name: str, semantics: EngineFindSemantics
    ): ...


def _python_text_execution_plan(
    semantics: EngineFindSemantics,
) -> SQLiteReadExecutionPlan:
    return SQLiteReadExecutionPlan(
        semantics=semantics,
        strategy="python-text",
        execution_lineage=(
            ExecutionLineageStep(
                runtime="python", phase="scan", detail="sqlite collection scan"
            ),
            ExecutionLineageStep(
                runtime="python", phase="text", detail="classic text filter"
            ),
            ExecutionLineageStep(
                runtime="python", phase="filter", detail="semantic core"
            ),
        ),
        physical_plan=(
            PhysicalPlanStep(runtime="python", operation="scan"),
            PhysicalPlanStep(runtime="python", operation="text"),
            PhysicalPlanStep(runtime="python", operation="filter"),
        ),
        use_sql=False,
        fallback_reason="classic $text local runtime executes in Python fallback",
    )


def _predicate_expansion(plan: QueryNode) -> tuple[int, int]:
    """Count predicate terms and the membership operands expanded in SQL."""
    if isinstance(plan, (InCondition, NotInCondition)):
        return 1, len(plan.values)
    if isinstance(plan, AllCondition):
        return max(1, len(plan.values)), 0
    if isinstance(plan, (AndCondition, OrCondition)):
        terms = operands = 0
        for clause in plan.clauses:
            child_terms, child_operands = _predicate_expansion(clause)
            terms += child_terms
            operands += child_operands
        return terms, operands
    if isinstance(plan, NotCondition):
        return _predicate_expansion(plan.clause)
    if isinstance(plan, ElemMatchCondition) and plan.compiled_plan is not None:
        return _predicate_expansion(plan.compiled_plan)
    return 1, 0


_COMPACT_MEMBERSHIP_MIN = 16
_PREDICATE_DEPTH_RESERVE = 16
# The tagged-value probe binds a field, two namespace components and two tag arguments.
_TAGGED_VALUE_PROBE_PARAMETERS = 5


def _membership_fragment(engine, db_name, coll_name, semantics, node):
    """Match scalar keys on their original SQLite values with one JSON parameter."""
    if (
        len(node.values) < _COMPACT_MEMBERSHIP_MIN
        or node.field == "_id"
        or "." in node.field
        or semantics.collation
        or not uses_builtin_comparison(semantics.dialect)
    ):
        return None
    values = [unwrap_bson_numeric(item) for item in node.values]
    numeric = all(type(value) is int for value in values)
    if not numeric and not all(type(value) is str for value in values):
        return None
    uniform = engine._field_has_uniform_scalar_sort_type_in_collection(
        db_name, coll_name, node.field
    )
    if uniform != ("number" if numeric else "string"):
        return None
    kind, value = index_expressions_sql(node.field)
    # Both expressions quote the JSON path. Candidate values use a bound parameter.
    membership = f"{kind} = '' AND {value} IN (SELECT value FROM json_each(?))"  # noqa: S608
    return membership, [json_dumps_compact(values)]


def _compact_membership(engine, db_name, coll_name, semantics, *, over_budget):
    # Keep regular SQL plans for sorted or compound predicates that fit. Only a
    # mandatory $in can restrict candidates without discarding other matches.
    match semantics.query_plan:
        case InCondition() as node if not semantics.sort or over_budget:
            residual = None
        case AndCondition(clauses=(
            (InCondition() as node, EqualsCondition() as equality)
            | (EqualsCondition() as equality, InCondition() as node)
        )) if over_budget:
            residual = equality
        case _:
            return None
    fragment = _membership_fragment(engine, db_name, coll_name, semantics, node)
    if fragment is None:
        return None
    # The window belongs after the residual predicate and the BSON sort.
    python_window = residual is not None or bool(semantics.sort)
    sql, params = build_select_statement_with_custom_order(
        select_clause="document",
        from_clause="documents",
        namespace_sql="db_name = ? AND coll_name = ?",
        namespace_params=(db_name, coll_name),
        where_fragment=fragment,
        order_sql=" ORDER BY rowid",
        skip=0 if python_window else semantics.skip,
        limit=None if python_window else semantics.limit,
    )
    if len(params) > engine._require_connection().getlimit(
        sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER
    ):
        return None
    if residual is not None:
        return SQLiteReadExecutionPlan.prefilter(
            semantics, (sql, params), residual=residual,
            operation="membership", reason="scalar membership",
        )
    if semantics.sort:
        return SQLiteReadExecutionPlan.with_python_sort(semantics, sql, params)
    return SQLiteReadExecutionPlan(
        semantics=semantics,
        strategy="sql",
        use_sql=True,
        sql=sql,
        params=tuple(params),
        execution_lineage=(
            ExecutionLineageStep(
                runtime="sql", phase="filter", detail="scalar membership"
            ),
        ),
        physical_plan=(PhysicalPlanStep(runtime="sql", operation="membership"),),
    )


def _predicate_budget_excess(node, depth, variables):
    terms, operands = _predicate_expansion(node)
    if terms > 1 or operands:
        # Reserve space for the outer query and the type checks in each term.
        if terms > 1 and (
            (terms + operands) * 8 + 8 > variables
            or (depth and (terms + operands) * 2 + _PREDICATE_DEPTH_RESERVE > depth)
        ):
            return "Predicate expansion exceeds SQL budget", "predicate"
        # Each value expands to scalar + array branches and, for multikey,
        # additional index parameters. Reserve room for the enclosing SELECT.
        budget = min(32, (variables - 8) // 8)
        if depth:
            budget = min(budget, (depth - 16) // 2)
        if operands > budget:
            return "Membership expansion exceeds SQL budget", "membership"
    return None


def _identity_lookup(conn, namespace, semantics, values):
    node = semantics.query_plan
    if (
        node.field != "_id"
        or not indexed(conn)
        or not uses_builtin_comparison(semantics.dialect)
        or len(values) > conn.getlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER) - 16
        or (node.null_matches_undefined and None in values)
        or not all(is_valid_root_document_id(value) for value in values)
    ):
        return None
    statement, params = candidate_rows_sql(*namespace, values, semantics.collation)
    sql = "SELECT document FROM (" + statement + ")"  # noqa: S608 - planner SQL
    return SQLiteReadExecutionPlan.prefilter(
        semantics, (sql, params), residual=node,
        operation="identity-lookup", reason="BSON identity lookup",
    )


def compile_count_execution_plan(engine, db_name, coll_name, semantics):
    node = semantics.query_plan
    if (
        type(node) is EqualsCondition
        and node.field == "_id"
        and node.value is not None
        and not semantics.hint
        and (node.collation_sensitive or not semantics.collation)
    ):
        conn = engine._require_connection()
        depth = conn.getlimit(sqlite3.SQLITE_LIMIT_EXPR_DEPTH)
        if not depth or depth >= _PREDICATE_DEPTH_RESERVE:
            plan = _identity_lookup(
                conn, (db_name, coll_name), semantics, (node.value,)
            )
            if plan is not None:
                return plan
    return engine._compile_read_execution_plan(
        db_name, coll_name, semantics, hint=semantics.hint
    )


def compile_read_execution_plan(
    engine: _SQLiteReadRuntimeEngine,
    db_name: str,
    coll_name: str,
    semantics: EngineFindSemantics,
    *,
    select_clause: str = "document",
    hint: str | IndexKeySpec | None = None,
) -> SQLiteReadExecutionPlan:
    if semantics.text_query is not None:
        return _python_text_execution_plan(semantics)
    conn = engine._require_connection()
    depth = conn.getlimit(sqlite3.SQLITE_LIMIT_EXPR_DEPTH)
    variables = conn.getlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER)
    # Even a single array comparison nests JSON extraction, checks and a subquery.
    if (
        depth and depth < _PREDICATE_DEPTH_RESERVE
    ) or variables < _TAGGED_VALUE_PROBE_PARAMETERS:
        return SQLiteReadExecutionPlan.python_fallback(
            semantics, "Predicate expansion exceeds SQL budget", "predicate"
        )
    node = semantics.query_plan
    if isinstance(node, InCondition) and not hint and select_clause == "document":
        plan = _identity_lookup(conn, (db_name, coll_name), semantics, node.values)
        if plan is not None:
            return plan
    excess = _predicate_budget_excess(node, depth, variables)
    if not hint and select_clause == "document":
        compact = _compact_membership(
            engine, db_name, coll_name, semantics, over_budget=excess is not None,
        )
        if compact is not None:
            return compact
    if excess is not None:
        return SQLiteReadExecutionPlan.python_fallback(semantics, *excess)
    execution = _sqlite_compile_read_execution_plan(
        db_name=db_name,
        coll_name=coll_name,
        semantics=semantics,
        select_clause=select_clause,
        hint=hint,
        dialect_requires_python_fallback=engine._dialect_requires_python_fallback,
        plan_has_array_traversing_paths=engine._plan_has_array_traversing_paths,
        plan_requires_python_for_dbref_paths=engine._plan_requires_python_for_dbref_paths,
        plan_requires_python_for_array_comparisons=engine._plan_requires_python_for_array_comparisons,
        plan_requires_python_for_undefined=engine._plan_requires_python_for_undefined,
        plan_requires_python_for_binary_values=engine._plan_requires_python_for_binary_values,
        plan_requires_python_for_tagged_numeric=engine._plan_requires_python_for_tagged_numeric,
        sort_requires_python=engine._sort_requires_python,
        build_select_sql=engine._build_select_sql,
    )
    if len(execution.params) > variables:
        execution = SQLiteReadExecutionPlan.python_fallback(
            semantics, "Bound parameters exceed SQL budget", "predicate"
        )
    return execution


def plan_find_semantics_sync(
    engine: _SQLiteReadRuntimeEngine,
    db_name: str,
    coll_name: str,
    semantics: EngineFindSemantics,
):
    if semantics.text_query is not None:
        lineage = [
            ExecutionLineageStep(
                runtime="python", phase="scan", detail="sqlite collection scan"
            ),
            ExecutionLineageStep(
                runtime="python", phase="text", detail="classic text filter"
            ),
            ExecutionLineageStep(
                runtime="python", phase="filter", detail="semantic core"
            ),
        ]
        if semantics.sort:
            lineage.append(
                ExecutionLineageStep(
                    runtime="python", phase="sort", detail="semantic core"
                )
            )
        if semantics.projection is not None:
            lineage.append(
                ExecutionLineageStep(
                    runtime="python", phase="project", detail="semantic core"
                )
            )
        if semantics.skip or semantics.limit is not None:
            lineage.append(
                ExecutionLineageStep(
                    runtime="python", phase="slice", detail="semantic core"
                )
            )
        return SQLiteReadExecutionPlan(
            semantics=semantics,
            strategy="python-text",
            execution_lineage=tuple(lineage),
            physical_plan=(
                PhysicalPlanStep(runtime="python", operation="scan"),
                PhysicalPlanStep(runtime="python", operation="text"),
                PhysicalPlanStep(runtime="python", operation="filter"),
                *(
                    (PhysicalPlanStep(runtime="python", operation="sort"),)
                    if semantics.sort
                    else ()
                ),
                *(
                    (PhysicalPlanStep(runtime="python", operation="project"),)
                    if semantics.projection is not None
                    else ()
                ),
                *(
                    (PhysicalPlanStep(runtime="python", operation="slice"),)
                    if semantics.skip or semantics.limit is not None
                    else ()
                ),
            ),
            use_sql=False,
            fallback_reason="classic $text local runtime executes in Python fallback",
        )
    if not uses_builtin_comparison(semantics.dialect):
        return engine._compile_read_execution_plan(
            db_name, coll_name, semantics, hint=semantics.hint
        )
    if isinstance(
        semantics.query_plan, ModCondition
    ) and engine._plan_requires_python_for_tagged_numeric(
        db_name, coll_name, semantics.query_plan
    ):
        return engine._compile_read_execution_plan(
            db_name, coll_name, semantics, hint=semantics.hint
        )
    execution = _sqlite_plan_find_semantics_sync(
        db_name=db_name,
        coll_name=coll_name,
        semantics=semantics,
        storage_key_for_id=engine._storage_key,
        find_scalar_fast_path_index=lambda current_db_name, current_coll_name, field: (
            engine._find_scalar_fast_path_index(
                current_db_name,
                current_coll_name,
                field,
            )
        ),
        field_is_top_level_array_in_collection=lambda current_db_name, current_coll_name, field: (
            engine._field_is_top_level_array_in_collection(
                current_db_name,
                current_coll_name,
                field,
            )
        ),
        field_contains_real_numeric_in_collection=lambda current_db_name, current_coll_name, field: (
            engine._field_contains_real_numeric_in_collection(
                current_db_name,
                current_coll_name,
                field,
            )
        ),
        field_contains_non_ascii_text_in_collection=lambda current_db_name, current_coll_name, field: (
            engine._field_contains_non_ascii_text_in_collection(
                current_db_name,
                current_coll_name,
                field,
            )
        ),
        build_equals_sql=lambda current_db_name, current_coll_name, value, index_name, physical_name, limit, null_matches_undefined: (
            engine._build_scalar_indexed_top_level_equals_sql(
                current_db_name,
                current_coll_name,
                field=semantics.query_plan.field,
                value=value,
                index_name=index_name,
                physical_name=physical_name,
                limit=limit,
                null_matches_undefined=null_matches_undefined,
            )
        ),
        build_range_sql=lambda current_db_name, current_coll_name, value, operator, index_name, physical_name, limit: (
            engine._build_scalar_indexed_top_level_range_sql(
                current_db_name,
                current_coll_name,
                field=semantics.query_plan.field,
                value=value,
                operator=operator,
                index_name=index_name,
                physical_name=physical_name,
                limit=limit,
            )
        ),
        compile_read_plan=lambda current_semantics, current_hint: (
            engine._compile_read_execution_plan(
                db_name,
                coll_name,
                current_semantics,
                hint=current_hint,
            )
        ),
    )
    if len(execution.params) > engine._require_connection().getlimit(
        sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER
    ):
        return SQLiteReadExecutionPlan.python_fallback(
            semantics, "Bound parameters exceed SQL budget", "predicate"
        )
    return execution


def explain_query_plan_sync(
    engine: _SQLiteReadRuntimeEngine,
    db_name: str,
    coll_name: str,
    semantics_or_filter_spec: EngineFindSemantics | Filter | None = None,
    *,
    plan: QueryNode | None = None,
    sort: SortSpec | None = None,
    skip: int = 0,
    limit: int | None = None,
    hint: str | IndexKeySpec | None = None,
    max_time_ms: int | None = None,
    dialect: MongoDialect | None = None,
) -> list[str]:
    semantics = (
        semantics_or_filter_spec
        if isinstance(semantics_or_filter_spec, EngineFindSemantics)
        else compile_find_semantics(
            semantics_or_filter_spec,
            plan=plan,
            sort=sort,
            skip=skip,
            limit=limit,
            hint=hint,
            max_time_ms=max_time_ms,
            dialect=dialect,
        )
    )
    deadline = semantics.deadline
    conn = engine._require_connection()
    enforce_deadline(deadline)
    execution_plan = engine._plan_find_semantics_sync(
        db_name,
        coll_name,
        semantics,
    )
    sql, params = execution_plan.require_sql()
    rows = conn.execute(f"EXPLAIN QUERY PLAN {sql}", tuple(params)).fetchall()
    enforce_deadline(deadline)
    return [str(row[3]) for row in rows]
