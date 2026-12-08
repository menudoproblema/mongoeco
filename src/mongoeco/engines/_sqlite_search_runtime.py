from __future__ import annotations

import math
import sqlite3
import time
import uuid

from copy import deepcopy
from dataclasses import dataclass
from functools import partial
from typing import TYPE_CHECKING, Any, Protocol

from mongoeco.compat import MONGODB_DIALECT_70
from mongoeco.core.bson_ordering import bson_engine_key
from mongoeco.core.filtering import _lazy_filter_predicate
from mongoeco.core.operation_limits import enforce_deadline, operation_deadline
from mongoeco.core.paths import get_document_value
from mongoeco.core.runtime_metadata import RuntimeDocumentState
from mongoeco.core.search import (
    VECTOR_SEARCH_SCORE_FIELD,
    MaterializedSearchDocument,
    SearchAutocompleteQuery,
    SearchCompoundQuery,
    SearchEqualsQuery,
    SearchExistsQuery,
    SearchInQuery,
    SearchNearQuery,
    SearchPhraseQuery,
    SearchQuery,
    SearchRangeQuery,
    SearchStageOptions,
    SearchTextQuery,
    SearchVectorQuery,
    SearchWildcardQuery,
    attach_vector_search_score,
    build_search_count_result,
    build_search_index_document,
    compile_search_stage,
    is_text_search_query,
    iter_searchable_text_entries,
    matches_search_query,
    materialize_search_document,
    score_vector_document,
    search_query_explain_details,
    search_query_for_counting,
    sqlite_fts5_query,
    vector_field_paths,
)
from mongoeco.core.search_filter_prefilter import (
    evaluate_candidate_filter,
    flatten_candidate_filter_clauses,
    supports_mql_candidate_prefilter,
)
from mongoeco.core.search_models import (
    SearchCollectorPlan,
    SearchExecutionMetric,
    SearchExplainVerbosity,
    SearchFacetBucket,
    SearchFacetDefinition,
    SearchFacetResult,
    SearchMetadata,
    SearchMetricDomain,
    SearchMetricExactness,
    SearchMetricName,
)
from mongoeco.engines._shared_search_admin import (
    ensure_search_index_query_supported,
)
from mongoeco.engines._sqlite_catalog import (
    load_search_index_rows as _sqlite_load_search_index_rows,
)
from mongoeco.engines._sqlite_compound_prefilter import (
    clause_search_paths as _compound_clause_search_paths,
    compound_clause_candidate_state as _compound_clause_candidate_state,
    describe_compound_prefilter as _describe_compound_prefilter,
    document_for_search_path as _compound_document_for_search_path,
    downstream_filter_implies_clause as _compound_downstream_filter_implies_clause,
    sqlite_compound_candidate_plan as _sqlite_compound_candidate_plan,
    textual_search_field_types as _compound_textual_search_field_types,
)
from mongoeco.engines._sqlite_compound_ranking import (
    exact_candidateable_should_scores as _compound_exact_candidateable_should_scores,
    load_materialized_search_documents_by_storage_key as _compound_load_materialized_search_documents_by_storage_key,
    load_search_entries_by_storage_key as _compound_load_search_entries_by_storage_key,
    materialized_search_document_from_entries as _compound_materialized_search_document_from_entries,
    materialized_search_entry_cache_bucket as _compound_materialized_search_entry_cache_bucket,
    prefilter_candidate_storage_keys_by_matched_should as _compound_prefilter_candidate_storage_keys_by_matched_should,
    prune_candidate_storage_keys_for_topk as _compound_prune_candidate_storage_keys_for_topk,
    prune_candidate_storage_keys_with_candidateable_ranking as _compound_prune_candidate_storage_keys_with_candidateable_ranking,
    rank_compound_candidate_storage_keys_from_entries as _compound_rank_candidate_storage_keys_from_entries,
    sort_search_documents_for_query as _compound_sort_search_documents_for_query,
)
from mongoeco.engines._sqlite_connection import SQLiteConnection, sqlite_read_scope
from mongoeco.engines._sqlite_read_ops import (
    search_documents as _sqlite_search_documents,
)
from mongoeco.engines._sqlite_search_admin import (
    create_search_index as _sqlite_create_search_index,
    drop_search_index as _sqlite_drop_search_index,
    list_search_index_documents as _sqlite_list_search_index_documents,
    update_search_index as _sqlite_update_search_index,
)
from mongoeco.engines._sqlite_search_backend import (
    decide_sqlite_search_backend,
)
from mongoeco.engines._sqlite_vector_backend import (
    SQLiteVectorBackendState,
    build_sqlite_vector_backend,
    require_vector_backend,
    search_sqlite_vector_backend,
    vector_backend_stats_document,
    vector_filter_candidate_storage_keys,
)
from mongoeco.errors import OperationFailure
from mongoeco.types import (
    Document,
    QueryPlanExplanation,
    SearchIndexDefinition,
    SearchIndexDocument,
)


if TYPE_CHECKING:
    from mongoeco.core.search_execution import SearchRequest

if TYPE_CHECKING:
    from mongoeco.core.operation_context import OperationContext
    from mongoeco.session import ClientSession


class _SQLiteSearchRuntimeEngine(Protocol):
    _path: str
    _simulate_search_index_latency: float
    _ensured_search_backends: set[str]
    _vector_search_backends: dict[tuple[str, str], SQLiteVectorBackendState]
    _materialized_search_entry_cache: dict[
        tuple[str, str, str, int],
        dict[
            str,
            tuple[tuple[tuple[str, str], ...], MaterializedSearchDocument],
        ],
    ]

    def _load_search_index_rows(
        self,
        db_name: str,
        coll_name: str,
        *,
        name: str | None = None,
    ) -> list[tuple[SearchIndexDefinition, str | None, float | None]]: ...
    def _expired_keys_in_read_view(self, conn, db_name, coll_name, now) -> set[str]: ...
    def _require_connection(
        self,
        context: ClientSession | None = None,
    ) -> sqlite3.Connection: ...
    def _quote_identifier(self, identifier: str) -> str: ...
    def _load_documents(
        self,
        db_name: str,
        coll_name: str,
    ) -> list[tuple[str, Document]]: ...
    def _load_documents_by_storage_keys(
        self,
        db_name: str,
        coll_name: str,
        storage_keys: list[str],
    ) -> dict[str, Document]: ...
    def _sqlite_table_exists(
        self,
        conn: sqlite3.Connection,
        table_name: str,
    ) -> bool: ...
    def _supports_fts5(self, conn: sqlite3.Connection) -> bool: ...
    def _physical_search_index_name(
        self,
        db_name: str,
        coll_name: str,
        index_name: str,
    ) -> str: ...
    def _search_backend_version(self, db_name: str, coll_name: str) -> int: ...
    def _mark_search_backend_changed(
        self,
        db_name: str,
        coll_name: str,
    ) -> None: ...
    def _ensure_collection_row(
        self,
        conn: sqlite3.Connection,
        db_name: str,
        coll_name: str,
    ) -> None: ...
    def _begin_write(
        self,
        conn: sqlite3.Connection,
        context: ClientSession | None,
    ) -> None: ...
    def _commit_write(
        self,
        conn: sqlite3.Connection,
        context: ClientSession | None,
    ) -> None: ...
    def _rollback_write(
        self,
        conn: sqlite3.Connection,
        context: ClientSession | None,
    ) -> None: ...
    def _bind_connection(self, conn: sqlite3.Connection) -> Any: ...


@dataclass(frozen=True, slots=True)
class SQLiteSearchMetadataPushdown:
    metadata: SearchMetadata
    query_matches: SearchExecutionMetric
    candidate_count: int
    collector_count: int


def _vector_filter_residual_description(
    filter_spec: dict[str, object] | None,
    vector_filter_description: dict[str, object] | None,
) -> dict[str, object] | None:
    if filter_spec is None:
        return None
    if vector_filter_description is None:
        return {
            "required": True,
            "reason": "filter-not-candidateable",
            "candidateable": False,
            "exact": False,
            "spec": deepcopy(filter_spec),
        }
    residual_required = not bool(vector_filter_description.get("exact"))
    return {
        "required": residual_required,
        "reason": (
            None
            if not residual_required
            else (
                "unsupported-clauses"
                if int(vector_filter_description.get("unsupportedClauseCount", 0)) > 0
                else "non-exact-prefilter"
            )
        ),
        "candidateable": bool(vector_filter_description.get("candidateable")),
        "exact": bool(vector_filter_description.get("exact")),
        "supportedClauseCount": int(
            vector_filter_description.get("supportedClauseCount", 0),
        ),
        "unsupportedClauseCount": int(
            vector_filter_description.get("unsupportedClauseCount", 0),
        ),
        "spec": deepcopy(filter_spec),
    }


def _vector_filter_mode(
    filter_spec: dict[str, object] | None,
    vector_filter_description: dict[str, object] | None,
) -> str | None:
    if filter_spec is None:
        return None
    if vector_filter_description is None:
        return "post-candidate"
    if bool(vector_filter_description.get("exact")):
        return "candidate-prefilter"
    return "candidate-prefilter+post-candidate"


def _safe_ratio(
    numerator: int | None,
    denominator: int | None,
) -> float | None:
    if numerator is None or denominator is None or denominator <= 0:
        return None
    return float(numerator) / float(denominator)


def _prefilter_intersection_summary(
    *,
    query_filter_applied: bool,
    downstream_filter_applied: bool,
    query_prefilter_candidate_count: int | None,
    downstream_prefilter_candidate_count: int | None,
    combined_prefilter_candidate_count: int | None,
) -> dict[str, object]:
    mode = (
        "intersection"
        if query_filter_applied and downstream_filter_applied
        else (
            "query-only"
            if query_filter_applied
            else "downstream-only"
            if downstream_filter_applied
            else "none"
        )
    )
    query_reduction_count = (
        max(
            0,
            query_prefilter_candidate_count - combined_prefilter_candidate_count,
        )
        if query_filter_applied
        and query_prefilter_candidate_count is not None
        and combined_prefilter_candidate_count is not None
        else None
    )
    downstream_reduction_count = (
        max(
            0,
            downstream_prefilter_candidate_count - combined_prefilter_candidate_count,
        )
        if downstream_filter_applied
        and downstream_prefilter_candidate_count is not None
        and combined_prefilter_candidate_count is not None
        else None
    )
    intersection_gain_count = (
        max(
            0,
            min(
                query_prefilter_candidate_count,
                downstream_prefilter_candidate_count,
            )
            - combined_prefilter_candidate_count,
        )
        if query_filter_applied
        and downstream_filter_applied
        and query_prefilter_candidate_count is not None
        and downstream_prefilter_candidate_count is not None
        and combined_prefilter_candidate_count is not None
        else None
    )
    return {
        "mode": mode,
        "queryPrefilterCandidateCount": query_prefilter_candidate_count,
        "downstreamPrefilterCandidateCount": downstream_prefilter_candidate_count,
        "combinedPrefilterCandidateCount": combined_prefilter_candidate_count,
        "queryReductionCount": query_reduction_count,
        "downstreamReductionCount": downstream_reduction_count,
        "queryReductionRatio": _safe_ratio(
            query_reduction_count,
            query_prefilter_candidate_count,
        ),
        "downstreamReductionRatio": _safe_ratio(
            downstream_reduction_count,
            downstream_prefilter_candidate_count,
        ),
        "intersectionGainCount": intersection_gain_count,
        "intersectionGainRatio": _safe_ratio(
            intersection_gain_count,
            (
                min(
                    query_prefilter_candidate_count,
                    downstream_prefilter_candidate_count,
                )
                if query_prefilter_candidate_count is not None
                and downstream_prefilter_candidate_count is not None
                else None
            ),
        ),
    }


def _vector_pruning_summary(
    *,
    documents_scanned: int | None,
    prefilter_candidate_count: int | None,
    candidates_evaluated: int | None,
    post_candidate_filtered_count: int | None,
    min_score_filtered_count: int | None,
) -> dict[str, object] | None:
    if (
        documents_scanned is None
        and prefilter_candidate_count is None
        and candidates_evaluated is None
    ):
        return None
    prefilter_pruned_count = (
        max(0, documents_scanned - prefilter_candidate_count)
        if documents_scanned is not None and prefilter_candidate_count is not None
        else None
    )
    candidates_skipped_before_evaluation = (
        max(0, prefilter_candidate_count - candidates_evaluated)
        if prefilter_candidate_count is not None and candidates_evaluated is not None
        else None
    )
    return {
        "documentsScanned": documents_scanned,
        "prefilterCandidateCount": prefilter_candidate_count,
        "prefilterPrunedCount": prefilter_pruned_count,
        "prefilterPrunedRatio": _safe_ratio(
            prefilter_pruned_count,
            documents_scanned,
        ),
        "candidatesEvaluated": candidates_evaluated,
        "candidatesSkippedBeforeEvaluation": candidates_skipped_before_evaluation,
        "candidateEvaluationRatio": _safe_ratio(
            candidates_evaluated,
            prefilter_candidate_count,
        ),
        "postCandidateFilteredCount": post_candidate_filtered_count,
        "postCandidateFilteredRatio": _safe_ratio(
            post_candidate_filtered_count,
            candidates_evaluated,
        ),
        "minScoreFilteredCount": min_score_filtered_count,
        "minScoreFilteredRatio": _safe_ratio(
            min_score_filtered_count,
            candidates_evaluated,
        ),
    }


def _prefilter_source(
    *,
    source: str,
    filter_spec: dict[str, object] | None,
    filter_description: dict[str, object] | None,
) -> dict[str, object] | None:
    if filter_spec is None:
        return None
    return {
        "source": source,
        "candidateable": bool(
            filter_description and filter_description.get("candidateable"),
        ),
        "exact": bool(filter_description and filter_description.get("exact")),
        "supportedPaths": (
            list(filter_description.get("supportedPaths", []))
            if filter_description is not None
            else []
        ),
        "supportedOperators": (
            list(filter_description.get("supportedOperators", []))
            if filter_description is not None
            else []
        ),
    }


def load_search_index_rows(
    engine: _SQLiteSearchRuntimeEngine,
    db_name: str,
    coll_name: str,
    *,
    name: str | None = None,
) -> list[tuple[SearchIndexDefinition, str | None, float | None]]:
    return _sqlite_load_search_index_rows(
        engine._require_connection(),
        db_name,
        coll_name,
        name=name,
    )


def load_search_indexes(
    engine: _SQLiteSearchRuntimeEngine,
    db_name: str,
    coll_name: str,
) -> list[SearchIndexDefinition]:
    return [
        definition
        for definition, _physical_name, _ready_at_epoch in engine._load_search_index_rows(
            db_name,
            coll_name,
        )
    ]


def pending_search_index_ready_at(
    engine: _SQLiteSearchRuntimeEngine,
) -> float | None:
    if engine._simulate_search_index_latency <= 0:
        return None
    return time.time() + engine._simulate_search_index_latency


def search_index_is_ready_sync(ready_at_epoch: float | None) -> bool:
    return ready_at_epoch is None or time.time() >= ready_at_epoch


def drop_search_backend_sync(
    engine: _SQLiteSearchRuntimeEngine,
    conn: sqlite3.Connection,
    physical_name: str | None,
) -> None:
    if not physical_name:
        return
    conn.execute(
        f"DROP TABLE IF EXISTS {engine._quote_identifier(physical_name)}",
    )
    engine._ensured_search_backends.discard(physical_name)
    stale_keys = [
        key
        for key, state in engine._vector_search_backends.items()
        if state.physical_name == physical_name
    ]
    for key in stale_keys:
        engine._vector_search_backends.pop(key, None)


def ensure_search_backend_sync(
    engine: _SQLiteSearchRuntimeEngine,
    conn: sqlite3.Connection,
    db_name: str,
    coll_name: str,
    definition: SearchIndexDefinition,
    physical_name: str | None,
) -> str | None:
    resolved_physical_name = physical_name or engine._physical_search_index_name(
        db_name,
        coll_name,
        definition.name,
    )
    if definition.index_type == "vectorSearch":
        return resolved_physical_name
    if definition.index_type != "search":
        return None
    if not engine._supports_fts5(conn):
        return resolved_physical_name
    if (
        resolved_physical_name in engine._ensured_search_backends
        and engine._sqlite_table_exists(conn, resolved_physical_name)
    ):
        return resolved_physical_name
    had_transaction = conn.in_transaction
    conn.execute(
        f"""
        CREATE VIRTUAL TABLE IF NOT EXISTS {engine._quote_identifier(resolved_physical_name)}
        USING fts5(storage_key UNINDEXED, field_path UNINDEXED, content, tokenize='unicode61')
        """,
    )
    conn.execute(
        f"DELETE FROM {engine._quote_identifier(resolved_physical_name)}",
    )
    rows: list[tuple[str, str, str]] = []
    for storage_key, document in engine._load_documents(db_name, coll_name):
        rows.extend(
            (storage_key, field_path, content)
            for field_path, content in iter_searchable_text_entries(
                document,
                definition,
            )
        )
    if rows:
        conn.executemany(
            f"""
            INSERT INTO {engine._quote_identifier(resolved_physical_name)} (
                storage_key, field_path, content
            ) VALUES (?, ?, ?)
            """,
            rows,
        )
    if not had_transaction and conn.in_transaction:
        conn.commit()
    engine._ensured_search_backends.add(resolved_physical_name)
    return resolved_physical_name


def _read_search_backend(engine, conn, definition, physical_name):
    """Use a committed FTS table without rebuilding it inside a reader."""
    if definition.index_type == "vectorSearch" or (
        physical_name and engine._sqlite_table_exists(conn, physical_name)
    ):
        return physical_name
    # Older databases without an FTS table can still use the semantic scan.
    return None


def _expired_search_keys(engine, conn, db_name, coll_name, operation_context):
    if operation_context is None:
        return set()
    return engine._expired_keys_in_read_view(
        conn, db_name, coll_name, operation_context.expressions.ttl_now,
    )


def _load_candidate_documents(
    engine: _SQLiteSearchRuntimeEngine,
    db_name: str,
    coll_name: str,
    storage_keys: list[str],
) -> list[tuple[str, Document]]:
    if not storage_keys:
        return []
    documents = engine._load_documents_by_storage_keys(
        db_name,
        coll_name,
        storage_keys,
    )
    return [
        (storage_key, documents[storage_key])
        for storage_key in storage_keys
        if storage_key in documents
    ]


def _intersect_storage_key_lists(lists: list[list[str]]) -> list[str]:
    if not lists:
        return []
    allowed = set(lists[0])
    for values in lists[1:]:
        allowed &= set(values)
    return [storage_key for storage_key in lists[0] if storage_key in allowed]


def _union_storage_key_lists(lists: list[list[str]]) -> list[str]:
    seen: set[str] = set()
    ordered: list[str] = []
    for values in lists:
        for storage_key in values:
            if storage_key in seen:
                continue
            seen.add(storage_key)
            ordered.append(storage_key)
    return ordered


def _storage_keys_with_minimum_frequency(
    lists: list[list[str]],
    minimum: int,
) -> list[str]:
    if minimum <= 1:
        return _union_storage_key_lists(lists)
    counts: dict[str, int] = {}
    order: dict[str, int] = {}
    for values in lists:
        for storage_key in values:
            counts[storage_key] = counts.get(storage_key, 0) + 1
            order.setdefault(storage_key, len(order))
    return [
        storage_key
        for storage_key, count in sorted(
            counts.items(),
            key=lambda item: order[item[0]],
        )
        if count >= minimum
    ]


def _sqlite_leaf_candidate_storage_keys(
    engine: _SQLiteSearchRuntimeEngine,
    conn: sqlite3.Connection,
    *,
    physical_name: str,
    query: (
        SearchTextQuery
        | SearchPhraseQuery
        | SearchAutocompleteQuery
        | SearchWildcardQuery
        | SearchExistsQuery
    ),
    limit: int | None = None,
) -> tuple[list[str] | None, str | None, bool]:
    if isinstance(query, SearchExistsQuery):
        # Text postings omit null, empty arrays and objects, but search-v1 exists
        # is field presence. No subset of those postings proves a safe candidate.
        return None, None, False
    sql: str
    params: list[object]
    if isinstance(query, SearchAutocompleteQuery) and query.fuzzy_max_edits > 0:
        sql = f"SELECT DISTINCT storage_key FROM {engine._quote_identifier(physical_name)}"
        params = []
        backend = "fts5-path"
        exact = False
    elif isinstance(
        query,
        (SearchTextQuery, SearchPhraseQuery, SearchAutocompleteQuery),
    ):
        sql = (
            f"SELECT DISTINCT storage_key FROM {engine._quote_identifier(physical_name)} "
            "WHERE content MATCH ?"
        )
        params = [sqlite_fts5_query(query)]
        backend = "fts5"
        exact = not isinstance(query, SearchPhraseQuery) or query.slop == 0
    elif query.allow_analyzed_field:
        # The remaining leaf is wildcard. Token fallback cannot be represented
        # as a single SQLite GLOB predicate over raw content.
        sql = f"SELECT DISTINCT storage_key FROM {engine._quote_identifier(physical_name)}"
        params = []
        backend = "fts5-path"
        exact = False
    else:
        sql = (
            f"SELECT DISTINCT storage_key FROM {engine._quote_identifier(physical_name)} "
            "WHERE lower(content) GLOB ?"
        )
        params = [query.normalized_pattern]
        backend = "fts5-glob"
        exact = True
    if query.paths is not None:
        path_clauses: list[str] = []
        for path in query.paths:
            path_clauses.append("(field_path = ? OR field_path LIKE ?)")
            params.extend([path, f"{path}.%"])
        clause = " OR ".join(path_clauses)
        sql = (
            f"{sql} WHERE ({clause})"
            if " WHERE " not in sql
            else f"{sql} AND ({clause})"
        )
    if limit is not None:
        sql = f"{sql} LIMIT ?"
        params.append(limit)
    return (
        [row[0] for row in conn.execute(sql, tuple(params)).fetchall()],
        backend,
        exact,
    )


def _sqlite_candidate_storage_keys_for_query(  # noqa: PLR0913
    engine: _SQLiteSearchRuntimeEngine,
    conn: sqlite3.Connection,
    *,
    physical_name: str | None,
    query: SearchQuery,
    definition: SearchIndexDefinition | None = None,
    limit: int | None = None,
) -> tuple[list[str] | None, str | None, bool]:
    # Keeping the execution dependencies explicit is clearer than wrapping this
    # private recursive planner primitive in a one-use parameter object.
    if physical_name is None or not engine._sqlite_table_exists(
        conn,
        physical_name,
    ):
        return None, None, False
    if isinstance(
        query,
        (
            SearchTextQuery,
            SearchPhraseQuery,
            SearchAutocompleteQuery,
            SearchWildcardQuery,
            SearchExistsQuery,
        ),
    ):
        return _sqlite_leaf_candidate_storage_keys(
            engine,
            conn,
            physical_name=physical_name,
            query=query,
            limit=limit,
        )
    if isinstance(query, SearchCompoundQuery):
        if definition is None:
            return None, None, False
        candidates, backend, exact, _should_candidates, _non_candidateable = (
            _sqlite_compound_candidate_state(
                engine,
                conn,
                physical_name=physical_name,
                definition=definition,
                query=query,
            )
        )
        return candidates, backend, exact
    if isinstance(
        query,
        (SearchInQuery, SearchEqualsQuery, SearchRangeQuery, SearchNearQuery),
    ):
        return None, None, False
    return None, None, False


def _sqlite_compound_candidate_state(
    engine: _SQLiteSearchRuntimeEngine,
    conn: sqlite3.Connection,
    *,
    physical_name: str | None,
    definition: SearchIndexDefinition,
    query: SearchCompoundQuery,
    downstream_filter_storage_keys: list[str] | None = None,
    downstream_filter_spec: dict[str, object] | None = None,
    downstream_filter_exact: bool = False,
) -> tuple[list[str] | None, str | None, bool, list[list[str]], int]:
    plan = _sqlite_compound_candidate_plan(
        definition,
        query,
        candidate_resolver=lambda clause: _sqlite_candidate_storage_keys_for_query(
            engine,
            conn,
            physical_name=physical_name,
            query=clause,
        ),
        must_not_resolver=lambda clause: _sqlite_candidate_storage_keys_for_query(
            engine,
            conn,
            physical_name=physical_name,
            query=clause,
            definition=definition,
        ),
        downstream_filter_storage_keys=downstream_filter_storage_keys,
        downstream_filter_spec=downstream_filter_spec,
        downstream_filter_exact=downstream_filter_exact,
    )
    return plan.to_legacy_tuple()


def _textual_search_field_types(
    definition: SearchIndexDefinition,
) -> dict[str, str]:
    return _compound_textual_search_field_types(definition)


def _flatten_downstream_filter_clauses(
    filter_spec: dict[str, object],
) -> list[tuple[str, object]] | None:
    clauses = flatten_candidate_filter_clauses(filter_spec)
    return list(clauses) if clauses is not None else None


def _document_for_search_path(path: str, value: object) -> Document:
    return _compound_document_for_search_path(path, value)


def _clause_search_paths(clause: SearchQuery) -> tuple[str, ...] | None:
    return _compound_clause_search_paths(clause)


def _downstream_filter_implies_clause(
    clause: SearchQuery,
    *,
    definition: SearchIndexDefinition,
    filter_spec: dict[str, object] | None,
) -> tuple[str | None, list[object] | None]:
    return _compound_downstream_filter_implies_clause(
        clause,
        definition=definition,
        filter_spec=filter_spec,
    )


def _sqlite_candidate_state_for_compound_clause(
    engine: _SQLiteSearchRuntimeEngine,
    conn: sqlite3.Connection,
    *,
    physical_name: str | None,
    definition: SearchIndexDefinition,
    clause: SearchQuery,
    downstream_filter_storage_keys: list[str] | None,
    downstream_filter_spec: dict[str, object] | None,
    downstream_filter_exact: bool,
) -> tuple[list[str] | None, str | None, bool, dict[str, object] | None]:
    storage_keys, backend, clause_exact, refinement = _compound_clause_candidate_state(
        definition=definition,
        clause=clause,
        candidate_resolver=lambda query: _sqlite_candidate_storage_keys_for_query(
            engine,
            conn,
            physical_name=physical_name,
            query=query,
        ),
        downstream_filter_storage_keys=downstream_filter_storage_keys,
        downstream_filter_spec=downstream_filter_spec,
        downstream_filter_exact=downstream_filter_exact,
    )
    return (
        storage_keys,
        backend,
        clause_exact,
        refinement.to_dict() if refinement is not None else None,
    )


def _sqlite_candidate_storage_keys_for_downstream_filter(
    engine: _SQLiteSearchRuntimeEngine,
    conn: sqlite3.Connection,
    *,
    physical_name: str | None,
    definition: SearchIndexDefinition,
    filter_spec: dict[str, object] | None,
) -> tuple[list[str] | None, dict[str, object] | None]:
    if (
        physical_name is None
        or filter_spec is None
        or not engine._sqlite_table_exists(conn, physical_name)
    ):
        return None, None
    field_types = _textual_search_field_types(definition)
    candidate_result = evaluate_candidate_filter(
        filter_spec,
        all_candidates=(),
        clause_resolver=lambda path, clause: (
            _candidate_storage_keys_for_downstream_clause(
                engine,
                conn,
                physical_name,
                path=path,
                clause=clause,
                field_types=field_types,
            )
        ),
    )
    if candidate_result is None:
        return None, {
            "spec": deepcopy(filter_spec),
            "candidateable": False,
            "exact": False,
            "backend": None,
            "supportedPaths": [],
            "supportedClauseCount": 0,
            "unsupportedClauseCount": 1,
            "supportedOperators": [],
            "booleanShape": None,
        }
    if candidate_result.matches is None:
        return None, {
            "spec": deepcopy(filter_spec),
            "candidateable": False,
            "exact": False,
            "backend": None,
            "supportedPaths": list(candidate_result.plan.supported_paths),
            "supportedClauseCount": candidate_result.plan.supported_clause_count,
            "unsupportedClauseCount": candidate_result.plan.unsupported_clause_count,
            "supportedOperators": list(
                candidate_result.plan.supported_operators,
            ),
            "booleanShape": candidate_result.plan.shape,
        }
    return list(candidate_result.matches), candidate_result.to_metadata(
        backend="fts5-downstream-filter",
    )


def _candidate_storage_keys_for_downstream_filter_node(
    engine: _SQLiteSearchRuntimeEngine | None,
    conn: sqlite3.Connection | None,
    physical_name: str | None,
    *,
    filter_spec: dict[str, object],
    field_types: dict[str, str],
    return_clauses_only: bool = False,
) -> dict[str, object] | None:
    clauses = flatten_candidate_filter_clauses(filter_spec)
    if clauses is None:
        return None
    if return_clauses_only:
        return {
            "clauses": list(clauses),
            "keys": None,
            "supported_paths": [],
            "supported_operators": [],
            "supported_clause_count": 0,
            "unsupported_clause_count": 0,
            "exact": True,
            "shape": None,
        }
    all_candidates: tuple[str, ...] = ()
    result = evaluate_candidate_filter(
        filter_spec,
        all_candidates=all_candidates,
        clause_resolver=lambda path, clause: (
            _candidate_storage_keys_for_downstream_clause(
                engine,
                conn,
                physical_name,
                path=path,
                clause=clause,
                field_types=field_types,
            )
        ),
    )
    if result is None:
        return None
    plan = result.plan
    return {
        "clauses": list(clauses),
        "keys": list(result.matches) if result.matches is not None else None,
        "supported_paths": list(plan.supported_paths),
        "supported_operators": list(plan.supported_operators),
        "supported_clause_count": plan.supported_clause_count,
        "unsupported_clause_count": plan.unsupported_clause_count,
        "exact": plan.exact,
        "shape": plan.shape,
    }


def _candidate_storage_keys_for_downstream_clause(
    engine: _SQLiteSearchRuntimeEngine | None,
    conn: sqlite3.Connection | None,
    physical_name: str | None,
    *,
    path: str,
    clause: object,
    field_types: dict[str, str],
) -> tuple[list[str] | None, str, bool]:
    if "." in path:
        return None, "eq", False
    mapping_type = field_types.get(path)
    if mapping_type not in {"string", "autocomplete", "token"}:
        return None, "eq", False
    if engine is None or conn is None or physical_name is None:
        return None, "eq", False
    sql: str
    params: list[object]
    if isinstance(clause, str):
        sql = (
            f"SELECT DISTINCT storage_key FROM {engine._quote_identifier(physical_name)} "
            "WHERE field_path = ? AND content = ? COLLATE BINARY"
        )
        params = [path, clause]
        operator_name = "eq"
    elif (
        isinstance(clause, dict)
        and set(clause) == {"$in"}
        and isinstance(clause["$in"], list)
    ):
        values = [item for item in clause["$in"] if isinstance(item, str)]
        if not values or len(values) != len(clause["$in"]):
            return None, "$in", False
        placeholders = ", ".join("?" for _ in values)
        sql = (
            f"SELECT DISTINCT storage_key FROM {engine._quote_identifier(physical_name)} "
            f"WHERE field_path = ? AND content COLLATE BINARY IN ({placeholders})"
        )
        params = [path, *values]
        operator_name = "$in"
    else:
        return None, "eq", False
    return (
        [row[0] for row in conn.execute(sql, tuple(params)).fetchall()],
        operator_name,
        False,
    )


def _describe_compound_prefilter_sync(
    engine: _SQLiteSearchRuntimeEngine,
    conn: sqlite3.Connection,
    *,
    physical_name: str | None,
    definition: SearchIndexDefinition,
    query: SearchCompoundQuery,
    downstream_filter: dict[str, object] | None = None,
    downstream_filter_storage_keys: list[str] | None = None,
) -> dict[str, object]:
    return _describe_compound_prefilter(
        definition,
        query,
        candidate_resolver=lambda clause: _sqlite_candidate_storage_keys_for_query(
            engine,
            conn,
            physical_name=physical_name,
            query=clause,
            definition=definition,
        ),
        physical_name=physical_name,
        downstream_filter=downstream_filter,
        downstream_filter_storage_keys=downstream_filter_storage_keys,
    )


def _compound_clause_class(description: dict[str, object]) -> str:
    if not bool(description.get("candidateable")):
        return "post-match-only"
    if bool(description.get("exact")):
        return "candidateable-exact"
    return "candidateable-ranking"


def _prune_candidate_storage_keys_for_topk(
    engine: _SQLiteSearchRuntimeEngine,
    conn: sqlite3.Connection,
    *,
    db_name: str,
    coll_name: str,
    physical_name: str | None,
    query: SearchQuery,
    candidate_storage_keys: list[str] | None,
    candidate_exact: bool,
    result_limit_hint: int | None,
    should_candidates: list[list[str]] | None = None,
) -> tuple[list[str] | None, dict[str, object] | None]:
    return _compound_prune_candidate_storage_keys_for_topk(
        engine,
        conn,
        db_name=db_name,
        coll_name=coll_name,
        physical_name=physical_name,
        query=query,
        candidate_storage_keys=candidate_storage_keys,
        candidate_exact=candidate_exact,
        result_limit_hint=result_limit_hint,
        should_candidates=should_candidates,
        candidate_resolver=lambda clause: _sqlite_candidate_storage_keys_for_query(
            engine,
            conn,
            physical_name=physical_name,
            query=clause,
            definition=None,
        ),
    )


def _prune_candidate_storage_keys_with_candidateable_ranking(
    candidate_storage_keys: list[str],
    should_candidates: list[list[str]],
    *,
    result_limit_hint: int,
) -> tuple[list[str], int | None] | None:
    return _compound_prune_candidate_storage_keys_with_candidateable_ranking(
        candidate_storage_keys,
        should_candidates,
        result_limit_hint=result_limit_hint,
    )


def _prefilter_candidate_storage_keys_by_matched_should(
    candidate_storage_keys: list[str],
    should_candidates: list[list[str]],
    *,
    result_limit_hint: int,
) -> tuple[list[str] | None, int | None]:
    return _compound_prefilter_candidate_storage_keys_by_matched_should(
        candidate_storage_keys,
        should_candidates,
        result_limit_hint=result_limit_hint,
    )


def _exact_candidateable_should_scores(
    engine: _SQLiteSearchRuntimeEngine,
    conn: sqlite3.Connection,
    *,
    db_name: str,
    coll_name: str,
    physical_name: str | None,
    query: SearchCompoundQuery,
    candidate_storage_keys: list[str],
) -> dict[str, dict[str, float]] | None:
    if (
        physical_name is None
        or not candidate_storage_keys
        or any(
            isinstance(clause, (SearchNearQuery, SearchCompoundQuery))
            for clause in query.should
        )
    ):
        return None
    if not engine._sqlite_table_exists(conn, physical_name):
        return None
    prepared_by_storage_key = _load_materialized_search_documents_by_storage_key(
        engine,
        conn,
        db_name=db_name,
        coll_name=coll_name,
        physical_name=physical_name,
        storage_keys=candidate_storage_keys,
    )
    if not prepared_by_storage_key:
        return None
    return _compound_exact_candidateable_should_scores(
        engine,
        conn,
        db_name=db_name,
        coll_name=coll_name,
        physical_name=physical_name,
        query=query,
        candidate_storage_keys=candidate_storage_keys,
    )


def _load_search_entries_by_storage_key(
    engine: _SQLiteSearchRuntimeEngine,
    conn: sqlite3.Connection,
    *,
    db_name: str,
    coll_name: str,
    physical_name: str,
    storage_keys: list[str],
) -> dict[str, tuple[tuple[str, str], ...]]:
    return _compound_load_search_entries_by_storage_key(
        engine,
        conn,
        db_name=db_name,
        coll_name=coll_name,
        physical_name=physical_name,
        storage_keys=storage_keys,
    )


def _load_materialized_search_documents_by_storage_key(
    engine: _SQLiteSearchRuntimeEngine,
    conn: sqlite3.Connection,
    *,
    db_name: str,
    coll_name: str,
    physical_name: str,
    storage_keys: list[str],
) -> dict[str, MaterializedSearchDocument]:
    return _compound_load_materialized_search_documents_by_storage_key(
        engine,
        conn,
        db_name=db_name,
        coll_name=coll_name,
        physical_name=physical_name,
        storage_keys=storage_keys,
    )


def _materialized_search_entry_cache_bucket(
    engine: _SQLiteSearchRuntimeEngine,
    *,
    db_name: str,
    coll_name: str,
    physical_name: str,
) -> dict[str, tuple[tuple[tuple[str, str], ...], MaterializedSearchDocument]]:
    return _compound_materialized_search_entry_cache_bucket(
        engine,
        db_name=db_name,
        coll_name=coll_name,
        physical_name=physical_name,
    )


def _materialized_search_document_from_entries(
    entries: list[tuple[str, str]] | tuple[tuple[str, str], ...],
) -> MaterializedSearchDocument:
    return _compound_materialized_search_document_from_entries(entries)


def _sort_search_documents_for_query(
    documents: list[tuple[Document, SearchIndexDefinition, object | None]],
    *,
    query: SearchQuery,
) -> list[Document]:
    return _compound_sort_search_documents_for_query(documents, query=query)


def _compound_entry_ranking_supported(
    query: SearchCompoundQuery,
    *,
    physical_name: str | None,
) -> bool:
    from mongoeco.engines._sqlite_compound_prefilter import (
        compound_entry_ranking_supported,
    )

    return compound_entry_ranking_supported(query, physical_name=physical_name)


def _rank_compound_candidate_storage_keys_from_entries(
    engine: _SQLiteSearchRuntimeEngine,
    conn: sqlite3.Connection,
    *,
    db_name: str,
    coll_name: str,
    physical_name: str,
    query: SearchCompoundQuery,
    candidate_storage_keys: list[str],
    result_limit_hint: int | None,
) -> list[str] | None:
    return _compound_rank_candidate_storage_keys_from_entries(
        engine,
        conn,
        db_name=db_name,
        coll_name=coll_name,
        physical_name=physical_name,
        query=query,
        candidate_storage_keys=candidate_storage_keys,
        result_limit_hint=result_limit_hint,
    )


def _next_vector_candidate_request(
    current_request: int,
    *,
    matched_count: int,
    limit: int,
    max_requested: int,
) -> int:
    if matched_count <= 0:
        return min(
            max_requested,
            max(current_request + 1, current_request * 4),
        )
    estimated = math.ceil((current_request * limit) / matched_count)
    safety_margin = max(1, limit - matched_count)
    return min(
        max_requested,
        max(current_request + 1, estimated + safety_margin),
    )


def ensure_vector_search_backend_sync(
    engine: _SQLiteSearchRuntimeEngine,
    conn: sqlite3.Connection,
    db_name: str,
    coll_name: str,
    definition: SearchIndexDefinition,
    physical_name: str,
    path: str,
    hidden: set[str] | None = None,
) -> SQLiteVectorBackendState:
    if isinstance(conn, SQLiteConnection) and engine._path != ":memory:":
        conn.refresh_vector_validity()
    cache_key = (physical_name, path)
    collection_version = engine._search_backend_version(db_name, coll_name)
    expired_keys = hidden or frozenset()
    cached = engine._vector_search_backends.get(cache_key)
    if (
        cached is not None
        and cached.expired_storage_keys == expired_keys
        and cached.collection_version == collection_version
    ):
        return cached
    state = build_sqlite_vector_backend(
        db_name=db_name,
        coll_name=coll_name,
        definition=definition,
        physical_name=physical_name,
        path=path,
        collection_version=collection_version,
        expired_storage_keys=frozenset(expired_keys),
        documents=[
            (key, document)
            for key, document in engine._load_documents(db_name, coll_name)
            if key not in expired_keys
        ],
    )
    engine._vector_search_backends[cache_key] = state
    return state


def delete_search_entries_for_storage_key(
    engine: _SQLiteSearchRuntimeEngine,
    conn: sqlite3.Connection,
    db_name: str,
    coll_name: str,
    storage_key: str,
    search_indexes: (
        list[tuple[SearchIndexDefinition, str | None, float | None]] | None
    ) = None,
) -> None:
    rows = (
        search_indexes
        if search_indexes is not None
        else engine._load_search_index_rows(
            db_name,
            coll_name,
        )
    )
    for definition, physical_name, _ready_at_epoch in rows:
        if definition.index_type != "search" or not physical_name:
            continue
        if not engine._sqlite_table_exists(conn, physical_name):
            continue
        conn.execute(
            f"DELETE FROM {engine._quote_identifier(physical_name)} WHERE storage_key = ?",
            (storage_key,),
        )
    engine._mark_search_backend_changed(db_name, coll_name)


def replace_search_entries_for_document(
    engine: _SQLiteSearchRuntimeEngine,
    conn: sqlite3.Connection,
    db_name: str,
    coll_name: str,
    storage_key: str,
    document: Document,
    search_indexes: (
        list[tuple[SearchIndexDefinition, str | None, float | None]] | None
    ) = None,
) -> None:
    rows = (
        search_indexes
        if search_indexes is not None
        else engine._load_search_index_rows(
            db_name,
            coll_name,
        )
    )
    delete_search_entries_for_storage_key(
        engine,
        conn,
        db_name,
        coll_name,
        storage_key,
        search_indexes=rows,
    )
    for definition, physical_name, _ready_at_epoch in rows:
        if definition.index_type != "search":
            continue
        resolved_physical_name = physical_name
        if resolved_physical_name is not None and not engine._sqlite_table_exists(
            conn,
            resolved_physical_name,
        ):
            resolved_physical_name = ensure_search_backend_sync(
                engine,
                conn,
                db_name,
                coll_name,
                definition,
                resolved_physical_name,
            )
        if not resolved_physical_name or not engine._sqlite_table_exists(
            conn,
            resolved_physical_name,
        ):
            continue
        entries = iter_searchable_text_entries(document, definition)
        if not entries:
            continue
        conn.executemany(
            f"""
            INSERT INTO {engine._quote_identifier(resolved_physical_name)} (
                storage_key, field_path, content
            ) VALUES (?, ?, ?)
            """,
            [(storage_key, field_path, content) for field_path, content in entries],
        )


def create_search_index_sync(
    engine: _SQLiteSearchRuntimeEngine,
    db_name: str,
    coll_name: str,
    definition: SearchIndexDefinition,
    max_time_ms: int | None,
    context: ClientSession | None,
) -> str:
    if definition.index_type == "vectorSearch":
        require_vector_backend()
    deadline = operation_deadline(max_time_ms)
    conn = engine._require_connection(context)
    result = _sqlite_create_search_index(
        conn,
        db_name=db_name,
        coll_name=coll_name,
        definition=definition,
        deadline=deadline,
        begin_write=lambda current: engine._begin_write(current, context),
        ensure_collection_row=engine._ensure_collection_row,
        commit_write=lambda current: engine._commit_write(current, context),
        rollback_write=lambda current: engine._rollback_write(
            current,
            context,
        ),
        ensure_search_backend=lambda current, current_db, current_coll, current_definition, current_physical: (
            ensure_search_backend_sync(
                engine,
                current,
                current_db,
                current_coll,
                current_definition,
                current_physical,
            )
        ),
        pending_ready_at=lambda: pending_search_index_ready_at(engine),
    )
    engine._mark_search_backend_changed(db_name, coll_name)
    return result


def list_search_indexes_sync(
    engine: _SQLiteSearchRuntimeEngine,
    db_name: str,
    coll_name: str,
    name: str | None,
    context: ClientSession | None,
) -> list[SearchIndexDocument]:
    conn = engine._require_connection(context)
    with engine._bind_connection(conn):
        rows = engine._load_search_index_rows(db_name, coll_name)
    return _sqlite_list_search_index_documents(
        rows,
        is_ready=search_index_is_ready_sync,
        name=name,
    )


def update_search_index_sync(
    engine: _SQLiteSearchRuntimeEngine,
    db_name: str,
    coll_name: str,
    name: str,
    definition: Document,
    max_time_ms: int | None,
    context: ClientSession | None,
) -> None:
    deadline = operation_deadline(max_time_ms)
    conn = engine._require_connection(context)
    _sqlite_update_search_index(
        conn,
        db_name=db_name,
        coll_name=coll_name,
        name=name,
        definition=definition,
        deadline=deadline,
        begin_write=lambda current: engine._begin_write(current, context),
        commit_write=lambda current: engine._commit_write(current, context),
        rollback_write=lambda current: engine._rollback_write(
            current,
            context,
        ),
        drop_search_backend=lambda current, current_physical: drop_search_backend_sync(
            engine, current, current_physical
        ),
        ensure_search_backend=lambda current, current_db, current_coll, current_definition, current_physical: (
            ensure_search_backend_sync(
                engine,
                current,
                current_db,
                current_coll,
                current_definition,
                current_physical,
            )
        ),
        pending_ready_at=lambda: pending_search_index_ready_at(engine),
    )
    engine._mark_search_backend_changed(db_name, coll_name)


def drop_search_index_sync(
    engine: _SQLiteSearchRuntimeEngine,
    db_name: str,
    coll_name: str,
    name: str,
    max_time_ms: int | None,
    context: ClientSession | None,
) -> None:
    deadline = operation_deadline(max_time_ms)
    conn = engine._require_connection(context)
    _sqlite_drop_search_index(
        conn,
        db_name=db_name,
        coll_name=coll_name,
        name=name,
        deadline=deadline,
        begin_write=lambda current: engine._begin_write(current, context),
        commit_write=lambda current: engine._commit_write(current, context),
        rollback_write=lambda current: engine._rollback_write(
            current,
            context,
        ),
        drop_search_backend=lambda current, current_physical: drop_search_backend_sync(
            engine, current, current_physical
        ),
    )
    engine._mark_search_backend_changed(db_name, coll_name)


def exact_vector_hits_sync(
    engine: _SQLiteSearchRuntimeEngine,
    db_name: str,
    coll_name: str,
    definition: SearchIndexDefinition,
    query: SearchVectorQuery,
    *,
    candidate_storage_keys: list[str] | None = None,
    downstream_filter_spec: dict[str, object] | None = None,
    operation_context: OperationContext | None = None,
    skip_query_filter_match: bool = False,
    skip_downstream_filter_match: bool = False,
    residuals=None,
    hidden: set[str] | None = None,
) -> list[tuple[float, Document]]:
    predicate = partial(
        _lazy_filter_predicate,
        dialect=operation_context.dialect
        if operation_context is not None
        else MONGODB_DIALECT_70,
        collation=operation_context.collation
        if operation_context is not None
        else None,
        variables=operation_context.expressions
        if operation_context is not None
        else None,
    )
    query_matches, downstream_matches = residuals or (
        predicate(query.filter_spec),
        predicate(downstream_filter_spec),
    )
    vector_hits: list[tuple[float, Document]] = []
    if candidate_storage_keys is not None:
        documents = [
            (storage_key, document)
            for storage_key, document in engine._load_documents_by_storage_keys(
                db_name,
                coll_name,
                candidate_storage_keys,
            ).items()
        ]
    else:
        documents = engine._load_documents(db_name, coll_name)
    for key, document in documents:
        if hidden and key in hidden:
            continue
        if (
            not skip_query_filter_match
            and query.filter_spec is not None
            and not query_matches(document)
        ):
            continue
        if (
            not skip_downstream_filter_match
            and downstream_filter_spec is not None
            and not downstream_matches(document)
        ):
            continue
        score = score_vector_document(
            document,
            definition=definition,
            query=query,
        )
        if score is None:
            continue
        if query.min_score is not None and score < query.min_score:
            continue
        vector_hits.append((score, document))
    vector_hits.sort(key=_vector_hit_sort_key)
    return vector_hits


def _vector_result_tie_break_key(
    document: Document | RuntimeDocumentState,
) -> str:
    source = (
        document.document if isinstance(document, RuntimeDocumentState) else document
    )
    return repr(bson_engine_key(source.get("_id")))


def _vector_hit_sort_key(
    hit: tuple[float, Document | RuntimeDocumentState],
) -> tuple[float, str]:
    return -float(hit[0]), _vector_result_tie_break_key(hit[1])


def _sort_vector_scored_documents(
    documents: list[Document | RuntimeDocumentState],
) -> None:
    def score(document: Document | RuntimeDocumentState) -> float:
        found, value = get_document_value(document, VECTOR_SEARCH_SCORE_FIELD)
        return float(value) if found else float("-inf")

    documents.sort(
        key=lambda document: _vector_hit_sort_key((score(document), document))
    )


def _sqlite_vector_candidate_documents(
    engine: _SQLiteSearchRuntimeEngine,
    db_name: str,
    coll_name: str,
    definition: SearchIndexDefinition,
    query: SearchVectorQuery,
    backend_state: SQLiteVectorBackendState,
    prefilter_storage_keys: list[str] | None,
    prefilter_exact: bool = False,
    *,
    query_filter_spec: dict[str, object] | None = None,
    query_prefilter_exact: bool | None = None,
    downstream_filter_spec: dict[str, object] | None = None,
    downstream_prefilter_exact: bool | None = None,
    operation_context: OperationContext | None = None,
    residuals=None,
) -> tuple[list[Document], int, int, int, int, str | None]:
    predicate = partial(
        _lazy_filter_predicate,
        dialect=operation_context.dialect
        if operation_context is not None
        else MONGODB_DIALECT_70,
        collation=operation_context.collation
        if operation_context is not None
        else None,
        variables=operation_context.expressions
        if operation_context is not None
        else None,
    )
    if query_filter_spec is None:
        query_filter_spec = query.filter_spec
    if query_prefilter_exact is None:
        query_prefilter_exact = prefilter_exact
    if downstream_prefilter_exact is None:
        downstream_prefilter_exact = (
            True if downstream_filter_spec is None else prefilter_exact
        )
    prefilter_exact = query_prefilter_exact and downstream_prefilter_exact
    if (
        prefilter_storage_keys is not None
        and prefilter_exact
        and not prefilter_storage_keys
    ):
        return [], 0, 0, 0, 0, None
    requested = max(query.limit, query.num_candidates)
    max_requested = min(
        backend_state.valid_vectors,
        max(requested, query.limit * 4),
    )
    matched_hits: list[tuple[float, Document]] = []
    documents_filtered = 0
    documents_filtered_by_min_score = 0
    candidates_evaluated = 0
    exact_fallback_reason: str | None = None
    seen_storage_keys: set[str] = set()
    allowed_storage_keys = (
        set(prefilter_storage_keys) if prefilter_storage_keys is not None else None
    )
    current_request = requested
    exhaustive_underflow = False

    query_matches, downstream_matches = residuals or (
        predicate(query_filter_spec),
        predicate(downstream_filter_spec),
    )

    while current_request > 0:
        ann_hits = search_sqlite_vector_backend(
            backend_state,
            query_vector=query.query_vector,
            count=current_request,
        )
        # A request for the entire population cannot rely on ANN recall, even
        # if the incomplete batch already contains enough hits for the limit.
        exhaustive_underflow = (
            current_request >= backend_state.valid_vectors
            and len(ann_hits) < backend_state.valid_vectors
        )
        new_storage_keys = [
            storage_key
            for storage_key, _distance in ann_hits
            if storage_key not in seen_storage_keys
            and (allowed_storage_keys is None or storage_key in allowed_storage_keys)
        ]
        if not new_storage_keys:
            break
        seen_storage_keys.update(new_storage_keys)
        for storage_key, document in _load_candidate_documents(
            engine,
            db_name,
            coll_name,
            new_storage_keys,
        ):
            candidates_evaluated += 1
            if (
                query_filter_spec is not None
                and not query_prefilter_exact
                and not query_matches(document)
            ):
                documents_filtered += 1
                continue
            if (
                downstream_filter_spec is not None
                and not downstream_prefilter_exact
                and not downstream_matches(document)
            ):
                documents_filtered += 1
                continue
            score = score_vector_document(
                document,
                definition=definition,
                query=query,
            )
            if score is None:
                continue
            if query.min_score is not None and score < query.min_score:
                documents_filtered_by_min_score += 1
                continue
            matched_hits.append((float(score), document))
        # ANN order is not the final local score/tie order. Rank the entire
        # received batch before truncating, including its remaining equal scores.
        if len(matched_hits) >= query.limit:
            break
        if (
            query_filter_spec is None and downstream_filter_spec is None
        ) or current_request >= max_requested:
            break
        current_request = _next_vector_candidate_request(
            current_request,
            matched_count=len(matched_hits),
            limit=query.limit,
            max_requested=max_requested,
        )

    if exhaustive_underflow or (
        (query_filter_spec is not None or downstream_filter_spec is not None)
        and len(matched_hits) < query.limit
    ):
        exact_fallback_reason = (
            "candidate-underflow"
            if exhaustive_underflow
            else "candidate-prefilter-underflow"
            if prefilter_exact
            else "post-filter-underflow"
        )
    matched_hits.sort(key=_vector_hit_sort_key)
    return (
        [
            attach_vector_search_score(document, score)
            for score, document in matched_hits[: query.limit]
        ],
        current_request,
        candidates_evaluated,
        documents_filtered,
        documents_filtered_by_min_score,
        exact_fallback_reason,
    )


def execute_sqlite_search_query(
    engine: _SQLiteSearchRuntimeEngine,
    conn: sqlite3.Connection,
    db_name: str,
    coll_name: str,
    definition: SearchIndexDefinition,
    query: SearchQuery,
    physical_name: str | None,
    deadline: float | None,
    result_limit_hint: int | None,
    downstream_filter_spec: dict[str, object] | None,
    operation_context: OperationContext | None = None,
) -> list[Document]:
    predicate = partial(
        _lazy_filter_predicate,
        dialect=operation_context.dialect
        if operation_context is not None
        else MONGODB_DIALECT_70,
        collation=operation_context.collation
        if operation_context is not None
        else None,
        variables=operation_context.expressions
        if operation_context is not None
        else None,
    )
    hidden = _expired_search_keys(
        engine, conn, db_name, coll_name, operation_context,
    )
    downstream_matches = predicate(downstream_filter_spec)
    resolved_physical_name = _read_search_backend(
        engine,
        conn,
        definition,
        physical_name,
    )

    if isinstance(query, SearchVectorQuery):
        residuals = (
            predicate(query.filter_spec),
            downstream_matches,
        )
        vector_filter_storage_keys: list[str] | None = None
        vector_filter_description: dict[str, object] | None = None
        downstream_filter_storage_keys: list[str] | None = None
        downstream_filter_description: dict[str, object] | None = None
        combined_prefilter_storage_keys: list[str] | None = None
        decision = decide_sqlite_search_backend(
            query,
            physical_name=resolved_physical_name,
            fts5_available=engine._supports_fts5(conn),
            backend_materialized=resolved_physical_name is not None,
            ann_available=True,
        )
        if decision.backend == "usearch" and resolved_physical_name is not None:
            backend_state = ensure_vector_search_backend_sync(
                engine,
                conn,
                db_name,
                coll_name,
                definition,
                resolved_physical_name,
                query.path,
                hidden,
            )
            prefilter_supported = supports_mql_candidate_prefilter(operation_context)
            vector_filter_storage_keys, vector_filter_description = (
                (None, None)
                if not prefilter_supported
                else vector_filter_candidate_storage_keys(
                    backend_state,
                    filter_spec=query.filter_spec,
                )
            )
            downstream_filter_storage_keys, downstream_filter_description = (
                (None, None)
                if not prefilter_supported
                else vector_filter_candidate_storage_keys(
                    backend_state,
                    filter_spec=downstream_filter_spec,
                )
            )
            if (
                vector_filter_storage_keys is not None
                and downstream_filter_storage_keys is not None
            ):
                downstream_key_set = set(downstream_filter_storage_keys)
                combined_prefilter_storage_keys = [
                    storage_key
                    for storage_key in vector_filter_storage_keys
                    if storage_key in downstream_key_set
                ]
            elif vector_filter_storage_keys is not None:
                combined_prefilter_storage_keys = vector_filter_storage_keys
            elif downstream_filter_storage_keys is not None:
                combined_prefilter_storage_keys = downstream_filter_storage_keys
            query_prefilter_exact = query.filter_spec is None or bool(
                vector_filter_description and vector_filter_description.get("exact"),
            )
            downstream_prefilter_exact = downstream_filter_spec is None or bool(
                downstream_filter_description
                and downstream_filter_description.get("exact"),
            )
            (
                filtered_documents,
                _requested_candidates,
                _candidates_evaluated,
                _documents_filtered,
                _documents_filtered_by_min_score,
                exact_fallback_reason,
            ) = _sqlite_vector_candidate_documents(
                engine,
                db_name,
                coll_name,
                definition,
                query,
                backend_state,
                prefilter_storage_keys=combined_prefilter_storage_keys,
                prefilter_exact=query_prefilter_exact and downstream_prefilter_exact,
                query_filter_spec=query.filter_spec,
                query_prefilter_exact=query_prefilter_exact,
                downstream_filter_spec=downstream_filter_spec,
                downstream_prefilter_exact=downstream_prefilter_exact,
                operation_context=operation_context,
                residuals=residuals,
            )
            if exact_fallback_reason is None:
                enforce_deadline(deadline)
                if downstream_filter_spec is not None:
                    filtered_documents = [
                        document
                        for document in filtered_documents
                        if residuals[1](document)
                    ]
                effective_limit = (
                    min(query.limit, result_limit_hint)
                    if result_limit_hint is not None
                    else query.limit
                )
                return filtered_documents[:effective_limit]
        query_prefilter_exact = query.filter_spec is None or bool(
            vector_filter_description and vector_filter_description.get("exact"),
        )
        downstream_prefilter_exact = bool(
            downstream_filter_spec is None
            or (
                downstream_filter_description
                and downstream_filter_description.get("exact")
            ),
        )
        if (
            vector_filter_storage_keys is not None
            and downstream_filter_storage_keys is not None
        ):
            downstream_key_set = set(downstream_filter_storage_keys)
            combined_prefilter_storage_keys = [
                storage_key
                for storage_key in vector_filter_storage_keys
                if storage_key in downstream_key_set
            ]
        elif vector_filter_storage_keys is not None:
            combined_prefilter_storage_keys = vector_filter_storage_keys
        elif downstream_filter_storage_keys is not None:
            combined_prefilter_storage_keys = downstream_filter_storage_keys
        exact_hits = exact_vector_hits_sync(
            engine,
            db_name,
            coll_name,
            definition,
            query,
            candidate_storage_keys=(
                combined_prefilter_storage_keys
                if combined_prefilter_storage_keys is not None
                and (query.filter_spec is None or query_prefilter_exact)
                and (downstream_filter_spec is None or downstream_prefilter_exact)
                else None
            ),
            downstream_filter_spec=downstream_filter_spec,
            operation_context=operation_context,
            residuals=residuals,
            hidden=hidden,
            skip_query_filter_match=bool(
                query.filter_spec is None
                or (vector_filter_storage_keys is not None and query_prefilter_exact),
            ),
            skip_downstream_filter_match=bool(
                downstream_filter_spec is None
                or (
                    downstream_filter_storage_keys is not None
                    and downstream_prefilter_exact
                ),
            ),
        )
        enforce_deadline(deadline)
        effective_limit = (
            min(query.limit, result_limit_hint)
            if result_limit_hint is not None
            else query.limit
        )
        return [
            attach_vector_search_score(document, score)
            for score, document in exact_hits[:effective_limit]
        ]

    def prepare_text_document(storage_key, document):
        # The bucket's local version alone cannot observe a different writer.
        # Validate exact inputs against this document before reusing text facts.
        if (
            operation_context is None
            or operation_context.session is not None
            or resolved_physical_name is None
        ):
            return materialize_search_document(document, definition)
        entries = tuple(iter_searchable_text_entries(document, definition))
        bucket = _materialized_search_entry_cache_bucket(
            engine,
            db_name=db_name,
            coll_name=coll_name,
            physical_name=resolved_physical_name,
        )
        cached = bucket.get(storage_key)
        if cached is not None and cached[0] == entries:
            return cached[1]
        prepared = _materialized_search_document_from_entries(entries)
        bucket[storage_key] = (entries, prepared)
        return prepared


    decision = decide_sqlite_search_backend(
        query,
        physical_name=resolved_physical_name,
        fts5_available=engine._supports_fts5(conn),
        backend_materialized=bool(
            resolved_physical_name
            and engine._sqlite_table_exists(conn, resolved_physical_name),
        ),
    )
    downstream_filter_storage_keys, downstream_filter_description = (
        (None, None)
        if not supports_mql_candidate_prefilter(operation_context)
        else _sqlite_candidate_storage_keys_for_downstream_filter(
            engine,
            conn,
            physical_name=resolved_physical_name,
            definition=definition,
            filter_spec=downstream_filter_spec,
        )
    )
    compound_should_candidates: list[list[str]] | None = None
    if isinstance(query, SearchCompoundQuery):
        (
            candidate_storage_keys,
            _candidate_backend,
            candidate_exact,
            compound_should_candidates,
            _non_candidateable_should,
        ) = _sqlite_compound_candidate_state(
            engine,
            conn,
            physical_name=resolved_physical_name,
            definition=definition,
            query=query,
            downstream_filter_storage_keys=downstream_filter_storage_keys,
            downstream_filter_spec=downstream_filter_spec,
            downstream_filter_exact=bool(
                downstream_filter_description
                and downstream_filter_description.get("exact"),
            ),
        )
    else:
        candidate_storage_keys, _candidate_backend, candidate_exact = (
            _sqlite_candidate_storage_keys_for_query(
                engine,
                conn,
                physical_name=resolved_physical_name,
                query=query,
                definition=definition,
            )
        )
        if downstream_filter_storage_keys is not None:
            if candidate_storage_keys is None:
                candidate_storage_keys = downstream_filter_storage_keys
                candidate_exact = False
            else:
                downstream_set = set(downstream_filter_storage_keys)
                candidate_storage_keys = [
                    storage_key
                    for storage_key in candidate_storage_keys
                    if storage_key in downstream_set
                ]
                candidate_exact = candidate_exact and bool(
                    downstream_filter_description
                    and downstream_filter_description.get("exact"),
                )
    if candidate_storage_keys is not None:
        if hidden:
            candidate_storage_keys = [
                key for key in candidate_storage_keys if key not in hidden
            ]
        if (
            downstream_filter_storage_keys is not None
            and not isinstance(query, SearchCompoundQuery)
        ):
            candidate_storage_keys, _topk_prefilter = (
                _prune_candidate_storage_keys_for_topk(
                    engine,
                    conn,
                    db_name=db_name,
                    coll_name=coll_name,
                    physical_name=resolved_physical_name,
                    query=query,
                    candidate_storage_keys=candidate_storage_keys,
                    candidate_exact=candidate_exact,
                    result_limit_hint=result_limit_hint,
                    should_candidates=compound_should_candidates,
                )
            )
        if not candidate_storage_keys:
            return []
        if candidate_exact:
            enforce_deadline(deadline)
            if isinstance(query, SearchCompoundQuery) and query.should:
                if (
                    resolved_physical_name is not None
                    and _compound_entry_ranking_supported(
                        query,
                        physical_name=resolved_physical_name,
                    )
                ):
                    ranked_storage_keys = (
                        _rank_compound_candidate_storage_keys_from_entries(
                            engine,
                            conn,
                            db_name=db_name,
                            coll_name=coll_name,
                            physical_name=resolved_physical_name,
                            query=query,
                            candidate_storage_keys=candidate_storage_keys,
                            result_limit_hint=result_limit_hint,
                        )
                    )
                    if ranked_storage_keys is not None:
                        ranked_documents_by_key = (
                            engine._load_documents_by_storage_keys(
                                db_name,
                                coll_name,
                                ranked_storage_keys,
                            )
                        )
                        return [
                            ranked_documents_by_key[storage_key]
                            for storage_key in ranked_storage_keys
                            if storage_key in ranked_documents_by_key
                            and (
                                downstream_filter_spec is None
                                or downstream_matches(
                                    ranked_documents_by_key[storage_key]
                                )
                            )
                        ]
                candidate_documents = _load_candidate_documents(
                    engine,
                    db_name,
                    coll_name,
                    candidate_storage_keys,
                )
                exact_documents = [
                    (
                        document,
                        definition,
                        prepare_text_document(storage_key, document),
                    )
                    for storage_key, document in candidate_documents
                    if downstream_filter_spec is None or downstream_matches(document)
                ]
                sorted_documents = _sort_search_documents_for_query(
                    exact_documents,
                    query=query,
                )
                return (
                    sorted_documents[:result_limit_hint]
                    if result_limit_hint is not None
                    else sorted_documents
                )
            candidate_documents = _load_candidate_documents(
                engine,
                db_name,
                coll_name,
                candidate_storage_keys,
            )
            exact_documents = [
                (
                    document,
                    definition,
                    prepare_text_document(storage_key, document),
                )
                for storage_key, document in candidate_documents
                if downstream_filter_spec is None or downstream_matches(document)
            ]
            sorted_documents = _sort_search_documents_for_query(
                exact_documents,
                query=query,
            )
            return (
                sorted_documents[:result_limit_hint]
                if result_limit_hint is not None
                else sorted_documents
            )
        candidate_documents = _load_candidate_documents(
            engine,
            db_name,
            coll_name,
            candidate_storage_keys,
        )
        filtered_documents = [
            (document, definition, materialized_search_document)
            for storage_key, document in candidate_documents
            if downstream_filter_spec is None or downstream_matches(document)
            if (
                materialized_search_document := prepare_text_document(
                    storage_key, document
                )
            )
            is not None
            and matches_search_query(
                document,
                definition=definition,
                query=query,
                materialized=materialized_search_document,
            )
        ]
        enforce_deadline(deadline)
        sorted_documents = _sort_search_documents_for_query(
            filtered_documents,
            query=query,
        )
        return (
            sorted_documents[:result_limit_hint]
            if result_limit_hint is not None
            else sorted_documents
        )

    documents = [
        (document, definition, materialized_search_document)
        for storage_key, document in engine._load_documents(db_name, coll_name)
        if storage_key not in hidden
        if downstream_filter_spec is None or downstream_matches(document)
        if (
            materialized_search_document := materialize_search_document(
                document,
                definition,
            )
        )
        is not None
        and matches_search_query(
            document,
            definition=definition,
            query=query,
            materialized=materialized_search_document,
        )
    ]
    enforce_deadline(deadline)
    sorted_documents = _sort_search_documents_for_query(documents, query=query)
    return (
        sorted_documents[:result_limit_hint]
        if result_limit_hint is not None
        else sorted_documents
    )


def search_documents_sync(
    engine: _SQLiteSearchRuntimeEngine,
    db_name: str,
    coll_name: str,
    operator: str,
    spec: object,
    max_time_ms: int | None,
    context: ClientSession | None,
    result_limit_hint: int | None,
    downstream_filter_spec: dict[str, object] | None,
    query: SearchQuery | None = None,
    operation_context: OperationContext | None = None,
) -> list[Document]:
    deadline = operation_deadline(max_time_ms)
    if operation_context is not None:
        context = operation_context.session
    conn = engine._require_connection(context)
    with (
        engine._bind_connection(conn),
        sqlite_read_scope(conn),
    ):
        return _sqlite_search_documents(
            db_name=db_name,
            coll_name=coll_name,
            operator=operator,
            spec=spec,
            deadline=deadline,
            load_search_index_rows=lambda current_db_name, current_coll_name, name: (
                engine._load_search_index_rows(
                    current_db_name,
                    current_coll_name,
                    name=name,
                )
            ),
            search_index_is_ready=search_index_is_ready_sync,
            load_documents=lambda current_db_name, current_coll_name: list(
                engine._load_documents(current_db_name, current_coll_name),
            ),
            search_sql=lambda current_db_name, current_coll_name, definition, query, physical_name, current_limit_hint: (
                execute_sqlite_search_query(
                    engine,
                    conn,
                    current_db_name,
                    current_coll_name,
                    definition,
                    query,
                    physical_name,
                    deadline,
                    current_limit_hint,
                    downstream_filter_spec,
                    operation_context,
                )
            ),
            result_limit_hint=result_limit_hint,
            query=query,
        )


def _eligible_collector_options(
    query: SearchQuery,
) -> tuple[SearchStageOptions, tuple[SearchFacetDefinition, ...]] | None:
    if isinstance(query, SearchVectorQuery):
        return None
    options = getattr(query, "stage_options", None)
    if options is None or (options.count is None and options.facet is None):
        return None
    facet_definitions = options.facet.definitions if options.facet is not None else ()
    if any(
        definition.facet_type not in {"string", "token"}
        for definition in facet_definitions
    ):
        return None
    return options, facet_definitions


def collect_search_metadata_pushdown_sync(
    engine: _SQLiteSearchRuntimeEngine,
    db_name: str,
    coll_name: str,
    request: SearchRequest,
) -> SQLiteSearchMetadataPushdown | None:
    """Run exact text collectors in SQL or decline the optimization."""
    query = request.query
    eligible_options = (
        None
        if request.operation_context.collation is not None
        else _eligible_collector_options(query)
    )
    if eligible_options is None:
        return None
    options, facet_definitions = eligible_options

    conn = engine._require_connection(request.operation_context.session)
    with engine._bind_connection(conn), sqlite_read_scope(conn):
        rows = engine._load_search_index_rows(
            db_name,
            coll_name,
            name=query.index_name,
        )
        if not rows:
            message = f"search index not found with name [{query.index_name}]"
            raise OperationFailure(message)
        definition, physical_name, ready_at_epoch = rows[0]
        mappings = definition.definition.get("mappings")
        if not isinstance(mappings, dict) or mappings.get("dynamic") is not False:
            return None
        field_types = _textual_search_field_types(definition)
        if any(
            field_types.get(facet.path) not in {"string", "token"}
            for facet in facet_definitions
        ):
            return None
        ready = search_index_is_ready_sync(ready_at_epoch)
        ensure_search_index_query_supported(
            definition,
            query,
            ready=ready,
            enforce_ready=True,
        )
        resolved_physical_name = _read_search_backend(
            engine,
            conn,
            definition,
            physical_name,
        )
        hidden = _expired_search_keys(
            engine, conn, db_name, coll_name, request.operation_context,
        )
        candidate_limit = None
        if (
            options.count is not None
            and options.count.mode == "lowerBound"
            and options.count.threshold is not None
            and not facet_definitions
            and request.downstream_filter_spec is None
            and isinstance(
                query,
                (
                    SearchTextQuery,
                    SearchPhraseQuery,
                    SearchAutocompleteQuery,
                    SearchWildcardQuery,
                    SearchExistsQuery,
                ),
            )
        ):
            candidate_limit = options.count.threshold + 1
        candidate_keys, _backend, candidate_exact = (
            _sqlite_candidate_storage_keys_for_query(
                engine,
                conn,
                physical_name=resolved_physical_name,
                query=query,
                definition=definition,
                # Every hidden key could precede the threshold. This bound
                # leaves enough room while avoiding a full population scan.
                limit=(
                    candidate_limit + len(hidden)
                    if candidate_limit is not None
                    else None
                ),
            )
        )
        if candidate_keys is None or not candidate_exact:
            return None

        if hidden:
            candidate_keys = [key for key in candidate_keys if key not in hidden]
            if candidate_limit is not None:
                candidate_keys = candidate_keys[:candidate_limit]
        count_value = len(candidate_keys)
        count_result = None
        if options.count is not None:
            count_result = build_search_count_result(
                count_value,
                options.count,
            )

        facet_results: tuple[SearchFacetResult, ...] = ()
        if facet_definitions:
            facet_results = _collect_sqlite_search_facets(
                engine,
                conn,
                physical_name=resolved_physical_name,
                candidate_keys=candidate_keys,
                definitions=facet_definitions,
            )
        return SQLiteSearchMetadataPushdown(
            metadata=SearchMetadata(
                count=count_result,
                facets=facet_results,
            ),
            query_matches=SearchExecutionMetric(
                name=SearchMetricName.QUERY_MATCHED_COUNT,
                domain=SearchMetricDomain.QUERY,
                value=count_value,
                exactness=(
                    SearchMetricExactness.LOWER_BOUND
                    if count_value == candidate_limit
                    else SearchMetricExactness.EXACT
                ),
            ),
            candidate_count=count_value,
            collector_count=(
                (1 if options.count is not None else 0) + len(facet_definitions)
            ),
        )


def sqlite_search_collector_pushdown_plan(
    query: SearchQuery,
) -> dict[str, object]:
    options = getattr(query, "stage_options", None)
    requested = bool(
        options is not None
        and (options.count is not None or options.facet is not None),
    )
    facet_definitions = (
        options.facet.definitions
        if options is not None and options.facet is not None
        else ()
    )
    facet_shape_supported = all(
        definition.facet_type in {"string", "token"} for definition in facet_definitions
    )
    candidate_shape_supported = isinstance(
        query,
        (
            SearchTextQuery,
            SearchPhraseQuery,
            SearchAutocompleteQuery,
            SearchWildcardQuery,
            SearchExistsQuery,
            SearchCompoundQuery,
        ),
    )
    plan = SearchCollectorPlan(
        backend="sqlite",
        pushed_down=False,
        candidate_exact=None,
        count_strategy="runtime-exact-candidate-set",
        facet_strategy="group-by-distinct-storage-key",
        fallback_reason="semantic-core-when-runtime-proof-fails",
    )
    return {
        **plan.to_document(),
        "requested": requested,
        "eligibleByShape": (
            requested and facet_shape_supported and candidate_shape_supported
        ),
        "candidateExactness": "runtime-verified",
        "supportedFacetTypes": ["string", "token"],
        "fallback": "semantic-core",
    }


def _collect_sqlite_search_facets(
    engine: _SQLiteSearchRuntimeEngine,
    conn: sqlite3.Connection,
    *,
    physical_name: str | None,
    candidate_keys: list[str],
    definitions: tuple[SearchFacetDefinition, ...],
) -> tuple[SearchFacetResult, ...]:
    if not candidate_keys or physical_name is None:
        return tuple(
            SearchFacetResult(
                definition=definition,
                buckets=(),
                distinct_value_count=0,
                counted_value_count=0,
            )
            for definition in definitions
        )
    temp_name = f"mongoeco_search_candidates_{uuid.uuid4().hex}"
    savepoint_name = f"mongoeco_search_facets_{uuid.uuid4().hex}"
    quoted_temp_name = engine._quote_identifier(temp_name)
    quoted_search_name = engine._quote_identifier(physical_name)
    quoted_savepoint_name = engine._quote_identifier(savepoint_name)
    # Both identifiers cross the engine's strict identifier-quoting boundary.
    conn.execute(f"SAVEPOINT {quoted_savepoint_name}")
    try:
        conn.execute(
            f"CREATE TEMP TABLE {quoted_temp_name} (storage_key TEXT PRIMARY KEY)",
        )
        conn.executemany(
            f"INSERT INTO {quoted_temp_name} (storage_key) VALUES (?)",  # noqa: S608
            ((key,) for key in candidate_keys),
        )
        results: list[SearchFacetResult] = []
        for definition in definitions:
            rows = conn.execute(
                f"""
                SELECT entries.content, COUNT(DISTINCT entries.storage_key)
                FROM {quoted_search_name} AS entries
                INNER JOIN {quoted_temp_name} AS candidates
                    ON candidates.storage_key = entries.storage_key
                WHERE entries.field_path = ?
                GROUP BY entries.content
                """,  # noqa: S608
                (definition.path,),
            ).fetchall()
            ranked = sorted(
                ((str(value), int(count)) for value, count in rows),
                key=lambda item: (-item[1], bson_engine_key(item[0])),
            )
            results.append(
                SearchFacetResult(
                    definition=definition,
                    buckets=tuple(
                        SearchFacetBucket(value=value, count=count)
                        for value, count in ranked[: definition.num_buckets]
                    ),
                    distinct_value_count=len(ranked),
                    counted_value_count=sum(count for _, count in ranked),
                ),
            )
        conn.execute(f"DROP TABLE {quoted_temp_name}")
        conn.execute(f"RELEASE SAVEPOINT {quoted_savepoint_name}")
        return tuple(results)
    except BaseException:
        try:
            conn.execute(f"ROLLBACK TO SAVEPOINT {quoted_savepoint_name}")
        finally:
            conn.execute(f"RELEASE SAVEPOINT {quoted_savepoint_name}")
        raise


def explain_search_documents_sync(
    engine: _SQLiteSearchRuntimeEngine,
    db_name: str,
    coll_name: str,
    operator: str,
    spec: object,
    max_time_ms: int | None,
    context: ClientSession | None,
    result_limit_hint: int | None,
    downstream_filter_spec: dict[str, object] | None,
    operation_context: OperationContext | None = None,
) -> QueryPlanExplanation:
    query = compile_search_stage(operator, spec)
    if operation_context is not None:
        context = operation_context.session
    ready_at_epoch: float | None = None
    ready = True
    fts5_available: bool | None = None
    backend_materialized = False
    resolved_physical_name: str | None = None
    vector_state: SQLiteVectorBackendState | None = None
    vector_filter_storage_keys: list[str] | None = None
    vector_filter_description: dict[str, object] | None = None
    downstream_filter_storage_keys: list[str] | None = None
    downstream_filter_description: dict[str, object] | None = None
    combined_prefilter_storage_keys: list[str] | None = None
    exact_fallback_reason: str | None = None
    matched_vector_documents: list[Document] | None = None
    documents_filtered = 0
    documents_filtered_by_min_score: int | None = None
    candidates_evaluated: int | None = None
    candidates_requested: int | None = None
    candidate_storage_keys: list[str] | None = None
    candidate_count_before_topk: int | None = None
    candidate_exact: bool | None = None
    topk_prefilter: dict[str, object] | None = None
    compound_prefilter: dict[str, object] | None = None
    matched_documents: list[Document] | None = None
    conn = engine._require_connection(context)
    with (
        engine._bind_connection(conn),
        sqlite_read_scope(conn),
    ):
        hidden = _expired_search_keys(
            engine, conn, db_name, coll_name, operation_context,
        )
        rows = engine._load_search_index_rows(
            db_name,
            coll_name,
            name=query.index_name,
        )
        if not rows:
            message = f"search index not found with name [{query.index_name}]"
            raise OperationFailure(message)
        definition, physical_name, ready_at_epoch = rows[0]
        ready = search_index_is_ready_sync(ready_at_epoch)
        decision = decide_sqlite_search_backend(
            query,
            physical_name=physical_name,
            fts5_available=None,
            backend_materialized=False,
        )
        if is_text_search_query(query):
            resolved_physical_name = _read_search_backend(
                engine,
                conn,
                definition,
                physical_name,
            )
            fts5_available = engine._supports_fts5(conn)
            backend_materialized = bool(
                resolved_physical_name
                and engine._sqlite_table_exists(conn, resolved_physical_name),
            )
            decision = decide_sqlite_search_backend(
                query,
                physical_name=resolved_physical_name or physical_name,
                fts5_available=fts5_available,
                backend_materialized=backend_materialized,
            )
            if not supports_mql_candidate_prefilter(operation_context):
                downstream_filter_storage_keys, downstream_filter_description = (
                    None,
                    None,
                )
            else:
                downstream_filter_storage_keys, downstream_filter_description = (
                    _sqlite_candidate_storage_keys_for_downstream_filter(
                        engine,
                        conn,
                        physical_name=resolved_physical_name,
                        definition=definition,
                        filter_spec=downstream_filter_spec,
                    )
                )
            compound_should_candidates: list[list[str]] | None = None
            if isinstance(query, SearchCompoundQuery):
                (
                    candidate_storage_keys,
                    candidate_backend,
                    candidate_exact,
                    compound_should_candidates,
                    _non_candidateable_should,
                ) = _sqlite_compound_candidate_state(
                    engine,
                    conn,
                    physical_name=resolved_physical_name,
                    definition=definition,
                    query=query,
                    downstream_filter_storage_keys=downstream_filter_storage_keys,
                    downstream_filter_spec=downstream_filter_spec,
                    downstream_filter_exact=bool(
                        downstream_filter_description
                        and downstream_filter_description.get("exact"),
                    ),
                )
            else:
                candidate_storage_keys, candidate_backend, candidate_exact = (
                    _sqlite_candidate_storage_keys_for_query(
                        engine,
                        conn,
                        physical_name=resolved_physical_name,
                        query=query,
                        definition=definition,
                    )
                )
                if downstream_filter_storage_keys is not None:
                    if candidate_storage_keys is None:
                        candidate_storage_keys = downstream_filter_storage_keys
                        candidate_exact = False
                    else:
                        downstream_set = set(downstream_filter_storage_keys)
                        candidate_storage_keys = [
                            storage_key
                            for storage_key in candidate_storage_keys
                            if storage_key in downstream_set
                        ]
                        candidate_exact = candidate_exact and bool(
                            downstream_filter_description
                            and downstream_filter_description.get("exact"),
                        )
            if hidden and candidate_storage_keys:
                candidate_storage_keys = [
                    key for key in candidate_storage_keys if key not in hidden
                ]
            candidate_count_before_topk = (
                len(candidate_storage_keys)
                if candidate_storage_keys is not None
                else None
            )
            candidate_storage_keys, topk_prefilter = (
                _prune_candidate_storage_keys_for_topk(
                    engine,
                    conn,
                    db_name=db_name,
                    coll_name=coll_name,
                    physical_name=resolved_physical_name,
                    query=query,
                    candidate_storage_keys=candidate_storage_keys,
                    candidate_exact=bool(candidate_exact),
                    result_limit_hint=result_limit_hint,
                    should_candidates=compound_should_candidates,
                )
            )
            if isinstance(query, SearchCompoundQuery):
                compound_prefilter = _describe_compound_prefilter_sync(
                    engine,
                    conn,
                    physical_name=resolved_physical_name,
                    definition=definition,
                    query=query,
                    downstream_filter=downstream_filter_description,
                    downstream_filter_storage_keys=downstream_filter_storage_keys,
                )
            if candidate_backend is not None:
                decision = type(decision)(
                    backend=candidate_backend,
                    backend_available=True,
                    backend_materialized=backend_materialized,
                    fts5_available=fts5_available,
                    ann_available=decision.ann_available,
                    fts5_match=decision.fts5_match,
                    physical_name=decision.physical_name,
                )
        elif isinstance(query, SearchVectorQuery):
            resolved_physical_name = _read_search_backend(
                engine,
                conn,
                definition,
                physical_name,
            )
            if resolved_physical_name is not None:
                vector_state = ensure_vector_search_backend_sync(
                    engine,
                    conn,
                    db_name,
                    coll_name,
                    definition,
                    resolved_physical_name,
                    query.path,
                    hidden,
                )
                if not supports_mql_candidate_prefilter(operation_context):
                    vector_filter_storage_keys, vector_filter_description = None, None
                    downstream_filter_storage_keys, downstream_filter_description = (
                        None,
                        None,
                    )
                else:
                    vector_filter_storage_keys, vector_filter_description = (
                        vector_filter_candidate_storage_keys(
                            vector_state,
                            filter_spec=query.filter_spec,
                        )
                    )
                    (
                        downstream_filter_storage_keys,
                        downstream_filter_description,
                    ) = vector_filter_candidate_storage_keys(
                        vector_state,
                        filter_spec=downstream_filter_spec,
                    )
                if (
                    vector_filter_storage_keys is not None
                    and downstream_filter_storage_keys is not None
                ):
                    downstream_key_set = set(downstream_filter_storage_keys)
                    combined_prefilter_storage_keys = [
                        storage_key
                        for storage_key in vector_filter_storage_keys
                        if storage_key in downstream_key_set
                    ]
                elif vector_filter_storage_keys is not None:
                    combined_prefilter_storage_keys = vector_filter_storage_keys
                elif downstream_filter_storage_keys is not None:
                    combined_prefilter_storage_keys = downstream_filter_storage_keys
            decision = decide_sqlite_search_backend(
                query,
                physical_name=resolved_physical_name,
                fts5_available=fts5_available,
                backend_materialized=vector_state is not None,
                ann_available=True,
            )
        if isinstance(query, SearchVectorQuery) and vector_state is not None:
            (
                matched_vector_documents,
                candidates_requested,
                evaluated_count,
                documents_filtered,
                documents_filtered_by_min_score,
                exact_fallback_reason,
            ) = _sqlite_vector_candidate_documents(
                engine,
                db_name,
                coll_name,
                definition,
                query,
                vector_state,
                prefilter_storage_keys=(
                    combined_prefilter_storage_keys
                    if vector_state is not None
                    else None
                ),
                prefilter_exact=(
                    (
                        query.filter_spec is None
                        or bool(
                            vector_filter_description
                            and vector_filter_description.get("exact"),
                        )
                    )
                    and (
                        downstream_filter_spec is None
                        or bool(
                            downstream_filter_description
                            and downstream_filter_description.get("exact"),
                        )
                    )
                ),
                query_filter_spec=query.filter_spec,
                query_prefilter_exact=(
                    query.filter_spec is None
                    or bool(
                        vector_filter_description
                        and vector_filter_description.get("exact"),
                    )
                ),
                downstream_filter_spec=downstream_filter_spec,
                downstream_prefilter_exact=(
                    downstream_filter_spec is None
                    or bool(
                        downstream_filter_description
                        and downstream_filter_description.get("exact"),
                    )
                ),
                operation_context=operation_context,
            )
            candidates_evaluated = evaluated_count
        if is_text_search_query(query) and ready:
            matched_documents = search_documents_sync(
                engine,
                db_name,
                coll_name,
                operator,
                spec,
                max_time_ms,
                context,
                None,
                downstream_filter_spec,
                search_query_for_counting(query),
                operation_context,
            )
    vector_filter_mode = (
        _vector_filter_mode(query.filter_spec, vector_filter_description)
        if isinstance(query, SearchVectorQuery)
        else None
    )
    downstream_vector_filter_mode = (
        _vector_filter_mode(
            downstream_filter_spec,
            downstream_filter_description,
        )
        if isinstance(query, SearchVectorQuery)
        else None
    )
    query_prefilter_candidate_count = (
        None
        if not isinstance(query, SearchVectorQuery) or query.filter_spec is None
        else len(vector_filter_storage_keys)
        if vector_filter_storage_keys is not None
        else (vector_state.valid_vectors if vector_state is not None else None)
    )
    downstream_prefilter_candidate_count = (
        None
        if not isinstance(query, SearchVectorQuery) or downstream_filter_spec is None
        else len(downstream_filter_storage_keys)
        if downstream_filter_storage_keys is not None
        else (vector_state.valid_vectors if vector_state is not None else None)
    )
    vector_prefilter_candidate_count = (
        len(combined_prefilter_storage_keys)
        if isinstance(query, SearchVectorQuery)
        and combined_prefilter_storage_keys is not None
        else (
            vector_state.valid_vectors
            if isinstance(query, SearchVectorQuery) and vector_state is not None
            else None
        )
    )
    vector_documents_matched_before_limit = (
        len(matched_vector_documents)
        if isinstance(query, SearchVectorQuery) and matched_vector_documents is not None
        else None
    )
    vector_score_breakdown = (
        {
            "similarity": (
                vector_state.similarity
                if vector_state is not None
                else query.similarity
            ),
            "scoreField": "vectorSearchScore",
            "scoreDirection": "higher-is-better",
            "scoreFormula": (
                "dot(query, candidate) / (||query|| * ||candidate||)"
                if (
                    vector_state.similarity
                    if vector_state is not None
                    else query.similarity
                )
                == "cosine"
                else (
                    "sum(query[i] * candidate[i])"
                    if (
                        vector_state.similarity
                        if vector_state is not None
                        else query.similarity
                    )
                    == "dotProduct"
                    else "-sqrt(sum((query[i] - candidate[i])^2))"
                )
            ),
            "minScore": query.min_score,
            "documentsFilteredByMinScore": documents_filtered_by_min_score,
            "backend": decision.backend,
            "exactBaseline": True,
        }
        if isinstance(query, SearchVectorQuery)
        else None
    )
    vector_candidate_plan = (
        {
            "mode": "ann" if decision.backend == "usearch" else "exact",
            "requestedCandidates": candidates_requested,
            "evaluatedCandidates": candidates_evaluated,
            "prefilterCandidateCount": vector_prefilter_candidate_count,
            "documentsMatchedBeforeLimit": vector_documents_matched_before_limit,
            "documentsScanned": (
                vector_state.documents_scanned if vector_state is not None else None
            ),
            "candidateExpansionStrategy": (
                "adaptive-retention"
                if query.filter_spec is not None or downstream_filter_spec is not None
                else None
            ),
            "exactFallbackReason": exact_fallback_reason,
            "topKLimitHint": result_limit_hint,
            "queryPrefilterCandidateCount": query_prefilter_candidate_count,
            "downstreamPrefilterCandidateCount": downstream_prefilter_candidate_count,
            "combinedPrefilterCandidateCount": vector_prefilter_candidate_count,
            "prefilterRetentionRatio": _safe_ratio(
                vector_prefilter_candidate_count,
                vector_state.documents_scanned if vector_state is not None else None,
            ),
            "evaluationRetentionRatio": _safe_ratio(
                candidates_evaluated,
                vector_prefilter_candidate_count,
            ),
            "matchedBeforeLimitRatio": _safe_ratio(
                vector_documents_matched_before_limit,
                candidates_evaluated,
            ),
            "prefilterIntersection": _prefilter_intersection_summary(
                query_filter_applied=query.filter_spec is not None,
                downstream_filter_applied=downstream_filter_spec is not None,
                query_prefilter_candidate_count=query_prefilter_candidate_count,
                downstream_prefilter_candidate_count=downstream_prefilter_candidate_count,
                combined_prefilter_candidate_count=vector_prefilter_candidate_count,
            ),
            "prefilterSources": [
                source
                for source in (
                    _prefilter_source(
                        source="queryFilter",
                        filter_spec=query.filter_spec,
                        filter_description=vector_filter_description,
                    ),
                    _prefilter_source(
                        source="downstreamFilter",
                        filter_spec=downstream_filter_spec,
                        filter_description=downstream_filter_description,
                    ),
                )
                if source is not None
            ],
        }
        if isinstance(query, SearchVectorQuery)
        else None
    )
    vector_hybrid_retrieval = (
        {
            "filterMode": vector_filter_mode,
            "queryFilterMode": vector_filter_mode,
            "downstreamFilterMode": downstream_vector_filter_mode,
            "queryFilter": (
                deepcopy(query.filter_spec) if query.filter_spec is not None else None
            ),
            "downstreamFilter": (
                deepcopy(downstream_filter_spec)
                if downstream_filter_spec is not None
                else None
            ),
            "prefilter": deepcopy(vector_filter_description),
            "residual": _vector_filter_residual_description(
                query.filter_spec,
                vector_filter_description,
            ),
            "queryFilterPrefilter": deepcopy(vector_filter_description),
            "queryFilterResidual": _vector_filter_residual_description(
                query.filter_spec,
                vector_filter_description,
            ),
            "downstreamFilterPrefilter": deepcopy(
                downstream_filter_description,
            ),
            "downstreamFilterResidual": _vector_filter_residual_description(
                downstream_filter_spec,
                downstream_filter_description,
            ),
            "queryPrefilterCandidateCount": query_prefilter_candidate_count,
            "downstreamPrefilterCandidateCount": downstream_prefilter_candidate_count,
            "combinedPrefilterCandidateCount": vector_prefilter_candidate_count,
            "documentsFilteredPostCandidate": documents_filtered,
        }
        if isinstance(query, SearchVectorQuery)
        else None
    )
    vector_pruning_summary = (
        _vector_pruning_summary(
            documents_scanned=(
                vector_state.documents_scanned if vector_state is not None else None
            ),
            prefilter_candidate_count=vector_prefilter_candidate_count,
            candidates_evaluated=candidates_evaluated,
            post_candidate_filtered_count=documents_filtered,
            min_score_filtered_count=documents_filtered_by_min_score,
        )
        if isinstance(query, SearchVectorQuery)
        else None
    )

    observed_match_count = (
        len(matched_documents)
        if matched_documents is not None
        else vector_documents_matched_before_limit
    )
    returned_hit_count = observed_match_count
    if returned_hit_count is not None and result_limit_hint is not None:
        returned_hit_count = min(returned_hit_count, result_limit_hint)
    if returned_hit_count is not None and isinstance(query, SearchVectorQuery):
        returned_hit_count = min(returned_hit_count, query.limit)

    return QueryPlanExplanation(
        engine="sqlite",
        strategy="search",
        plan=(
            "usearch-vector-search"
            if isinstance(query, SearchVectorQuery) and decision.backend == "usearch"
            else (
                "python-vector-search"
                if isinstance(query, SearchVectorQuery)
                else f"{decision.backend}-search"
            )
        ),
        sort=None,
        skip=0,
        limit=None,
        hint=None,
        hinted_index=query.index_name,
        comment=None,
        max_time_ms=max_time_ms,
        details={
            "operator": operator,
            "index": query.index_name,
            "backend": decision.backend,
            "status": "READY" if ready else "PENDING",
            "backendAvailable": decision.backend_available,
            "backendMaterialized": decision.backend_materialized,
            "physicalName": decision.physical_name,
            "readyAtEpoch": ready_at_epoch,
            "fts5Available": decision.fts5_available,
            "annAvailable": decision.ann_available,
            "definition": build_search_index_document(
                definition,
                ready=ready,
                ready_at_epoch=ready_at_epoch,
            ),
            **search_query_explain_details(query, definition=definition),
            "collectorPushdown": sqlite_search_collector_pushdown_plan(query),
            "similarity": (
                vector_state.similarity
                if isinstance(query, SearchVectorQuery) and vector_state is not None
                else query.similarity
                if isinstance(query, SearchVectorQuery)
                else None
            ),
            "fts5_match": decision.fts5_match,
            "candidateExact": candidate_exact if is_text_search_query(query) else None,
            "postCandidateValidationRequired": (
                is_text_search_query(query) and candidate_exact is False
            ),
            "vector_paths": (
                list(vector_field_paths(definition))
                if definition.index_type == "vectorSearch"
                else None
            ),
            "mode": (
                "ann"
                if isinstance(query, SearchVectorQuery)
                and decision.backend == "usearch"
                else "exact"
                if isinstance(query, SearchVectorQuery)
                else None
            ),
            "filterMode": vector_filter_mode,
            "downstreamFilterMode": downstream_vector_filter_mode,
            "candidateExpansionStrategy": (
                "adaptive-retention"
                if isinstance(query, SearchVectorQuery)
                and (
                    query.filter_spec is not None or downstream_filter_spec is not None
                )
                else None
            ),
            "vectorFilterPrefilter": (
                vector_filter_description
                if isinstance(query, SearchVectorQuery)
                else None
            ),
            "vectorFilterResidual": (
                _vector_filter_residual_description(
                    query.filter_spec,
                    vector_filter_description,
                )
                if isinstance(query, SearchVectorQuery)
                else None
            ),
            "downstreamFilterCandidatePrefilter": (
                deepcopy(downstream_filter_description)
                if isinstance(query, SearchVectorQuery)
                else None
            ),
            "downstreamFilterResidual": (
                _vector_filter_residual_description(
                    downstream_filter_spec,
                    downstream_filter_description,
                )
                if isinstance(query, SearchVectorQuery)
                else None
            ),
            "prefilterCandidateCount": vector_prefilter_candidate_count,
            "queryPrefilterCandidateCount": query_prefilter_candidate_count,
            "downstreamPrefilterCandidateCount": downstream_prefilter_candidate_count,
            "candidateCount": (
                len(candidate_storage_keys)
                if candidate_storage_keys is not None
                else None
            ),
            "candidateCountBeforeTopK": candidate_count_before_topk,
            "candidatePrefilterExact": candidate_exact,
            "compoundPrefilter": compound_prefilter,
            "topKLimitHint": result_limit_hint,
            "topKPrefilter": topk_prefilter,
            "rankingSource": (
                "fts-materialized-entries"
                if isinstance(query, SearchCompoundQuery)
                and candidate_exact
                and _compound_entry_ranking_supported(
                    query,
                    physical_name=resolved_physical_name,
                )
                else None
            ),
            "downstreamFilterPrefilter": (
                deepcopy(downstream_filter_spec)
                if downstream_filter_spec is not None
                else None
            ),
            "exactFallbackReason": exact_fallback_reason,
            "candidatesEvaluated": (
                candidates_evaluated
                if isinstance(query, SearchVectorQuery) and vector_state is not None
                else None
            ),
            "candidatesRequested": (
                candidates_requested
                if isinstance(query, SearchVectorQuery) and vector_state is not None
                else None
            ),
            "documentsFiltered": (
                documents_filtered
                if isinstance(query, SearchVectorQuery)
                and (
                    query.filter_spec is not None or downstream_filter_spec is not None
                )
                else None
            ),
            "documentsMatchedBeforeLimit": vector_documents_matched_before_limit,
            "queryMatchedCount": (
                observed_match_count if downstream_filter_spec is None else None
            ),
            "returnedHitCount": returned_hit_count,
            "downstreamFilteredCount": (
                documents_filtered
                if isinstance(query, SearchVectorQuery)
                and downstream_filter_spec is not None
                and query.filter_spec is None
                else None
            ),
            "documentsFilteredByMinScore": (
                documents_filtered_by_min_score
                if isinstance(query, SearchVectorQuery) and query.min_score is not None
                else None
            ),
            "documentsScanned": (
                vector_state.documents_scanned
                if isinstance(query, SearchVectorQuery) and vector_state is not None
                else None
            ),
            "validVectors": (
                vector_state.valid_vectors
                if isinstance(query, SearchVectorQuery) and vector_state is not None
                else None
            ),
            "invalidVectors": (
                vector_state.invalid_vectors
                if isinstance(query, SearchVectorQuery) and vector_state is not None
                else None
            ),
            "vectorBackend": (
                vector_backend_stats_document(vector_state)
                if isinstance(query, SearchVectorQuery) and vector_state is not None
                else None
            ),
            "scoreBreakdown": vector_score_breakdown,
            "candidatePlan": vector_candidate_plan,
            "hybridRetrieval": vector_hybrid_retrieval,
            "pruningSummary": vector_pruning_summary,
        },
    )


def plan_search_documents_sync(
    engine: _SQLiteSearchRuntimeEngine,
    db_name: str,
    coll_name: str,
    request: SearchRequest,
) -> QueryPlanExplanation:
    """Describe the SQLite Search plan without materializing backends."""
    query = request.query
    conn = engine._require_connection(request.operation_context.session)
    with engine._bind_connection(conn):
        rows = engine._load_search_index_rows(
            db_name,
            coll_name,
            name=query.index_name,
        )
        if not rows:
            message = f"search index not found with name [{query.index_name}]"
            raise OperationFailure(message)
        definition, physical_name, ready_at_epoch = rows[0]
        ready = search_index_is_ready_sync(ready_at_epoch)
        fts5_available = engine._supports_fts5(conn)
        backend_materialized = bool(
            physical_name and engine._sqlite_table_exists(conn, physical_name),
        )
    ensure_search_index_query_supported(
        definition,
        query,
        ready=ready,
        enforce_ready=False,
    )
    decision = decide_sqlite_search_backend(
        query,
        physical_name=physical_name,
        fts5_available=fts5_available,
        backend_materialized=backend_materialized,
    )
    return QueryPlanExplanation(
        engine="sqlite",
        strategy="search",
        plan=(
            "usearch-vector-search"
            if isinstance(query, SearchVectorQuery) and decision.backend == "usearch"
            else (
                "python-vector-search"
                if isinstance(query, SearchVectorQuery)
                else f"{decision.backend}-search"
            )
        ),
        sort=None,
        skip=0,
        limit=None,
        hint=None,
        hinted_index=query.index_name,
        comment=None,
        max_time_ms=request.max_time_ms,
        details={
            "operator": request.operator,
            "index": query.index_name,
            "backend": decision.backend,
            "status": "READY" if ready else "PENDING",
            "backendAvailable": decision.backend_available,
            "backendMaterialized": decision.backend_materialized,
            "physicalName": decision.physical_name,
            "readyAtEpoch": ready_at_epoch,
            "fts5Available": decision.fts5_available,
            "annAvailable": decision.ann_available,
            "fts5_match": decision.fts5_match,
            "definition": build_search_index_document(
                definition,
                ready=ready,
                ready_at_epoch=ready_at_epoch,
            ),
            "verbosity": SearchExplainVerbosity.QUERY_PLANNER.value,
            "executionStats": None,
            "topKLimitHint": request.result_limit_hint,
            "downstreamFilterPrefilter": deepcopy(
                request.downstream_filter_spec,
            ),
            **search_query_explain_details(query, definition=definition),
            "collectorPushdown": sqlite_search_collector_pushdown_plan(query),
        },
    )
