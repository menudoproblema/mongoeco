import random

from copy import deepcopy
from typing import Any

from mongoeco.compat import MONGODB_DIALECT_70, MongoDialect
from mongoeco.core.aggregation.planning import (
    _match_spec_contains_expr,
    _projection_flag,
    _require_projection_for_dialect,
    _require_replace_root_spec,
    _require_sample_spec,
    _require_unset_spec,
)
from mongoeco.core.aggregation.runtime import (
    _MISSING,
    _expression_truthy,
    evaluate_expression,
)
from mongoeco.core.collation import CollationSpec
from mongoeco.core.filtering import QueryEngine
from mongoeco.core.projections import (
    _delete_projection_value,
    apply_computed_projection_fields,
    apply_projection,
)
from mongoeco.core.query_operators import (
    require_non_empty_document_clause_list,
)
from mongoeco.core.query_plan import compile_filter
from mongoeco.core.runtime_metadata import (
    RuntimeDocumentState,
    _RuntimeReadDocument,
    ensure_runtime_state,
    runtime_read_document,
)
from mongoeco.core.server_errors import server_error
from mongoeco.core.work_control import iter_with_deadline
from mongoeco.errors import OperationFailure
from mongoeco.types import Document


_NO_EXPR = object()


def _apply_match(  # noqa: PLR0913
    documents: list[Document],
    spec: object,
    variables: dict[str, Any] | None = None,
    *,
    dialect: MongoDialect = MONGODB_DIALECT_70,
    collation: CollationSpec | None = None,
    deadline: float | None = None,
) -> list[Document]:
    if not isinstance(spec, dict):
        raise OperationFailure("$match requires a document specification")

    def _match_spec(document: Document, match_spec: dict[str, Any]) -> bool:
        expr = match_spec.get("$expr", _NO_EXPR)
        filter_spec = {
            key: value for key, value in match_spec.items() if key != "$expr"
        }
        if "$and" in filter_spec:
            clauses = require_non_empty_document_clause_list(
                filter_spec.pop("$and"),
                operator="$and",
                context="$match",
            )
            if not all(_match_spec(document, clause) for clause in clauses):
                return False
        if "$or" in filter_spec:
            clauses = require_non_empty_document_clause_list(
                filter_spec.pop("$or"),
                operator="$or",
                context="$match",
            )
            if not any(_match_spec(document, clause) for clause in clauses):
                return False
        if "$nor" in filter_spec:
            clauses = require_non_empty_document_clause_list(
                filter_spec.pop("$nor"),
                operator="$nor",
                context="$match",
            )
            if any(_match_spec(document, clause) for clause in clauses):
                return False
        if filter_spec:
            plan = compile_filter(filter_spec, dialect=dialect)
            if not QueryEngine.match_plan(
                document,
                plan,
                dialect=dialect,
                collation=collation,
                variables=variables,
            ):
                return False
        if expr is not _NO_EXPR and not _expression_truthy(
            evaluate_expression(document, expr, variables, dialect=dialect),
            dialect=dialect,
        ):
            return False
        return True

    if _match_spec_contains_expr(spec):
        return [
            document
            for document in iter_with_deadline(documents, deadline)
            if _match_spec(document, spec)
        ]

    plan = compile_filter(spec, dialect=dialect) if spec else None
    result: list[Document] = []
    for document in iter_with_deadline(documents, deadline):
        if plan is not None and not QueryEngine.match_plan(
            document,
            plan,
            dialect=dialect,
            collation=collation,
            variables=variables,
        ):
            continue
        result.append(document)
    return result


class _AddedFields:
    """Ordered destinations of an aggregation $set or $addFields stage."""

    def __init__(self):
        self.fields = {}

    @classmethod
    def from_spec(cls, spec):
        if not isinstance(spec, dict):
            message = "$addFields requires a document specification"
            raise server_error(message, code=40272)
        root = cls()
        for path, expression in spec.items():
            if not isinstance(path, str):
                message = "$addFields field names must be strings"
                raise server_error(message, code=2)
            if not path or path.endswith("."):
                message = f"Invalid field path '{path}'"
                raise server_error(message, code=40353 if path else 40352)
            root._insert(path.split("."), expression, path)
        return root

    def _insert(self, parts, expression, path):
        name, *tail = parts
        if not name:
            message = "FieldPath field names may not be empty strings"
            raise server_error(message, code=15998)
        embedded = (
            not tail
            and isinstance(expression, dict)
            and bool(expression)
            and not any(
                isinstance(key, str) and key.startswith("$") for key in expression
            )
        )
        if not tail and not embedded and name not in self.fields:
            self.fields[name] = expression
            return
        if name not in self.fields:
            self.fields[name] = _AddedFields()
        node = self.fields[name]
        if not isinstance(node, _AddedFields) or not (tail or embedded):
            message = f"Conflicting paths in $addFields at {path}"
            raise server_error(message, code=40176)
        if tail:
            node._insert(tail, expression, path)
        else:
            for child, value in expression.items():
                if not isinstance(child, str) or "." in child:
                    message = "Dotted field name in an embedded object"
                    raise server_error(message, code=40183)
                node._insert([child], value, f"{path}.{child}")

    def destinations(self, prefix=""):
        for name, value in self.fields.items():
            path = prefix + name
            if isinstance(value, _AddedFields):
                yield from value.destinations(path + ".")
            else:
                yield path

    def apply(self, document, variables, *, dialect):
        output = (
            document.public_document()
            if isinstance(document, RuntimeDocumentState)
            else deepcopy(document)
        )

        def evaluate(expression):
            return evaluate_expression(document, expression, variables, dialect=dialect)

        return self._apply_to(output, evaluate)

    def _apply_to(self, target, evaluate):
        if isinstance(target, list):
            for index, member in enumerate(target):
                target[index] = self._apply_to(member, evaluate)
            return target
        if not isinstance(target, dict):
            target = {}
        for name, item in self.fields.items():
            if isinstance(item, _AddedFields):
                target[name] = item._apply_to(target.get(name), evaluate)
            else:
                value = evaluate(item)
                if value is _MISSING:
                    target.pop(name, None)
                else:
                    target[name] = deepcopy(value)
        return target


def _apply_add_fields(
    documents: list[Document],
    spec: object,
    variables: dict[str, Any] | None = None,
    *,
    dialect: MongoDialect = MONGODB_DIALECT_70,
    deadline: float | None = None,
) -> list[Document]:
    fields = _AddedFields.from_spec(spec)
    return [
        fields.apply(document, variables, dialect=dialect)
        for document in iter_with_deadline(documents, deadline)
    ]


def _apply_unset(
    documents: list[Document],
    spec: object,
    *,
    deadline: float | None = None,
) -> list[Document]:
    fields = _require_unset_spec(spec)
    result: list[Document] = []
    for document in iter_with_deadline(documents, deadline):
        trimmed = deepcopy(document)
        for field in fields:
            _delete_projection_value(trimmed, field)
        result.append(trimmed)
    return result


def _apply_sample(
    documents: list[Document], spec: object, *, dialect=MONGODB_DIALECT_70
) -> list[Document]:
    size = _require_sample_spec(spec, dialect=dialect)
    if size == 0:
        return []
    sample_size = min(size, len(documents))
    return random.sample(documents, sample_size)


def _apply_project(
    documents: list[Document],
    spec: object,
    variables: dict[str, Any] | None = None,
    *,
    dialect: MongoDialect = MONGODB_DIALECT_70,
    deadline: float | None = None,
) -> list[Document]:
    if any(isinstance(document, _RuntimeReadDocument) for document in documents):
        from mongoeco.core.aggregation.runtime_state import (  # noqa: PLC0415 - state execution delegates to this stage
            _apply_project_states,
        )

        states = _apply_project_states(
            [ensure_runtime_state(document) for document in documents],
            spec,
            variables,
            dialect=dialect,
            deadline=deadline,
        )
        return [runtime_read_document(state) for state in states]
    projection = _require_projection_for_dialect(spec, dialect=dialect)
    computed_fields = {
        key: value
        for key, value in projection.items()
        if _projection_flag(value, dialect=dialect) is None
    }
    if not computed_fields:
        return [
            apply_projection(
                document.public_document()
                if isinstance(document, RuntimeDocumentState)
                else document,
                projection,
                dialect=dialect,
            )
            for document in iter_with_deadline(documents, deadline)
        ]

    include_fields = {
        key: _projection_flag(value, dialect=dialect)
        for key, value in projection.items()
        if _projection_flag(value, dialect=dialect) is not None
    }
    include_id = "_id" not in computed_fields and include_fields.get("_id", 1) != 0
    result: list[Document] = []
    for source in iter_with_deadline(documents, deadline):
        document = (
            source.public_document()
            if isinstance(source, RuntimeDocumentState)
            else source
        )
        projected: Document = {}
        include_mode = any(
            value == 1 for key, value in include_fields.items() if key != "_id"
        )
        if include_mode:
            flags = (
                {**include_fields, "_id": 0}
                if "_id" in computed_fields
                else include_fields
            )
            projected = apply_projection(document, flags, dialect=dialect)
        elif include_id and "_id" in document:
            projected["_id"] = deepcopy(document["_id"])
        apply_computed_projection_fields(
            projected, source, computed_fields, variables, dialect=dialect
        )
        result.append(projected)
    return result


def _apply_replace_root(
    documents: list[Document],
    spec: object,
    variables: dict[str, Any] | None = None,
    *,
    dialect: MongoDialect = MONGODB_DIALECT_70,
    deadline: float | None = None,
) -> list[Document]:
    new_root_spec = _require_replace_root_spec(spec)
    result: list[Document] = []
    for document in iter_with_deadline(documents, deadline):
        new_root = evaluate_expression(
            document, new_root_spec, variables, dialect=dialect
        )
        if not isinstance(new_root, dict):
            raise server_error(
                "$replaceRoot newRoot must evaluate to a document", code=40228
            )
        result.append(deepcopy(new_root))
    return result
