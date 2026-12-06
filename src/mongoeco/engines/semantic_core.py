from collections.abc import Callable, Iterable, Mapping
from contextlib import contextmanager
from copy import deepcopy
from dataclasses import dataclass, field

from mongoeco.api.operations import FindOperation, UpdateOperation
from mongoeco.compat import MONGODB_DIALECT_70, MongoDialect
from mongoeco.core.bson_size import (
    BSON_OBJECT_TOO_LARGE,
    MAX_DOCUMENT_BYTES,
    MAX_INTERNAL_DOCUMENT_BYTES,
    bson_document_size,
    oversized_bson_message,
)
from mongoeco.core.codec import DocumentCodec
from mongoeco.core.collation import CollationSpec, normalize_collation
from mongoeco.core.compiled_query import CompiledQuery
from mongoeco.core.expression_context import (
    ExpressionExecutionContext,
    ensure_expression_context,
)
from mongoeco.core.filtering import QueryEngine
from mongoeco.core.identity import (
    assert_valid_replacement_fields,
    assert_valid_upsert_document_id,
    document_with_id_first,
    materialize_replacement_document,
    preserve_and_validate_pipeline_id,
    replacement_document_changed,
    substitute_empty_root_timestamps,
)
from mongoeco.core.operation_context import OperationContext
from mongoeco.core.operation_limits import enforce_deadline, operation_deadline
from mongoeco.core.operators import (
    CompiledExecutableUpdatePlan,
    apply_update_with_change,
)
from mongoeco.core.projections import _ProjectionExecutor
from mongoeco.core.query_plan import MatchAll, QueryNode, ensure_query_plan
from mongoeco.core.schema_validation import (
    CompiledCollectionValidator,
    SchemaValidationResult,
    compile_collection_validator,
    schema_failure_details,
)
from mongoeco.core.search import ClassicTextQuery, strip_search_result_metadata
from mongoeco.core.runtime_metadata import RuntimeDocumentState, runtime_read_document
from mongoeco.core.server_errors import ServerDiagnostic, server_error
from mongoeco.core.sorting import sort_documents, sort_documents_limited
from mongoeco.errors import DocumentValidationFailure, WriteError
from mongoeco.types import (
    CollationDocument,
    Document,
    DocumentId,
    ObjectId,
    ExecutionLineageStep,
    Filter,
    PhysicalPlanStep,
    PlanningIssue,
    Projection,
    QueryPlanExplanation,
    SortSpec,
)


@dataclass(frozen=True, slots=True)
class EngineFindSemantics:
    filter_spec: Filter | None
    selector_filter: Filter | None
    query_plan: QueryNode
    text_query: ClassicTextQuery | None
    projection: Projection | None
    collation: CollationSpec | None
    sort: SortSpec | None
    skip: int
    limit: int | None
    hint: str | object | None
    comment: object | None
    max_time_ms: int | None
    dialect: MongoDialect
    variables: ExpressionExecutionContext = field(
        default_factory=ExpressionExecutionContext
    )
    compiled_query: CompiledQuery | None = field(
        default=None, compare=False, hash=False
    )
    operation_context: OperationContext | None = field(
        default=None,
        compare=False,
        hash=False,
    )
    _deadline: float | None = field(default=None, compare=False, hash=False)

    def __post_init__(self) -> None:
        if self.operation_context is not None:
            if self.dialect is not self.operation_context.dialect:
                message = "read dialect diverges from OperationContext"
                raise ValueError(message)
            if self.collation != self.operation_context.collation:
                message = "read collation diverges from OperationContext"
                raise ValueError(message)
            if self.variables is not self.operation_context.expressions:
                message = "read variables diverge from OperationContext"
                raise ValueError(message)
        if self._deadline is None and self.max_time_ms is not None:
            object.__setattr__(
                self,
                "_deadline",
                operation_deadline(self.max_time_ms),
            )

    @property
    def deadline(self) -> float | None:
        return self._deadline


@dataclass(frozen=True, slots=True)
class EngineReadExecutionPlan:
    semantics: EngineFindSemantics
    strategy: str
    execution_lineage: tuple[ExecutionLineageStep, ...]
    physical_plan: tuple[PhysicalPlanStep, ...] = ()
    fallback_reason: str | None = None


@dataclass(frozen=True, slots=True)
class EngineUpdateSemantics:
    filter_spec: Filter
    query_plan: QueryNode
    selector_plan: QueryNode | None
    compiled_update_plan: CompiledExecutableUpdatePlan
    compiled_upsert_plan: CompiledExecutableUpdatePlan
    selector_filter: Filter
    collation: CollationSpec | None
    sort: SortSpec | None
    hint: str | object | None
    dialect: MongoDialect
    variables: ExpressionExecutionContext = field(
        default_factory=ExpressionExecutionContext
    )
    operation_context: OperationContext | None = field(
        default=None,
        compare=False,
        hash=False,
    )

    def __post_init__(self) -> None:
        if self.operation_context is None:
            return
        if self.dialect is not self.operation_context.dialect:
            message = "update dialect diverges from OperationContext"
            raise ValueError(message)
        if self.collation != self.operation_context.collation:
            message = "update collation diverges from OperationContext"
            raise ValueError(message)
        if self.variables is not self.operation_context.expressions:
            message = "update variables diverge from OperationContext"
            raise ValueError(message)


def materialize_matched_update(
    original: Document,
    replacement: Document | None,
    semantics: EngineUpdateSemantics,
    *,
    capture: bool,
) -> tuple[Document, bool, Document | None]:
    """Derive the post-image and change before either engine touches storage."""
    if replacement is None:
        document = deepcopy(original)
        modified, change = apply_update_with_change(
            semantics.compiled_update_plan, document,
            variables=semantics.variables, capture=capture,
        )
        return document, modified, change
    document = materialize_replacement_document(original, replacement)
    assert_valid_replacement_fields(document)
    document = substitute_empty_root_timestamps(document, semantics.variables.now)
    preserve_and_validate_pipeline_id(original, document, dialect=semantics.dialect)
    return document, replacement_document_changed(original, document, replacement), None


def materialize_upsert(
    seed: Document | None,
    replacement: Document | None,
    semantics: EngineUpdateSemantics,
    *,
    new_object_id: Callable[[], DocumentId] = ObjectId,
) -> Document:
    document = deepcopy(seed if seed is not None else replacement or {})
    if replacement is None:
        semantics.compiled_upsert_plan.apply(document, variables=semantics.variables)
    if "_id" not in document:
        document["_id"] = new_object_id()
    if replacement is not None:
        document = substitute_empty_root_timestamps(document, semantics.variables.now)
    document = document_with_id_first(document)
    assert_valid_upsert_document_id(
        document["_id"], is_replacement=replacement is not None
    )
    return document


def compile_collection_validation_semantics(
    options: dict[str, object] | CompiledCollectionValidator | None,
    *,
    dialect: MongoDialect | None = None,
) -> CompiledCollectionValidator | None:
    if isinstance(options, CompiledCollectionValidator):
        return options
    return compile_collection_validator(options, dialect=dialect)


@contextmanager
def insert_batch_preflight(documents):
    """Mark failures that provably precede every document write in this batch."""
    try:
        yield
    except WriteError as error:
        error._unwritten_insert_batch = documents
        raise


def validate_insert_size(document: Document, *, allow_opaque: bool = False) -> None:
    size = bson_document_size(document, allow_opaque=allow_opaque)
    if size > MAX_DOCUMENT_BYTES:
        message = (
            f"object to insert too large. size in bytes: {size}, "
            f"max size: {MAX_DOCUMENT_BYTES}"
        )
        raise WriteError(message, code=BSON_OBJECT_TOO_LARGE)


def validate_updated_size(
    document: Document,
    dialect: MongoDialect,
    *,
    upsert: bool = False,
    allow_opaque: bool = False,
) -> None:
    size = bson_document_size(document, allow_opaque=allow_opaque)
    if size <= MAX_DOCUMENT_BYTES:
        return
    if size > MAX_INTERNAL_DOCUMENT_BYTES and dialect.key != "9.0":
        message = oversized_bson_message(size, document)
        code = BSON_OBJECT_TOO_LARGE
    elif upsert:
        message = f"Document to upsert is larger than {MAX_DOCUMENT_BYTES}"
        code = BSON_OBJECT_TOO_LARGE if dialect.key == "9.0" else 17420
    else:
        message = f"Resulting document after update is larger than {MAX_DOCUMENT_BYTES}"
        code = 17419 if dialect.key == "7.0" else BSON_OBJECT_TOO_LARGE
    raise server_error(message, code=code, reason="stored_document_size")


def validate_collection_document(
    document: Document,
    *,
    options: dict[str, object] | None,
    original_document: Document | None = None,
    is_upsert_insert: bool = False,
    dialect: MongoDialect | None = None,
) -> SchemaValidationResult:
    validator = compile_collection_validation_semantics(options, dialect=dialect)
    if validator is None:
        return SchemaValidationResult(valid=True)
    return validator.validate_document(
        document,
        original_document=original_document,
        is_upsert_insert=is_upsert_insert,
        dialect=dialect,
    )


def enforce_collection_document_validation(
    document: Document,
    *,
    options: dict[str, object] | CompiledCollectionValidator | None,
    original_document: Document | None = None,
    is_upsert_insert: bool = False,
    dialect: MongoDialect | None = None,
) -> None:
    validator = compile_collection_validation_semantics(options, dialect=dialect)
    if validator is None:
        return
    result = validator.validate_document(
        document,
        original_document=original_document,
        is_upsert_insert=is_upsert_insert,
        dialect=dialect,
    )
    if result.valid or validator.validation_action == "warn":
        return

    schema = (getattr(validator, "raw_validator", None) or {}).get("$jsonSchema")
    context = {
        "errInfo": {
            "failingDocumentId": document.get("_id"),
            "details": {
                "operatorName": "$jsonSchema" if schema is not None else "$and",
                "schemaRulesNotSatisfied": schema_failure_details(result)
                if schema is not None
                else [{"reason": issue.message} for issue in result.issues],
            },
        }
    }
    diagnostic = ServerDiagnostic(
        121,
        "Document failed validation",
        context=DocumentCodec.to_pymongo(DocumentCodec.to_public(context)),
    )
    error = DocumentValidationFailure._from_server_document(
        diagnostic.message, code=121, details=diagnostic.item_document()
    )
    error._server_diagnostic = diagnostic
    raise error


def compile_find_semantics(
    filter_spec: Filter | None = None,
    selector_filter: Filter | None = None,
    *,
    plan: QueryNode | None = None,
    text_query: ClassicTextQuery | None = None,
    projection: Projection | None = None,
    collation: CollationDocument | None = None,
    sort: SortSpec | None = None,
    skip: int = 0,
    limit: int | None = None,
    hint: str | object | None = None,
    comment: object | None = None,
    max_time_ms: int | None = None,
    dialect: MongoDialect | None = None,
    compiled_query: CompiledQuery | None = None,
    variables: Mapping[str, object] | None = None,
    operation_context: OperationContext | None = None,
) -> EngineFindSemantics:
    effective_dialect = (
        operation_context.dialect
        if operation_context is not None
        else (dialect or MONGODB_DIALECT_70)
    )
    if skip < 0:
        raise ValueError("skip must be >= 0")
    if limit is not None and limit < 0:
        raise ValueError("limit must be >= 0")
    effective_collation = normalize_collation(
        operation_context.collation if operation_context is not None else collation
    )
    effective_selector_filter = (
        filter_spec if selector_filter is None else selector_filter
    )
    query_plan = ensure_query_plan(
        effective_selector_filter,
        plan,
        dialect=effective_dialect,
        variables=operation_context.expressions
        if operation_context is not None
        else variables,
    )

    return EngineFindSemantics(
        filter_spec=filter_spec,
        selector_filter=effective_selector_filter,
        query_plan=query_plan,
        text_query=text_query,
        projection=projection,
        collation=effective_collation,
        sort=sort,
        skip=skip,
        limit=limit,
        hint=hint,
        comment=comment,
        max_time_ms=max_time_ms,
        dialect=effective_dialect,
        variables=(
            operation_context.expressions
            if operation_context is not None
            else ensure_expression_context(variables)
        ),
        compiled_query=compiled_query
        if compiled_query is not None
        else CompiledQuery(
            query_plan,
            dialect=effective_dialect,
            collation=effective_collation,
        ),
        operation_context=operation_context,
        _deadline=operation_deadline(max_time_ms),
    )


def compile_find_semantics_from_operation(
    operation: FindOperation,
    *,
    dialect: MongoDialect | None = None,
    compiled_query: CompiledQuery | None = None,
    variables: Mapping[str, object] | None = None,
) -> EngineFindSemantics:
    return compile_find_semantics(
        operation.filter_spec,
        selector_filter=operation.selector_filter,
        plan=operation.plan,
        text_query=operation.text_query,
        projection=operation.projection,
        collation=operation.collation,
        sort=operation.sort,
        skip=operation.skip,
        limit=operation.limit,
        hint=operation.hint,
        comment=operation.comment,
        max_time_ms=operation.max_time_ms,
        dialect=operation.dialect if dialect is None else dialect,
        compiled_query=compiled_query,
        variables=operation.let if variables is None else variables,
        operation_context=operation.context,
    )


def compile_update_semantics(
    operation: UpdateOperation,
    *,
    dialect: MongoDialect | None = None,
    selector_filter: Filter | None = None,
    variables: Mapping[str, object] | None = None,
) -> EngineUpdateSemantics:
    effective_dialect = (
        operation.context.dialect
        if operation.context is not None
        else (operation.dialect if dialect is None else dialect)
    )
    if operation.compiled_update_plan is None or operation.compiled_upsert_plan is None:
        raise ValueError("UpdateOperation must include compiled update plans")
    effective_selector_filter = (
        operation.filter_spec if selector_filter is None else selector_filter
    )
    return EngineUpdateSemantics(
        filter_spec=operation.filter_spec,
        query_plan=ensure_query_plan(
            operation.filter_spec, operation.plan, dialect=effective_dialect
        ),
        selector_plan=(
            ensure_query_plan(
                effective_selector_filter,
                None,
                dialect=effective_dialect,
                variables=operation.context.expressions
                if operation.context is not None
                else (operation.let if variables is None else variables),
            )
            if selector_filter is not None
            else None
        ),
        compiled_update_plan=operation.compiled_update_plan,
        compiled_upsert_plan=operation.compiled_upsert_plan,
        selector_filter=effective_selector_filter,
        collation=normalize_collation(
            operation.context.collation
            if operation.context is not None
            else operation.collation
        ),
        sort=operation.sort,
        hint=operation.hint,
        dialect=effective_dialect,
        variables=(
            operation.context.expressions
            if operation.context is not None
            else ensure_expression_context(
                operation.let if variables is None else variables
            )
        ),
        operation_context=operation.context,
    )


def filter_documents(
    documents: Iterable[Document],
    semantics: EngineFindSemantics,
) -> list[Document]:
    return list(iter_filtered_documents(documents, semantics))


def find_has_primary_key_order(semantics: EngineFindSemantics) -> bool:
    """The implicit primary index can provide this order before residuals."""
    return (
        semantics.sort in ([("_id", 1)], [("_id", -1)])
        and (semantics.collation is None or semantics.collation.locale == "simple")
        and semantics.text_query is None
        and semantics.hint in (None, "_id_", [("_id", 1)])
    )


def python_find_filter_sort_phases(semantics: EngineFindSemantics) -> tuple[str, ...]:
    if find_has_primary_key_order(semantics):
        return "sort", "filter"
    return ("filter", "sort") if semantics.sort else ("filter",)


def iter_find_documents(
    documents: Iterable[Document],
    semantics: EngineFindSemantics,
    *,
    emit_public_documents: bool = True,
) -> Iterable[Document]:
    """Compose candidate order, residuals and the final window in one owner.

    An implicit primary-index order precedes residual evaluation. Sorting all
    candidates here does not apply skip/top-N before the residual can accept
    them; only the final window may discard matching rows.
    """
    if semantics.limit == 0:
        return
    primary_order = find_has_primary_key_order(semantics)
    if primary_order:
        documents = sort_documents(
            documents, semantics.sort, dialect=semantics.dialect, collation=None
        )
        enforce_deadline(semantics.deadline)
    filtered = iter_filtered_documents(documents, semantics)
    if primary_order or not semantics.sort:
        yield from stream_finalize_documents(
            filtered, semantics, emit_public_documents=emit_public_documents
        )
    else:
        yield from _iter_finalize_documents(
            filtered, semantics, emit_public_documents=emit_public_documents
        )


def iter_filtered_documents(
    documents: Iterable[Document],
    semantics: EngineFindSemantics,
) -> Iterable[Document]:
    deadline = semantics.deadline
    if isinstance(semantics.query_plan, MatchAll):
        if deadline is None:
            for document in documents:
                yield document
            return
        for document in documents:
            enforce_deadline(deadline)
            yield document
        enforce_deadline(deadline)
        return

    compiled = semantics.compiled_query
    if compiled is not None:
        if deadline is None:
            for document in documents:
                if compiled.match(document, variables=semantics.variables):
                    yield document
            return
        for document in documents:
            enforce_deadline(deadline)
            if compiled.match(document, variables=semantics.variables):
                yield document
        enforce_deadline(deadline)
        return

    if deadline is None:
        for document in documents:
            if QueryEngine.match_plan(
                document,
                semantics.query_plan,
                dialect=semantics.dialect,
                collation=semantics.collation,
                variables=semantics.variables,
            ):
                yield document
        return

    for document in documents:
        enforce_deadline(deadline)
        if QueryEngine.match_plan(
            document,
            semantics.query_plan,
            dialect=semantics.dialect,
            collation=semantics.collation,
            variables=semantics.variables,
        ):
            yield document
    enforce_deadline(deadline)


class FiniteDocumentScan:
    """Stateful no-sort semantics with one source row examined per step."""

    def __init__(
        self,
        documents: Iterable[Document],
        semantics: EngineFindSemantics,
        *,
        emit_public_documents: bool = True,
    ) -> None:
        if semantics.sort is not None:
            message = "finite document scans do not accept blocking sort"
            raise ValueError(message)
        self._documents = iter(documents)
        self._semantics = semantics
        self._project = _ProjectionExecutor(
            semantics.projection,
            selector_filter=semantics.selector_filter,
            dialect=semantics.dialect,
            variables=semantics.variables,
            collation=semantics.collation,
        )
        self._remaining_skip = semantics.skip
        self._remaining_limit = semantics.limit
        self._emit_public_documents = emit_public_documents

    def __iter__(self) -> "FiniteDocumentScan":
        return self

    def __next__(self) -> Document:
        while True:
            matched, document = self.next_examined()
            if matched:
                if document is None:
                    message = "matched finite scan row has no document"
                    raise RuntimeError(message)
                return document

    def next_examined(self) -> tuple[bool, Document | None]:
        if self._remaining_limit == 0:
            raise StopIteration
        semantics = self._semantics
        enforce_deadline(semantics.deadline)
        document = next(self._documents)
        if not self._matches(document):
            return False, None
        if self._remaining_skip:
            self._remaining_skip -= 1
            return False, None
        projected = (
            document if semantics.projection is None else self._project(document)
        )
        if isinstance(document, RuntimeDocumentState) and not isinstance(
            projected, RuntimeDocumentState
        ):
            projected = document.with_document(projected)
        result = (
            DocumentCodec.to_public(_strip_result_metadata(projected))
            if self._emit_public_documents
            else runtime_read_document(projected)
        )
        if self._remaining_limit is not None:
            self._remaining_limit -= 1
        return True, result

    def _matches(self, document: Document) -> bool:
        semantics = self._semantics
        if isinstance(semantics.query_plan, MatchAll):
            return True
        if semantics.compiled_query is not None:
            return semantics.compiled_query.match(
                document,
                variables=semantics.variables,
            )
        return QueryEngine.match_plan(
            document,
            semantics.query_plan,
            dialect=semantics.dialect,
            collation=semantics.collation,
            variables=semantics.variables,
        )

    def close(self) -> None:
        close = getattr(self._documents, "close", None)
        if callable(close):
            close()


def finalize_documents(
    documents: Iterable[Document],
    semantics: EngineFindSemantics,
    *,
    apply_sort_phase: bool = True,
    apply_skip_limit_phase: bool = True,
    emit_public_documents: bool = True,
) -> list[Document]:
    return list(
        _iter_finalize_documents(
            documents,
            semantics,
            apply_sort_phase=apply_sort_phase,
            apply_skip_limit_phase=apply_skip_limit_phase,
            emit_public_documents=emit_public_documents,
        )
    )


def _iter_finalize_documents(
    documents: Iterable[Document],
    semantics: EngineFindSemantics,
    *,
    apply_sort_phase: bool = True,
    apply_skip_limit_phase: bool = True,
    emit_public_documents: bool = True,
) -> Iterable[Document]:
    """Prepare blocking order/selection, then project the selected rows on demand."""
    deadline = semantics.deadline
    if apply_sort_phase:
        if apply_skip_limit_phase and semantics.limit is not None:
            result = sort_documents_limited(
                documents,
                semantics.sort,
                skip=semantics.skip,
                limit=semantics.limit,
                dialect=semantics.dialect,
                collation=semantics.collation,
            )
            apply_skip_limit_phase = False
        else:
            result = list(documents)
            result = sort_documents(
                result,
                semantics.sort,
                dialect=semantics.dialect,
                collation=semantics.collation,
            )
        enforce_deadline(deadline)
    else:
        result = list(documents)
    if apply_skip_limit_phase:
        if semantics.skip:
            result = result[semantics.skip :]
        if semantics.limit is not None:
            result = result[: semantics.limit]
    yield from stream_finalize_documents(
        result,
        semantics,
        apply_skip_limit_phase=False,
        emit_public_documents=emit_public_documents,
    )


def stream_finalize_documents(
    documents: Iterable[Document],
    semantics: EngineFindSemantics,
    *,
    apply_skip_limit_phase: bool = True,
    emit_public_documents: bool = True,
) -> Iterable[Document]:
    deadline = semantics.deadline
    projection = semantics.projection
    dialect = semantics.dialect
    project = _ProjectionExecutor(
        projection,
        selector_filter=semantics.selector_filter,
        dialect=dialect,
        variables=semantics.variables,
        collation=semantics.collation,
    )
    remaining_skip = semantics.skip if apply_skip_limit_phase else 0
    remaining_limit = semantics.limit if apply_skip_limit_phase else None
    if deadline is None:
        for document in documents:
            if remaining_skip:
                remaining_skip -= 1
                continue
            projected = document if projection is None else project(document)
            if isinstance(document, RuntimeDocumentState) and not isinstance(
                projected, RuntimeDocumentState
            ):
                projected = document.with_document(projected)
            yield (
                DocumentCodec.to_public(_strip_result_metadata(projected))
                if emit_public_documents
                else runtime_read_document(projected)
            )
            if remaining_limit is not None:
                remaining_limit -= 1
                if remaining_limit == 0:
                    return
        return

    for document in documents:
        enforce_deadline(deadline)
        if remaining_skip:
            remaining_skip -= 1
            continue
        projected = document if projection is None else project(document)
        if isinstance(document, RuntimeDocumentState) and not isinstance(
            projected, RuntimeDocumentState
        ):
            projected = document.with_document(projected)
        yield (
            DocumentCodec.to_public(_strip_result_metadata(projected))
            if emit_public_documents
            else runtime_read_document(projected)
        )
        if remaining_limit is not None:
            remaining_limit -= 1
            if remaining_limit == 0:
                return


def build_query_plan_explanation(
    *,
    engine: str,
    strategy: str,
    semantics: EngineFindSemantics,
    hinted_index: str | None = None,
    details: object | None = None,
    indexes: list[object] | None = None,
    execution_lineage: tuple[ExecutionLineageStep, ...] = (),
    physical_plan: tuple[PhysicalPlanStep, ...] = (),
    fallback_reason: str | None = None,
    planning_issues: tuple[PlanningIssue, ...] = (),
) -> QueryPlanExplanation:
    return QueryPlanExplanation(
        engine=engine,
        strategy=strategy,
        plan=repr(semantics.query_plan),
        details=details,
        sort=semantics.sort,
        skip=semantics.skip,
        limit=semantics.limit,
        hint=semantics.hint,
        hinted_index=hinted_index,
        comment=semantics.comment,
        max_time_ms=semantics.max_time_ms,
        indexes=indexes,
        execution_lineage=execution_lineage,
        physical_plan=physical_plan,
        fallback_reason=fallback_reason,
        planning_issues=planning_issues,
    )


def _strip_result_metadata(document: Document) -> Document:
    return strip_search_result_metadata(document)
