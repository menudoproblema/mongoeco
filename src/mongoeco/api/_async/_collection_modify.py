from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING

from mongoeco.api._async._write_concern import (
    validate_unacknowledged_options,
    write_acknowledged,
)
from mongoeco.api._async._write_errors import (
    find_modify_errors,
    validate_classic_update_sort,
    write_command_errors,
)
from mongoeco.api._command_bson import command_boolean
from mongoeco.api.argument_validation import (
    filter_document,
    normalize_sort_spec,
    projection_document,
    replacement_document,
    update_document,
)
from mongoeco.api.bson_input import encode_write_operation_bson
from mongoeco.api.operations import (
    UpdateOperation,
    compile_find_selection_from_update_operation,
    compile_update_operation,
)
from mongoeco.api.public_api import (
    ARG_UNSET,
    COLLECTION_DELETE_MANY_SPEC,
    COLLECTION_DELETE_ONE_SPEC,
    COLLECTION_FIND_ONE_AND_DELETE_SPEC,
    COLLECTION_FIND_ONE_AND_REPLACE_SPEC,
    COLLECTION_FIND_ONE_AND_UPDATE_SPEC,
    COLLECTION_REPLACE_ONE_SPEC,
    COLLECTION_UPDATE_MANY_SPEC,
    COLLECTION_UPDATE_ONE_SPEC,
    normalize_public_operation_arguments,
)
from mongoeco.core._public_materialization import materialize_public_value
from mongoeco.core.codec import DocumentCodec
from mongoeco.core.expression_context import ExpressionExecutionContext
from mongoeco.core.operation_context import (
    ChangeOperationType,
    ChangePublicationPolicy,
)
from mongoeco.core.projections import _ProjectionExecutor
from mongoeco.core.query_plan import SelectedDocumentId
from mongoeco.core.server_errors import server_error
from mongoeco.core.upserts import seed_upsert_document
from mongoeco.engines.results import (
    DeleteOutcome,
    FindAndModifyOutcome,
    MutationOutcome,
)
from mongoeco.session_guards import transaction_statement
from mongoeco.types import (
    ArrayFilters,
    CollationDocument,
    DeleteResult,
    Document,
    DocumentId,
    Filter,
    FindAndModifyCommandResult,
    FindAndModifyLastErrorObject,
    ReturnDocument,
    SortSpec,
    Update,
    UpdateResult,
)


if TYPE_CHECKING:
    from mongoeco.api._async.collection import AsyncCollection
    from mongoeco.api.argument_validation import HintSpec, ProjectionInput
    from mongoeco.session import ClientSession


def find_and_modify_response(
    outcome: FindAndModifyOutcome,
) -> FindAndModifyCommandResult:
    """Project the captured mutation into the shared server reply DTO."""
    result = outcome.captured.result
    applied = result.matched_count > 0 or result.did_upsert
    return FindAndModifyCommandResult(
        last_error_object=FindAndModifyLastErrorObject(
            count=1 if applied else 0,
            updated_existing=result.matched_count > 0,
            upserted_id=materialize_public_value(result.upserted_id),
        ),
        value=outcome.value,
    )


def _index_document(value, *, hint=False):
    if value is None or (hint and isinstance(value, str)):
        return value
    if isinstance(value, Mapping):
        return dict(value)
    return dict(normalize_sort_spec(value))


def _operation_write_concern(collection, options, *, find_modify):
    acknowledged = write_acknowledged(collection, options.get("session"))
    if not acknowledged:
        validate_unacknowledged_options(
            collection._mongodb_dialect,
            collation=options.get("collation"),
            array_filters=options.get("array_filters"),
            sort=None if find_modify else options.get("sort"),
        )
    return None if acknowledged else collection.write_concern.document


def _admit_write_options(  # noqa: PLR0912 - native validation/session phases
    collection,
    options,
    *,
    change=None,
    find_modify=False,
):
    def validate_change():
        if change in {"update", "update_many"}:
            update_document(options["update_spec"])
            if options.get("array_filters") is not None and not isinstance(
                options["array_filters"], list
            ):
                message = "array_filters must be a list"
                raise TypeError(message)
        elif change == "replacement":
            replacement_document(options["replacement"])
            if (
                not find_modify
                and options.get("let") is not None
                and not isinstance(options["let"], Mapping)
            ):
                message = "let must be a document"
                raise TypeError(message)

    if change == "delete_one":
        collection._ensure_session_active(options.get("session"))
    if find_modify:
        validate_change()
    filter_document(options["filter_spec"])
    if not find_modify and change != "delete_one":
        validate_change()
        if change != "update_many" and change is not None:
            collection._ensure_session_active(options.get("session"))
    if find_modify and "return_document" in options:
        returned = collection._normalize_return_document(
            options["return_document"],
            type_error=bool(collection._pymongo_profile.behavior_flag(
                "invalid_return_document_type_error"
            )),
        )
        options["return_document"] = returned is ReturnDocument.AFTER
    if (
        not find_modify
        and "upsert" in options
        and not isinstance(options["upsert"], bool)
    ):
        message = "upsert must be a bool"
        raise TypeError(message)
    collation = options.get("collation")
    if collation is not None and not isinstance(collation, Mapping):
        # Retain the already supported local CollationSpec convenience.
        collation = collection._normalize_collation(collation)
        options["collation"] = collation
    options["hint"] = _index_document(options.get("hint"), hint=True)
    if not find_modify:
        options["sort"] = _index_document(options.get("sort"))
    else:
        collection._ensure_session_active(options.get("session"))
    if options.get("let") is not None and not isinstance(options["let"], Mapping):
        message = "let must be a document"
        raise TypeError(message)
    if find_modify:
        options["projection"] = projection_document(options.get("projection"))
        options["sort"] = _index_document(options.get("sort"))
        if options.get("upsert") is not None and not isinstance(
            options["upsert"], bool
        ):
            message = "upsert must be a bool"
            raise TypeError(message)
    if not find_modify and change in {"update_many", None}:
        collection._ensure_session_active(options.get("session"))
    encoded = encode_write_operation_bson(
        options,
        codec_options=collection._codec_options,
        database=collection._db_name,
        collection=collection.name,
        change=change,
        find_modify=find_modify,
        write_concern=_operation_write_concern(
            collection, options, find_modify=find_modify
        ),
    )
    if "bypass_document_validation" in encoded:
        value = encoded["bypass_document_validation"]
        encoded["bypass_document_validation"] = command_boolean(
            value, "bypassDocumentValidation", numeric=True
        )
    return encoded


def _compile_write_statement(collection, session, *args, **kwargs):
    with transaction_statement(collection._engine, session):
        return compile_update_operation(*args, **kwargs)


async def _bind_execution_context(
    operation,
    collection: AsyncCollection,
    *,
    session: ClientSession | None = None,
    change_operation_type: ChangeOperationType,
):
    """Bind one immutable context to the operation at the public boundary."""
    if operation.context is not None:
        return operation
    context = collection._new_operation_context(
        session=session,
        collation=operation.collation,
        bindings=(
            None
            if isinstance(operation.let, ExpressionExecutionContext)
            else operation.let
        ),
        expressions=(
            operation.let
            if isinstance(operation.let, ExpressionExecutionContext)
            else None
        ),
        publication=(
            ChangePublicationPolicy.EMIT
            if collection._should_publish_change_events(session=session)
            else ChangePublicationPolicy.RECORD_GAP
        ),
        change_operation_type=change_operation_type,
    )
    return operation.bind(await collection._resolve_operation_context(context))


def _selected_write_operation(
    operation: UpdateOperation, document: Document, event_index: int
) -> UpdateOperation:
    context = operation.context
    if context is None:
        message = "selected write operation is missing OperationContext"
        raise TypeError(message)
    item_context = context.derive(change_event_index=event_index)
    # Legacy documents without an identifier occupy the null identity.
    identifier = document.get("_id")
    return operation.with_overrides(
        filter_spec={"_id": identifier},
        plan=SelectedDocumentId("_id", identifier),
        hint=None,
        context=item_context,
        let=item_context.expressions,
    )


async def _delete_selected_document(
    collection: AsyncCollection,
    document: Document,
    *,
    selector_operation: UpdateOperation,
    change_event_index: int,
    session: ClientSession | None,
) -> bool:
    identity_operation = _selected_write_operation(
        selector_operation, document, change_event_index
    )
    result = await collection._engine_delete_with_operation(
        identity_operation,
        selector_filter=selector_operation.filter_spec,
        session=session,
        publish_change_event=True,
    )
    if not isinstance(result, DeleteOutcome):
        raise TypeError("engine did not return the deleted document")
    return result.result.deleted_count == 1


@write_command_errors
async def update_one(
    collection: AsyncCollection,
    filter_spec: Filter | object,
    update_spec: Update | object,
    upsert: bool,
    *,
    filter: Filter | object,
    update: Update | object,
    collation: CollationDocument | None,
    sort: SortSpec | None,
    array_filters: ArrayFilters | None,
    hint: object | None,
    comment: object | None,
    let: dict[str, object] | None,
    bypass_document_validation: bool,
    session: ClientSession | None,
    extra_kwargs: dict[str, object],
    server_command: bool = False,
) -> UpdateResult[DocumentId]:
    options = normalize_public_operation_arguments(
        COLLECTION_UPDATE_ONE_SPEC,
        explicit={
            "filter_spec": filter_spec,
            "update_spec": update_spec,
            "upsert": upsert,
            "collation": collation,
            "sort": sort,
            "array_filters": array_filters,
            "hint": hint,
            "comment": comment,
            "let": let,
            "bypass_document_validation": bypass_document_validation,
            "session": session,
        },
        extra_kwargs={"filter": filter, "update": update, **extra_kwargs},
        profile=None if server_command else collection._pymongo_profile,
    )
    if not server_command:
        options = _admit_write_options(
            collection,
            options,
            change="update",
            find_modify=False,
        )
    filter_spec = collection._normalize_filter(options["filter_spec"])
    update_spec = (
        DocumentCodec.to_internal(options["update_spec"])
        if server_command
        else collection._require_update(options["update_spec"])
    )
    upsert = bool(options.get("upsert", False))
    bypass_document_validation = bool(options.get("bypass_document_validation", False))
    validate_classic_update_sort(
        collection._mongodb_dialect.key, has_sort=options.get("sort") is not None
    )
    session = options.get("session")
    if server_command:
        collection._ensure_session_active(session)
    operation = _compile_write_statement(
        collection,
        session,
        filter_spec,
        collation=options.get("collation"),
        sort=options.get("sort"),
        array_filters=options.get("array_filters"),
        hint=options.get("hint"),
        comment=options.get("comment"),
        let=collection._normalize_let(options.get("let")),
        dialect=collection._mongodb_dialect,
        update_spec=update_spec,
        planning_mode=collection._planning_mode,
    )
    operation = await _bind_execution_context(
        operation, collection, session=session, change_operation_type="update"
    )
    upsert_seed = None
    if upsert:
        upsert_seed = {}
        seed_upsert_document(upsert_seed, operation.filter_spec)

    captured = await collection._engine_update_with_operation(
        operation,
        upsert=upsert,
        upsert_seed=upsert_seed,
        session=session,
        bypass_document_validation=bypass_document_validation,
        publish_operation_type="update",
    )
    if not isinstance(captured, MutationOutcome):
        raise TypeError("engine did not return captured update documents")
    result = captured.result
    collection._record_operation_metadata(
        operation="update_one",
        comment=operation.comment,
        hint=operation.hint,
        session=session,
    )
    return result


@write_command_errors
async def update_many(
    collection: AsyncCollection,
    filter_spec: Filter | object,
    update_spec: Update | object,
    upsert: bool,
    *,
    filter: Filter | object,
    update: Update | object,
    collation: CollationDocument | None,
    array_filters: ArrayFilters | None,
    hint: object | None,
    comment: object | None,
    let: dict[str, object] | None,
    bypass_document_validation: bool,
    session: ClientSession | None,
    extra_kwargs: dict[str, object],
    server_command: bool = False,
) -> UpdateResult[DocumentId]:
    options = normalize_public_operation_arguments(
        COLLECTION_UPDATE_MANY_SPEC,
        explicit={
            "filter_spec": filter_spec,
            "update_spec": update_spec,
            "upsert": upsert,
            "collation": collation,
            "array_filters": array_filters,
            "hint": hint,
            "comment": comment,
            "let": let,
            "bypass_document_validation": bypass_document_validation,
            "session": session,
        },
        extra_kwargs={"filter": filter, "update": update, **extra_kwargs},
        profile=None if server_command else collection._pymongo_profile,
    )
    if not server_command:
        options = _admit_write_options(
            collection,
            options,
            change="update_many",
            find_modify=False,
        )
    filter_spec = collection._normalize_filter(options["filter_spec"])
    update_spec = (
        DocumentCodec.to_internal(options["update_spec"])
        if server_command
        else collection._require_update(options["update_spec"])
    )
    upsert = bool(options.get("upsert", False))
    bypass_document_validation = bool(options.get("bypass_document_validation", False))
    session = options.get("session")
    if server_command:
        collection._ensure_session_active(session)
    operation = _compile_write_statement(
        collection,
        session,
        filter_spec,
        collation=options.get("collation"),
        array_filters=options.get("array_filters"),
        hint=options.get("hint"),
        comment=options.get("comment"),
        let=collection._normalize_let(options.get("let")),
        dialect=collection._mongodb_dialect,
        update_spec=update_spec,
        planning_mode=collection._planning_mode,
    )
    operation = await _bind_execution_context(
        operation, collection, session=session, change_operation_type="update"
    )
    matched_documents = await collection._build_cursor(
        compile_find_selection_from_update_operation(
            operation,
        ),
        session=session,
        apply_codec_options=False,
    ).to_list()
    if not matched_documents:
        if upsert:
            upsert_seed: Document = {}
            seed_upsert_document(upsert_seed, operation.filter_spec)
            captured = await collection._engine_update_with_operation(
                operation,
                upsert=True,
                upsert_seed=upsert_seed,
                session=session,
                bypass_document_validation=bypass_document_validation,
                publish_operation_type="update",
            )
            if not isinstance(captured, MutationOutcome):
                raise TypeError("engine did not return captured update documents")
            collection._record_operation_metadata(
                operation="update_many",
                comment=operation.comment,
                hint=operation.hint,
                session=session,
            )
            return captured.result
        return UpdateResult(matched_count=0, modified_count=0)

    matched_count = 0
    modified_count = 0
    for event_index, matched in enumerate(matched_documents):
        captured = await collection._engine_update_with_operation(
            _selected_write_operation(operation, matched, event_index),
            upsert=False,
            selector_filter=operation.filter_spec,
            session=session,
            bypass_document_validation=bypass_document_validation,
            publish_operation_type="update",
        )
        if not isinstance(captured, MutationOutcome):
            raise TypeError("engine did not return captured update documents")
        result = captured.result
        matched_count += result.matched_count
        modified_count += result.modified_count

    collection._record_operation_metadata(
        operation="update_many",
        comment=operation.comment,
        hint=operation.hint,
        session=session,
    )
    return UpdateResult(
        matched_count=matched_count,
        modified_count=modified_count,
    )


@write_command_errors
async def replace_one(
    collection: AsyncCollection,
    filter_spec: Filter | object,
    replacement: Document | object,
    upsert: bool,
    *,
    filter: Filter | object,
    collation: CollationDocument | None,
    sort: SortSpec | None,
    hint: object | None,
    comment: object | None,
    let: dict[str, object] | None,
    bypass_document_validation: bool,
    session: ClientSession | None,
    extra_kwargs: dict[str, object],
    server_command: bool = False,
) -> UpdateResult[DocumentId]:
    options = normalize_public_operation_arguments(
        COLLECTION_REPLACE_ONE_SPEC,
        explicit={
            "filter_spec": filter_spec,
            "replacement": replacement,
            "upsert": upsert,
            "collation": collation,
            "sort": sort,
            "hint": hint,
            "comment": comment,
            "let": let,
            "bypass_document_validation": bypass_document_validation,
            "session": session,
        },
        extra_kwargs={"filter": filter, **extra_kwargs},
        profile=None if server_command else collection._pymongo_profile,
    )
    if not server_command:
        options = _admit_write_options(
            collection,
            options,
            change="replacement",
            find_modify=False,
        )
    filter_spec = collection._normalize_filter(options["filter_spec"])
    replacement = collection._require_replacement(options["replacement"])
    upsert = bool(options.get("upsert", False))
    bypass_document_validation = bool(options.get("bypass_document_validation", False))
    validate_classic_update_sort(
        collection._mongodb_dialect.key, has_sort=options.get("sort") is not None
    )
    session = options.get("session")
    if server_command:
        collection._ensure_session_active(session)
    operation = _compile_write_statement(
        collection,
        session,
        filter_spec,
        collation=options.get("collation"),
        sort=options.get("sort"),
        hint=options.get("hint"),
        comment=options.get("comment"),
        let=collection._normalize_let(options.get("let")),
        dialect=collection._mongodb_dialect,
        update_spec={"$set": {}},
        planning_mode=collection._planning_mode,
    )
    operation = await _bind_execution_context(
        operation, collection, session=session, change_operation_type="replace"
    )
    with transaction_statement(collection._engine, session):
        upsert_seed = (
            collection._build_upsert_replacement_document(
                operation.filter_spec, replacement
            )
            if upsert
            else None
        )
    captured = await collection._engine_update_with_operation(
        operation,
        upsert=upsert,
        upsert_seed=upsert_seed,
        session=session,
        bypass_document_validation=bypass_document_validation,
        replacement_document=replacement,
        publish_operation_type="replace",
    )
    if not isinstance(captured, MutationOutcome):
        raise TypeError("engine did not return captured replacement documents")
    result = captured.result
    collection._record_operation_metadata(
        operation="replace_one",
        comment=operation.comment,
        hint=operation.hint,
        session=session,
    )
    return result


@find_modify_errors
async def find_one_and_update_outcome(
    collection: AsyncCollection,
    filter_spec: Filter | object,
    update_spec: Update | object,
    *,
    filter: Filter | object,
    update: Update | object,
    projection: ProjectionInput | None,
    collation: CollationDocument | None,
    sort: SortSpec | None,
    upsert: bool,
    return_document: ReturnDocument | None,
    array_filters: ArrayFilters | None,
    hint: object | None,
    comment: object | None,
    max_time_ms: int | None,
    let: dict[str, object] | None,
    bypass_document_validation: bool,
    session: ClientSession | None,
    extra_kwargs: dict[str, object],
    server_command: bool = False,
) -> FindAndModifyOutcome:
    options = normalize_public_operation_arguments(
        COLLECTION_FIND_ONE_AND_UPDATE_SPEC,
        explicit={
            "filter_spec": filter_spec,
            "update_spec": update_spec,
            "projection": projection,
            "collation": collation,
            "sort": sort,
            "upsert": upsert,
            "return_document": return_document,
            "array_filters": array_filters,
            "hint": hint,
            "comment": comment,
            "max_time_ms": max_time_ms,
            "let": let,
            "bypass_document_validation": bypass_document_validation,
            "session": session,
        },
        extra_kwargs={"filter": filter, "update": update, **extra_kwargs},
        profile=None if server_command else collection._pymongo_profile,
    )
    if not server_command:
        options = _admit_write_options(
            collection,
            options,
            change="update",
            find_modify=True,
        )
    filter_spec = collection._normalize_filter(options["filter_spec"])
    update_spec = (
        DocumentCodec.to_internal(options["update_spec"])
        if server_command
        else collection._require_update(options["update_spec"])
    )
    if isinstance(update_spec, list) and options.get("array_filters") is not None:
        message = "Cannot specify arrayFilters and a pipeline update"
        raise server_error(message, code=9)
    projection = collection._normalize_projection(options.get("projection"))
    project = _ProjectionExecutor(
        projection,
        selector_filter=filter_spec,
        dialect=collection._mongodb_dialect,
        variables=options.get("let"),
    )
    return_document = collection._normalize_return_document(
        options.get("return_document")
    )
    upsert = bool(options.get("upsert", False))
    bypass_document_validation = bool(options.get("bypass_document_validation", False))
    session = options.get("session")
    if server_command:
        collection._ensure_session_active(session)
    operation = _compile_write_statement(
        collection,
        session,
        filter_spec,
        collation=options.get("collation"),
        sort=options.get("sort"),
        array_filters=options.get("array_filters"),
        hint=options.get("hint"),
        comment=options.get("comment"),
        max_time_ms=options.get("max_time_ms"),
        let=collection._normalize_let(options.get("let")),
        dialect=collection._mongodb_dialect,
        update_spec=update_spec,
        planning_mode=collection._planning_mode,
    )
    operation = await _bind_execution_context(
        operation, collection, session=session, change_operation_type="update"
    )
    upsert_seed = None
    if upsert:
        upsert_seed = {}
        seed_upsert_document(upsert_seed, operation.filter_spec)
    captured = await collection._engine_update_with_operation(
        operation,
        upsert=upsert,
        upsert_seed=upsert_seed,
        session=session,
        bypass_document_validation=bypass_document_validation,
        publish_operation_type="update",
    )
    if not isinstance(captured, MutationOutcome):
        raise TypeError("engine did not return captured update documents")
    selected = (
        captured.before_document
        if return_document is ReturnDocument.BEFORE
        else captured.after_document
    )
    value = (
        None
        if selected is None
        else project(
            selected, variables=operation.let, collation=operation.context.collation
        )
    )
    outcome = FindAndModifyOutcome(captured=captured, value=value)
    return outcome


@find_modify_errors
async def find_one_and_replace_outcome(
    collection: AsyncCollection,
    filter_spec: Filter | object,
    replacement: Document | object,
    *,
    filter: Filter | object,
    projection: ProjectionInput | None,
    collation: CollationDocument | None,
    sort: SortSpec | None,
    upsert: bool,
    return_document: ReturnDocument | None,
    hint: object | None,
    comment: object | None,
    max_time_ms: int | None,
    let: dict[str, object] | None,
    bypass_document_validation: bool,
    session: ClientSession | None,
    extra_kwargs: dict[str, object],
    server_command: bool = False,
) -> FindAndModifyOutcome:
    options = normalize_public_operation_arguments(
        COLLECTION_FIND_ONE_AND_REPLACE_SPEC,
        explicit={
            "filter_spec": filter_spec,
            "replacement": replacement,
            "projection": projection,
            "collation": collation,
            "sort": sort,
            "upsert": upsert,
            "return_document": return_document,
            "hint": hint,
            "comment": comment,
            "max_time_ms": max_time_ms,
            "let": let,
            "bypass_document_validation": bypass_document_validation,
            "session": session,
        },
        extra_kwargs={"filter": filter, **extra_kwargs},
        profile=None if server_command else collection._pymongo_profile,
    )
    if not server_command:
        options = _admit_write_options(
            collection,
            options,
            change="replacement",
            find_modify=True,
        )
    filter_spec = collection._normalize_filter(options["filter_spec"])
    replacement = collection._require_replacement(options["replacement"])
    projection = collection._normalize_projection(options.get("projection"))
    project = _ProjectionExecutor(
        projection,
        selector_filter=filter_spec,
        dialect=collection._mongodb_dialect,
        variables=options.get("let"),
    )
    return_document = collection._normalize_return_document(
        options.get("return_document")
    )
    upsert = bool(options.get("upsert", False))
    bypass_document_validation = bool(options.get("bypass_document_validation", False))
    session = options.get("session")
    if server_command:
        collection._ensure_session_active(session)
    operation = _compile_write_statement(
        collection,
        session,
        filter_spec,
        collation=options.get("collation"),
        sort=options.get("sort"),
        hint=options.get("hint"),
        comment=options.get("comment"),
        max_time_ms=options.get("max_time_ms"),
        let=collection._normalize_let(options.get("let")),
        dialect=collection._mongodb_dialect,
        update_spec={"$set": {}},
        planning_mode=collection._planning_mode,
    )
    operation = await _bind_execution_context(
        operation, collection, session=session, change_operation_type="replace"
    )

    with transaction_statement(collection._engine, session):
        upsert_seed = (
            collection._build_upsert_replacement_document(
                operation.filter_spec, replacement
            )
            if upsert
            else None
        )
    captured = await collection._engine_update_with_operation(
        operation,
        upsert=upsert,
        upsert_seed=upsert_seed,
        session=session,
        bypass_document_validation=bypass_document_validation,
        replacement_document=replacement,
        publish_operation_type="replace",
    )
    if not isinstance(captured, MutationOutcome):
        raise TypeError("engine did not return captured replacement documents")
    selected = (
        captured.before_document
        if return_document is ReturnDocument.BEFORE
        else captured.after_document
    )
    value = (
        None
        if selected is None
        else project(
            selected, variables=operation.let, collation=operation.context.collation
        )
    )
    outcome = FindAndModifyOutcome(captured=captured, value=value)
    return outcome


@find_modify_errors
async def find_one_and_delete(
    collection: AsyncCollection,
    filter_spec: Filter | object,
    *,
    filter: Filter | object,
    projection: ProjectionInput | None,
    collation: CollationDocument | None,
    sort: SortSpec | None,
    hint: object | None,
    comment: object | None,
    max_time_ms: int | None,
    let: dict[str, object] | None,
    session: ClientSession | None,
    extra_kwargs: dict[str, object],
    server_command: bool = False,
) -> Document | None:
    options = normalize_public_operation_arguments(
        COLLECTION_FIND_ONE_AND_DELETE_SPEC,
        explicit={
            "filter_spec": filter_spec,
            "projection": projection,
            "collation": collation,
            "sort": sort,
            "hint": hint,
            "comment": comment,
            "max_time_ms": max_time_ms,
            "let": let,
            "session": session,
        },
        extra_kwargs={"filter": filter, **extra_kwargs},
        profile=None if server_command else collection._pymongo_profile,
    )
    if not server_command:
        options = _admit_write_options(
            collection,
            options,
            change=None,
            find_modify=True,
        )
    filter_spec = collection._normalize_filter(options["filter_spec"])
    projection = collection._normalize_projection(options.get("projection"))
    project = _ProjectionExecutor(
        projection,
        selector_filter=filter_spec,
        dialect=collection._mongodb_dialect,
        variables=options.get("let"),
    )
    session = options.get("session")
    if server_command:
        collection._ensure_session_active(session)
    operation = _compile_write_statement(
        collection,
        session,
        filter_spec,
        collation=options.get("collation"),
        sort=options.get("sort"),
        hint=options.get("hint"),
        comment=options.get("comment"),
        max_time_ms=options.get("max_time_ms"),
        let=collection._normalize_let(options.get("let")),
        dialect=collection._mongodb_dialect,
        planning_mode=collection._planning_mode,
    )
    operation = await _bind_execution_context(
        operation, collection, session=session, change_operation_type="delete"
    )

    captured = await collection._engine_delete_with_operation(
        operation,
        session=session,
        publish_change_event=True,
    )
    if not isinstance(captured, DeleteOutcome):
        raise TypeError("engine did not return the deleted document")
    if captured.result.deleted_count == 0 or captured.deleted_document is None:
        return None
    before = captured.deleted_document
    return project(
        before, variables=operation.let, collation=operation.context.collation
    )


@write_command_errors
async def delete_one(
    collection: AsyncCollection,
    filter_spec: Filter | object,
    *,
    filter: Filter | object,
    collation: CollationDocument | None,
    hint: object | None,
    comment: object | None,
    let: dict[str, object] | None,
    session: ClientSession | None,
    extra_kwargs: dict[str, object],
    server_command: bool = False,
) -> DeleteResult:
    options = normalize_public_operation_arguments(
        COLLECTION_DELETE_ONE_SPEC,
        explicit={
            "filter_spec": filter_spec,
            "collation": collation,
            "hint": hint,
            "comment": comment,
            "let": let,
            "session": session,
        },
        extra_kwargs={"filter": filter, **extra_kwargs},
        profile=None if server_command else collection._pymongo_profile,
    )
    if not server_command:
        options = _admit_write_options(
            collection,
            options,
            change="delete_one",
            find_modify=False,
        )
    filter_spec = collection._normalize_filter(options["filter_spec"])
    session = options.get("session")
    if server_command:
        collection._ensure_session_active(session)
    operation = _compile_write_statement(
        collection,
        session,
        filter_spec,
        collation=options.get("collation"),
        hint=options.get("hint"),
        comment=options.get("comment"),
        let=collection._normalize_let(options.get("let")),
        dialect=collection._mongodb_dialect,
        planning_mode=collection._planning_mode,
    )
    operation = await _bind_execution_context(
        operation, collection, session=session, change_operation_type="delete"
    )
    captured = await collection._engine_delete_with_operation(
        operation,
        session=session,
        publish_change_event=True,
    )
    if not isinstance(captured, DeleteOutcome):
        raise TypeError("engine did not return the deleted document")
    result = captured.result
    collection._record_operation_metadata(
        operation="delete_one",
        comment=operation.comment,
        hint=operation.hint,
        session=session,
    )
    return result


@write_command_errors
async def delete_many(
    collection: AsyncCollection,
    filter_spec: Filter | object,
    *,
    filter: Filter | object,
    collation: CollationDocument | None,
    hint: HintSpec | None,
    comment: object | None,
    let: dict[str, object] | None,
    session: ClientSession | None,
    extra_kwargs: dict[str, object],
    server_command: bool = False,
) -> DeleteResult:
    options = normalize_public_operation_arguments(
        COLLECTION_DELETE_MANY_SPEC,
        explicit={
            "filter_spec": filter_spec,
            "collation": collation,
            "hint": hint,
            "comment": comment,
            "let": let,
            "session": session,
        },
        extra_kwargs={"filter": filter, **extra_kwargs},
        profile=None if server_command else collection._pymongo_profile,
    )
    if not server_command:
        options = _admit_write_options(
            collection,
            options,
            change=None,
            find_modify=False,
        )
    filter_spec = collection._normalize_filter(options["filter_spec"])
    session = options.get("session")
    if server_command:
        collection._ensure_session_active(session)
    operation = _compile_write_statement(
        collection,
        session,
        filter_spec,
        collation=options.get("collation"),
        hint=options.get("hint"),
        comment=options.get("comment"),
        let=collection._normalize_let(options.get("let")),
        dialect=collection._mongodb_dialect,
        planning_mode=collection._planning_mode,
    )
    operation = await _bind_execution_context(
        operation, collection, session=session, change_operation_type="delete"
    )
    matched_documents = await collection._build_cursor(
        compile_find_selection_from_update_operation(
            operation,
        ),
        session=session,
        apply_codec_options=False,
    ).to_list()
    deleted_count = 0
    for event_index, matched in enumerate(matched_documents):
        deleted = await _delete_selected_document(
            collection,
            matched,
            selector_operation=operation,
            change_event_index=event_index,
            session=session,
        )
        if deleted:
            deleted_count += 1
    collection._record_operation_metadata(
        operation="delete_many",
        comment=operation.comment,
        hint=operation.hint,
        session=session,
    )
    return DeleteResult(deleted_count=deleted_count)


async def execute_server_update(
    collection, query, change, *, multi=False, replacement=False, **options
):
    """Run an already parsed server request through the same mutation primitive."""
    common = {
        "filter": ARG_UNSET,
        "extra_kwargs": {},
        "server_command": True,
        "collation": None,
        "hint": None,
        "comment": None,
        "let": None,
        "session": None,
        "bypass_document_validation": False,
    }
    upsert = options.pop("upsert", False)
    common.update(options)
    if replacement:
        common.setdefault("sort", None)
        return await replace_one(collection, query, change, upsert, **common)
    common["update"] = ARG_UNSET
    common.setdefault("array_filters", None)
    if multi:
        common.pop("sort", None)
        return await update_many(collection, query, change, upsert, **common)
    common.setdefault("sort", None)
    return await update_one(collection, query, change, upsert, **common)


async def execute_server_delete(collection, query, *, multi=False, **options):
    common = {
        "filter": ARG_UNSET,
        "extra_kwargs": {},
        "server_command": True,
        "collation": None,
        "hint": None,
        "comment": None,
        "let": None,
        "session": None,
    }
    common.update(options)
    method = delete_many if multi else delete_one
    return await method(collection, query, **common)
