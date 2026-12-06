"""Public insert batches retain per-document errors above the atomic batch SPI."""

from __future__ import annotations

import time

from copy import deepcopy
from typing import TYPE_CHECKING

from mongoeco.api._async._active_operations import track_active_operation
from mongoeco.api.bson_input import encode_bson_request
from mongoeco.core.bson_size import BSON_OBJECT_TOO_LARGE
from mongoeco.core.codec import DocumentCodec
from mongoeco.core.duplicate_keys import duplicate_key_error, write_error_message
from mongoeco.core.error_documents import error_message, write_error_details
from mongoeco.core.identity import (
    assert_valid_root_document_id,
    document_with_id_first,
    is_valid_root_document_id,
)
from mongoeco.core.operation_context import ChangePublicationPolicy
from mongoeco.engines.virtual_indexes import INDEX_DOCUMENT_ERROR_CODES
from mongoeco.errors import (
    BulkWriteError,
    ConfigurationError,
    DocumentValidationFailure,
    DuplicateKeyError,
    OperationFailure,
    WriteError,
)
from mongoeco.types import (
    BulkWriteErrorDetails,
    InsertManyResult,
    WriteCommandResult,
    WriteErrorEntry,
)


if TYPE_CHECKING:
    from collections.abc import Iterable

    from mongoeco.api._async.collection import AsyncCollection
    from mongoeco.session import ClientSession
    from mongoeco.types import Document, DocumentId


async def execute_insert_many(  # noqa: PLR0913 - collection options
    collection: AsyncCollection,
    documents: Iterable[Document],
    *,
    ordered: bool,
    bypass_document_validation: bool,
    session: ClientSession | None,
    comment: object | None,
) -> InsertManyResult[DocumentId]:
    collection._ensure_session_active(session)
    if not isinstance(ordered, bool):
        message = "ordered must be a bool"
        raise TypeError(message)
    originals = collection._prepare_insert_documents(documents)
    acknowledged = collection.write_concern.w != 0 or bool(
        session is not None and session.in_transaction
    )
    if not acknowledged:
        if session is not None:
            message = (
                "Explicit sessions are incompatible with unacknowledged "
                "write concern: WriteConcern(w=0)"
            )
            raise ConfigurationError(message)
        if bypass_document_validation:
            message = (
                "Cannot set bypass_document_validation with "
                "unacknowledged write concern"
            )
            raise OperationFailure(message)
    request = {}
    if comment is not None:
        request["comment"] = comment
    request["documents"] = originals
    encoded = encode_bson_request(request, codec_options=collection._codec_options)
    public_documents = deepcopy(originals)
    result = await execute_insert_batch(
        collection,
        encoded["documents"],
        ordered=ordered,
        bypass_document_validation=bypass_document_validation,
        session=session,
        comment=encoded.get("comment"),
        public_documents=public_documents,
    )
    if acknowledged and result.write_errors:
        message = "batch insert failed"
        raise BulkWriteError(
            message,
            details=BulkWriteErrorDetails(
                write_errors=result.write_errors,
                inserted_count=result.count,
            ).to_document(),
        )
    return InsertManyResult(
        inserted_ids=[DocumentCodec.to_pymongo(doc["_id"]) for doc in public_documents],
        acknowledged=acknowledged,
    )


async def execute_insert_batch(  # noqa: PLR0913, PLR0915 - one admitted command and its session
    collection: AsyncCollection,
    documents: list[Document],
    *,
    ordered: bool,
    bypass_document_validation: bool,
    session: ClientSession | None,
    comment: object | None,
    public_documents: list[Document] | None = None,
) -> WriteCommandResult:
    """Execute documents from one admitted request, retaining each item's outcome."""
    normalized = [
        document_with_id_first(
            DocumentCodec.to_internal(collection._prepare_insert_document(item))
        )
        for item in documents
    ]
    context = collection._new_operation_context(
        session=session,
        change_operation_type="insert",
        publication=(
            ChangePublicationPolicy.EMIT
            if collection._should_publish_change_events(session=session)
            else ChangePublicationPolicy.RECORD_GAP
        ),
    )
    errors = []
    inserted_count = 0

    def failed(index, error):
        if session is not None and isinstance(error, DuplicateKeyError):
            session._abort_on_duplicate()
        errors.append(
            WriteErrorEntry(
                index=index,
                code=error.code,
                errmsg=write_error_message(error),
                details=write_error_details(error),
                operation=public_documents[index]
                if public_documents is not None
                else None,
            )
        )

    pending = [(normalized, 0)]

    async def insert_singles(batch, offset):
        nonlocal inserted_count
        for index, document in enumerate(batch, offset):
            try:
                outcome = await collection._runtime.engine_insert_document(
                    document,
                    overwrite=False,
                    session=session,
                    bypass_document_validation=bypass_document_validation,
                    operation_context=context.derive(change_event_index=index),
                    on_commit=lambda value: collection._publish_insert_outcome(
                        value, session=session
                    ),
                )
            except WriteError as error:
                failed(index, error)
            else:
                if outcome:
                    inserted_count += 1
                    collection._notify_instrumented_insert_outcome(
                        outcome, session=session
                    )
                else:
                    failed(index, duplicate_key_error(outcome, "Duplicate key"))
            if errors and (ordered or (session and session._transaction_aborted)):
                break

    async def insert_batch(batch, offset):  # noqa: PLR0911, PLR0912 - batch and single writes share ordered outcomes
        nonlocal inserted_count
        for position, document in enumerate(batch):
            if is_valid_root_document_id(document["_id"]):
                continue
            if position:
                # Execute the valid prefix before accounting for this server
                # error. Do not require an engine to return partial ID failures.
                pending.append((batch[position:], offset + position))
                pending.append((batch[:position], offset))
                return
            try:
                assert_valid_root_document_id(document["_id"])
            except WriteError as error:
                failed(offset, error)
            if not ordered and batch[1:]:
                pending.append((batch[1:], offset + 1))
            return
        if not collection._runtime._engine_spi.capabilities.batch_inserts:
            await insert_singles(batch, offset)
            return
        try:
            outcomes = await collection._runtime.engine_insert_documents(
                batch,
                session=session,
                bypass_document_validation=bypass_document_validation,
                operation_context=context.derive(change_event_index=offset),
                on_commit=lambda outcome: collection._publish_insert_outcome(
                    outcome, session=session
                ),
            )
        except DuplicateKeyError as error:
            # A singleton secondary-index collision raises; larger batches return
            # the committed prefix followed by a failed outcome.
            if len(batch) != 1:
                raise
            failed(offset, error)
            return
        except WriteError as error:
            if (
                not isinstance(error, DocumentValidationFailure)
                and error.code != BSON_OBJECT_TOO_LARGE
                and error.code not in INDEX_DOCUMENT_ERROR_CODES
            ):
                raise
            # The batch SPI validates before publishing anything. Divide only a
            # rejected batch, retaining block preparation for the successful path.
            # Each sub-batch still validates under the engine's write authority.
            if len(batch) == 1:
                failed(offset, error)
                return
            if error._unwritten_insert_batch is not batch:
                # A third-party engine can report an error after a committed prefix.
                raise
            middle = len(batch) // 2
            pending.append((batch[middle:], offset + middle))
            pending.append((batch[:middle], offset))
            return
        if len(outcomes) > len(batch) or (
            len(outcomes) != len(batch) and (not outcomes or outcomes[-1])
        ):
            message = (
                "bulk insert engine returned a result count "
                "different from the number of documents"
            )
            raise RuntimeError(message)
        for position, outcome in enumerate(outcomes):
            if not outcome:
                failed(offset + position, duplicate_key_error(outcome, "Duplicate key"))
                if not ordered and batch[position + 1 :]:
                    pending.append((batch[position + 1 :], offset + position + 1))
                return
            inserted_count += 1
            collection._notify_instrumented_insert_outcome(outcome, session=session)

    started = time.perf_counter_ns()

    def command():
        document = {
            "insert": collection._collection_name,
            "documents": deepcopy(normalized),
            "ordered": ordered,
            "bypassDocumentValidation": bypass_document_validation,
        }
        if comment is not None:
            document["comment"] = deepcopy(comment)
        return document

    try:
        with track_active_operation(
            collection._engine,
            command_name="insert",
            operation_type="write",
            namespace=f"{collection._db_name}.{collection._collection_name}",
            session=session,
            comment=comment,
            metadata={"kind": "insert_many", "documents": len(normalized)},
            killable=False,
        ):
            while pending and (not ordered or not errors):
                batch, offset = pending.pop()
                await insert_batch(batch, offset)
                if session is not None and session._transaction_aborted:
                    break
        collection._record_operation_metadata(
            operation="insert_many", comment=comment, session=session
        )
    except Exception as error:
        await collection._profile_operation(
            op="insert",
            command_factory=command,
            duration_ns=time.perf_counter_ns() - started,
            errmsg=error_message(error),
        )
        raise
    await collection._profile_operation(
        op="insert",
        command_factory=command,
        duration_ns=time.perf_counter_ns() - started,
        errmsg="batch insert failed" if errors else None,
    )
    return WriteCommandResult(count=inserted_count, write_errors=errors or None)
