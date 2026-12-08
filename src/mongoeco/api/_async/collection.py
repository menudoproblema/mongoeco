from __future__ import annotations

import time

from collections.abc import (
    AsyncIterable,
    Callable,
    Iterable,
    Mapping,
)
from copy import deepcopy
from datetime import datetime

from mongoeco.api._async import (
    _collection_indexing,
    _collection_modify,
    _collection_namespace,
    _collection_reads,
    _collection_search_indexes,
)
from mongoeco.api._async._active_operations import track_active_operation
from mongoeco.api._async._collection_bulk import (
    BulkWritePreparationContext as _BulkWriteContext,  # noqa: F401
    PreparedBulkWriteRequest as _PreparedBulkWriteRequest,  # noqa: F401
    execute_bulk_write,
)
from mongoeco.api._async._collection_insert import (
    execute_insert_many,
    record_insert_attempts,
)
from mongoeco.api._async._collection_runtime import (
    CollectionRuntimeCoordinator,
)
from mongoeco.api._async._collection_watch import (
    CollectionChangeStreamConfig,
    create_change_stream_hub,
    open_collection_change_stream,
)
from mongoeco.api._async._write_concern import receive_write_reply, write_acknowledged
from mongoeco.api._async._write_errors import (
    materialize_write_error,
    materialize_write_response,
)
from mongoeco.api._async.aggregation_cursor import AsyncAggregationCursor
from mongoeco.api._async.cursor import AsyncCursor  # noqa: TC001
from mongoeco.api._async.raw_batch_cursor import AsyncRawBatchCursor
from mongoeco.api._async.search_index_cursor import (
    AsyncSearchIndexCursor,  # noqa: TC001
)
from mongoeco.api.admin_parsing import normalize_index_models_from_command
from mongoeco.api.argument_validation import (
    HintSpec,
    ProjectionInput,
    normalize_cursor_limit,
    normalize_projection_spec,
    normalize_sort_spec as _normalize_sort_spec,
    projection_document,
    replacement_document,
    sort_document,
    update_document,
    validate_batch_size as _validate_batch_size,
    validate_hint_spec as _validate_hint_spec,
    validate_max_time_ms as _validate_max_time_ms,
)
from mongoeco.engines.capabilities import resolve_engine_capabilities
from mongoeco.api.bson_input import encode_bson_request, encode_operation_bson
from mongoeco.api.operations import (
    AggregateOperation,
    FindOperation,
    UpdateOperation,
    _normalize_array_filters,
    _normalize_skip,
    compile_aggregate_operation,
)
from mongoeco.api.public_api import (
    ARG_UNSET,
    COLLECTION_CREATE_INDEX_SPEC,
    COLLECTION_CREATE_INDEXES_SPEC,
    COLLECTION_FIND_RAW_BATCHES_SPEC,
    COLLECTION_FIND_SPEC,
    COLLECTION_LIST_SEARCH_INDEXES_SPEC,
    normalize_aggregate_operation_arguments,
    normalize_public_operation_arguments,
)
from mongoeco.change_streams import (  # noqa: TC001
    AsyncChangeStreamCursor,
    ChangeStreamHub,
)
from mongoeco.compat import (
    MongoDialect,
    MongoDialectResolution,
    PyMongoProfile,
    PyMongoProfileResolution,
    resolve_mongodb_dialect_resolution,
    resolve_pymongo_profile_resolution,
)
from mongoeco.core._public_materialization import (
    materialize_cursor_response,
    materialize_find_modify_response,
    materialize_public_document,
    materialize_public_value,
)
from mongoeco.core.aggregation import (
    Pipeline,  # noqa: TC001 - runtime public annotations
)
from mongoeco.core.aggregation.preparation import normalize_command_let
from mongoeco.core.bson_scalars import (
    normalize_utc_bson_datetime,
    utc_bson_now,
)
from mongoeco.core.codec import DocumentCodec
from mongoeco.core.collation import normalize_collation
from mongoeco.core.duplicate_keys import duplicate_key_error, duplicate_key_message
from mongoeco.core.error_documents import (
    check_command_response,
    error_message,
    sync_command_errors,
    write_error_details,
)
from mongoeco.core.expression_context import (
    ExpressionExecutionContext,
)
from mongoeco.core.identity import assert_valid_root_document_id, document_with_id_first
from mongoeco.core.operation_context import (
    ChangeOperationType,
    ChangePublicationPolicy,
    OperationContext,
)
from mongoeco.core.query_plan import QueryNode  # noqa: TC001
from mongoeco.core.validation import (
    is_document,
    is_filter,
)
from mongoeco.engines.base import (
    AsyncStorageEngine,  # noqa: TC001 - runtime public annotations
)
from mongoeco.engines.results import (
    DeleteOutcome,  # noqa: TC001 - runtime outcome annotations
    InsertOutcome,  # noqa: TC001 - runtime outcome annotations
    MutationOutcome,  # noqa: TC001 - runtime outcome annotations
)
from mongoeco.errors import (
    BulkWriteError,
    CollectionInvalid,
    DuplicateKeyError,
    OperationFailure,
    WriteError,
)
from mongoeco.session import ClientSession  # noqa: TC001
from mongoeco.session_guards import check_transaction_pipeline, transaction_statement
from mongoeco.types import (
    ArrayFilters,
    BulkWriteResult,
    CodecOptions,
    CollationDocument,
    DeleteResult,
    Document,
    DocumentId,
    Filter,
    FindAndModifyCommandResult,
    FindAndModifyLastErrorObject,
    IndexInformation,
    IndexKeySpec,
    IndexModel,
    InsertManyResult,
    InsertOneResult,
    ObjectId,
    PlanningMode,
    Projection,
    ReadConcern,
    ReadPreference,
    ReplaceOne,
    ReturnDocument,
    SortSpec,
    Update,
    UpdateOne,
    UpdateResult,
    WriteConcern,
    WriteModel,
    normalize_codec_options,
    normalize_index_keys,
    normalize_read_concern,
    normalize_read_preference,
    normalize_write_concern,
)


_FILTER_UNSET = ARG_UNSET
_UPDATE_UNSET = ARG_UNSET
_resolve_distinct_candidates = _collection_reads.resolve_distinct_candidates


class AsyncCollection:
    """Representa una colección de MongoDB."""

    def __init__(
        self,
        engine: AsyncStorageEngine,
        db_name: str,
        collection_name: str,
        *,
        mongodb_dialect: MongoDialect | str | None = None,
        mongodb_dialect_resolution: MongoDialectResolution | None = None,
        pymongo_profile: PyMongoProfile | str | None = None,
        pymongo_profile_resolution: PyMongoProfileResolution | None = None,
        write_concern: WriteConcern | None = None,
        read_concern: ReadConcern | None = None,
        read_preference: ReadPreference | None = None,
        codec_options: CodecOptions | None = None,
        planning_mode: PlanningMode = PlanningMode.STRICT,
        change_hub: ChangeStreamHub | None = None,
        change_stream_history_size: int | None = 10_000,
        change_stream_journal_path: str | None = None,
        change_stream_journal_fsync: bool = False,
        change_stream_journal_max_bytes: int | None = 1_048_576,
        now_factory: Callable[[], datetime] | None = None,
    ):
        self._client = None
        self._engine = engine
        self._now_factory = now_factory
        self._read_at: datetime | None = None
        self._db_name = db_name
        self._collection_name = collection_name
        self._mongodb_dialect_resolution = (
            mongodb_dialect_resolution
            if mongodb_dialect_resolution is not None
            else resolve_mongodb_dialect_resolution(mongodb_dialect)
        )
        self._mongodb_dialect = self._mongodb_dialect_resolution.resolved_dialect
        self._pymongo_profile_resolution = (
            pymongo_profile_resolution
            if pymongo_profile_resolution is not None
            else resolve_pymongo_profile_resolution(pymongo_profile)
        )
        self._pymongo_profile = self._pymongo_profile_resolution.resolved_profile
        self._write_concern = normalize_write_concern(write_concern)
        self._read_concern = normalize_read_concern(read_concern)
        self._read_preference = normalize_read_preference(read_preference)
        self._codec_options = normalize_codec_options(codec_options)
        self._planning_mode = planning_mode
        self._change_stream_history_size = change_stream_history_size
        self._change_stream_journal_path = change_stream_journal_path
        self._change_stream_journal_fsync = change_stream_journal_fsync
        self._change_stream_journal_max_bytes = change_stream_journal_max_bytes
        self._change_hub = create_change_stream_hub(
            change_hub=change_hub,
            config=CollectionChangeStreamConfig(
                history_size=change_stream_history_size,
                journal_path=change_stream_journal_path,
                journal_fsync=change_stream_journal_fsync,
                journal_max_bytes=change_stream_journal_max_bytes,
            ),
        )
        self._runtime = CollectionRuntimeCoordinator(self)

    @classmethod
    def _from_validated_engine(
        cls,
        engine_spi,
        engine,
        db_name: str,
        collection_name: str,
        **kwargs: object,
    ) -> AsyncCollection:
        collection = cls.__new__(cls)
        collection._validated_engine_spi = engine_spi
        collection.__init__(
            engine,
            db_name,
            collection_name,
            **kwargs,
        )
        return collection

    def _new_collection(
        self,
        collection_name: str,
        **kwargs: object,
    ) -> AsyncCollection:
        engine_spi = getattr(self, "_validated_engine_spi", None)
        if engine_spi is None:
            collection = type(self)(
                self._engine,
                self._db_name,
                collection_name,
                **kwargs,
            )
        else:
            collection = type(self)._from_validated_engine(
                engine_spi,
                self._engine,
                self._db_name,
                collection_name,
                **kwargs,
            )
        collection._client = self._client
        return collection

    def with_options(
        self,
        *,
        write_concern: WriteConcern | None = None,
        read_concern: ReadConcern | None = None,
        read_preference: ReadPreference | None = None,
        codec_options: CodecOptions | None = None,
        planning_mode: PlanningMode | None = None,
    ) -> "AsyncCollection":
        return self._new_collection(
            self._collection_name,
            mongodb_dialect=self._mongodb_dialect,
            mongodb_dialect_resolution=self._mongodb_dialect_resolution,
            pymongo_profile=self._pymongo_profile,
            pymongo_profile_resolution=self._pymongo_profile_resolution,
            write_concern=self._write_concern
            if write_concern is None
            else write_concern,
            read_concern=self._read_concern if read_concern is None else read_concern,
            read_preference=self._read_preference
            if read_preference is None
            else read_preference,
            codec_options=self._codec_options
            if codec_options is None
            else codec_options,
            planning_mode=self._planning_mode
            if planning_mode is None
            else planning_mode,
            change_hub=self._change_hub,
            change_stream_history_size=self._change_stream_history_size,
            change_stream_journal_path=self._change_stream_journal_path,
            change_stream_journal_fsync=self._change_stream_journal_fsync,
            change_stream_journal_max_bytes=self._change_stream_journal_max_bytes,
            now_factory=self._now_factory,
        )

    @property
    def now_factory(self) -> Callable[[], datetime] | None:
        return self._now_factory

    def _read_collection_at(self, instant: datetime | None):
        if instant is None:
            return self
        if not isinstance(instant, datetime):
            msg = "read_at must be a datetime"
            raise TypeError(msg)
        if not resolve_engine_capabilities(self._engine).injected_clock:
            msg = "read_at requires an engine that supports injected clocks"
            raise ValueError(msg)
        collection = self.with_options()
        collection._read_at = normalize_utc_bson_datetime(instant)
        return collection

    def _resolve_now(self) -> datetime:
        if self._now_factory is None:
            return utc_bson_now()
        return normalize_utc_bson_datetime(self._now_factory())

    def _new_execution_context(self) -> ExpressionExecutionContext:
        now = self._resolve_now()
        if self._read_at is None:
            return ExpressionExecutionContext(now=now)
        return ExpressionExecutionContext(now=self._read_at, maintenance_now=now)

    def _new_operation_context(
        self,
        *,
        session: ClientSession | None = None,
        collation: object | None = None,
        bindings: Mapping[str, object] | None = None,
        expressions: ExpressionExecutionContext | None = None,
        publication: ChangePublicationPolicy = ChangePublicationPolicy.DISABLED,
        change_operation_type: ChangeOperationType | None = None,
    ) -> OperationContext:
        if expressions is None and isinstance(bindings, ExpressionExecutionContext):
            expressions = bindings
            bindings = None
        execution_context = expressions or self._new_execution_context()
        if bindings is not None:
            execution_context = execution_context.with_command_let(
                bindings,
                dialect=self._mongodb_dialect,
                write=change_operation_type is not None,
            )
        return OperationContext.create(
            dialect=self._mongodb_dialect,
            codec_options=self._codec_options,
            session=session,
            collation=collation,
            expressions=execution_context,
            publication=publication,
            change_operation_type=change_operation_type,
        )

    async def _resolve_operation_context(
        self, context: OperationContext
    ) -> OperationContext:
        """Resolve the namespace default once, before an operation reaches consumers."""
        if context.collation_resolved:
            return context
        if context.collation is not None:
            return context.derive(collation=context.collation)
        options = {}
        load_options = getattr(self._engine, "collection_options", None)
        if callable(load_options):
            try:
                options = await load_options(
                    self._db_name, self._collection_name, context=context.session
                )
            except OperationFailure as error:
                if error.code != 26:  # noqa: PLR2004 - NamespaceNotFound
                    raise
            except (CollectionInvalid, NotImplementedError):
                # Engines without namespace options only support simple collation.
                pass
        return context.derive(collation=options.get("collation"))

    def __getattr__(self, name: str) -> AsyncCollection:
        if name.startswith("_"):
            raise AttributeError(name)
        return self.__getitem__(name)

    def __getitem__(self, name: str) -> AsyncCollection:
        if not isinstance(name, str) or not name:
            raise TypeError("subcollection name must be a non-empty string")
        return self.database.get_collection(
            f"{self._collection_name}.{name}",
            write_concern=self._write_concern,
            read_concern=self._read_concern,
            read_preference=self._read_preference,
            codec_options=self._codec_options,
        ).with_options(planning_mode=self._planning_mode)

    @property
    def planning_mode(self) -> PlanningMode:
        return self._planning_mode

    @staticmethod
    def _require_document(document: object) -> Document:
        if not is_document(document):
            raise TypeError("document must be a dict")
        return document

    @classmethod
    def _prepare_insert_document(cls, document: object) -> Document:
        original = cls._require_document(document)
        if "_id" not in original:
            original["_id"] = DocumentCodec.to_pymongo(ObjectId())
        return original

    @classmethod
    def _prepare_insert_documents(cls, documents: object) -> list[Document]:
        if not isinstance(documents, Iterable) or isinstance(
            documents, (str, bytes, bytearray, dict)
        ):
            message = "documents must be a non-empty iterable of documents"
            raise TypeError(message)
        prepared = [cls._prepare_insert_document(document) for document in documents]
        if not prepared:
            message = "documents must not be empty"
            raise ValueError(message)
        return prepared

    @staticmethod
    def _normalize_filter(filter_spec: object | None) -> Filter:
        if filter_spec is None:
            return {}
        if not is_filter(filter_spec):
            raise TypeError("filter_spec must be a dict")
        return DocumentCodec.to_internal(filter_spec)

    @staticmethod
    def _normalize_projection(projection: object | None) -> Projection | None:
        return normalize_projection_spec(projection)

    @staticmethod
    def _require_update(update_spec: object) -> Update:
        return DocumentCodec.to_internal(update_document(update_spec))

    @staticmethod
    def _require_replacement(replacement: object) -> Document:
        return DocumentCodec.to_internal(replacement_document(replacement))

    @staticmethod
    def _normalize_hint(hint: object | None) -> HintSpec | None:
        if hint is None:
            return None
        _validate_hint_spec(hint)
        return hint if isinstance(hint, str) else _normalize_sort_spec(hint)

    @staticmethod
    def _normalize_sort(sort: object | None) -> SortSpec | None:
        return _normalize_sort_spec(sort)

    @staticmethod
    def _normalize_batch_size(batch_size: object | None) -> int | None:
        if batch_size is None:
            return None
        _validate_batch_size(batch_size)
        return batch_size

    @staticmethod
    def _normalize_collation(
        collation: object | None,
    ) -> CollationDocument | None:
        normalized = normalize_collation(collation)
        if normalized is None:
            return None
        return normalized.to_document()

    @staticmethod
    def _normalize_max_time_ms(max_time_ms: object | None) -> int | None:
        if max_time_ms is None:
            return None
        _validate_max_time_ms(max_time_ms)
        return max_time_ms

    @staticmethod
    def _normalize_let(let):
        return normalize_command_let(let)

    @staticmethod
    def _normalize_array_filters(
        array_filters: object | None,
    ) -> ArrayFilters | None:
        return _normalize_array_filters(array_filters)

    def _apply_codec_options_to_document(self, document: Document) -> Document:
        materialized = materialize_public_document(
            document,
            codec_options=self._codec_options,
        )
        if not isinstance(materialized, dict):
            raise TypeError(
                "codec_options.document_class must produce dict-compatible documents"
            )
        return materialized

    def _materialize_cursor_response(self, batch, *, cursor_id, initial):
        return materialize_cursor_response(
            batch,
            codec_options=self._codec_options,
            namespace=self.full_name,
            cursor_id=cursor_id,
            initial=initial,
        )

    def _materialize_query_response(self, batch, *, cursor_id, initial):
        decoded = self._materialize_cursor_response(
            batch, cursor_id=cursor_id, initial=initial
        )
        documents = list(decoded)
        # Query cursors count the decoder's batch, after consuming it. Command
        # cursors have no query limit and accept unsized iterable batches.
        return documents, len(decoded)

    def _apply_codec_options_to_optional_document(
        self,
        document: Document | None,
    ) -> Document | None:
        if document is None:
            return None
        return self._apply_codec_options_to_document(document)

    def _to_public_update_result(
        self,
        result: UpdateResult[DocumentId],
    ) -> UpdateResult[DocumentId]:
        return UpdateResult(
            # PyMongo's individual UpdateResult exposes n=1 when the upsert ID
            # is null. Bulk/raw consumers use did_upsert, not this public count.
            matched_count=(
                1
                if result.did_upsert and result.upserted_id is None
                else result.matched_count
            ),
            modified_count=result.modified_count,
            upserted_id=(
                None
                if result.upserted_id is None
                else materialize_write_response(
                    {"_id": result.upserted_id},
                    codec_options=self._codec_options,
                )["_id"]
            ),
            acknowledged=result.acknowledged,
            did_upsert=result.did_upsert,
        )

    @staticmethod
    def _normalize_index_keys(keys: object) -> IndexKeySpec:
        return normalize_index_keys(keys)

    @staticmethod
    def _normalize_expire_after_seconds(value: object | None) -> int | None:
        if value is None:
            return None
        if not isinstance(value, int) or isinstance(value, bool) or value < 0:
            raise TypeError("expire_after_seconds must be a non-negative int or None")
        return value

    @staticmethod
    def _normalize_index_model(model: object) -> IndexModel:
        return normalize_index_models_from_command(
            [_collection_indexing.index_model_document(model)]
        )[0]

    @staticmethod
    def _normalize_search_index_name(name: object) -> str:
        if not isinstance(name, str) or not name:
            raise TypeError("name must be a non-empty string")
        return name

    @staticmethod
    def _normalize_return_document(
        value: object | None, *, type_error: bool = False
    ) -> ReturnDocument:
        if value is None:
            return ReturnDocument.BEFORE
        if isinstance(value, ReturnDocument):
            return value
        if isinstance(value, bool):
            return ReturnDocument.AFTER if value else ReturnDocument.BEFORE
        enum_name = getattr(value, "name", None)
        if isinstance(enum_name, str):
            normalized_name = enum_name.upper()
            if normalized_name == "BEFORE":
                return ReturnDocument.BEFORE
            if normalized_name == "AFTER":
                return ReturnDocument.AFTER
        if type_error:
            message = (
                "return_document must be ReturnDocument.BEFORE or "
                f"ReturnDocument.AFTER, not {type(value)}"
            )
            raise TypeError(message)
        message = "return_document must be a ReturnDocument value"
        raise ValueError(message)

    def _record_operation_metadata(
        self,
        *,
        operation: str,
        comment: object | None = None,
        max_time_ms: int | None = None,
        hint: HintSpec | None = None,
        session: ClientSession | None = None,
    ) -> None:
        self._runtime.record_operation_metadata(
            operation=operation,
            comment=comment,
            max_time_ms=max_time_ms,
            hint=hint,
            session=session,
        )

    @staticmethod
    def _ensure_session_active(session: object | None) -> None:
        CollectionRuntimeCoordinator.ensure_session_active(session)

    async def _profile_operation(
        self,
        *,
        op: str,
        command: dict[str, object] | None = None,
        command_factory: Callable[[], dict[str, object]] | None = None,
        duration_ns: int,
        operation: FindOperation | None = None,
        errmsg: str | None = None,
    ) -> None:
        await self._runtime.profile_operation(
            op=op,
            command=command,
            command_factory=command_factory,
            duration_ns=duration_ns,
            operation=operation,
            errmsg=errmsg,
        )

    async def _document_by_id(
        self,
        document_id: DocumentId,
        *,
        session: ClientSession | None = None,
    ) -> Document | None:
        return await self._runtime.document_by_id(
            document_id,
            session=session,
        )

    def _publish_change_event(
        self,
        *,
        operation_type: str,
        document_key: Document,
        full_document: Document | None = None,
        update_description: dict[str, object] | None = None,
        session: ClientSession | None = None,
    ) -> None:
        self._runtime.publish_change_event(
            operation_type=operation_type,
            document_key=document_key,
            full_document=full_document,
            update_description=update_description,
            session=session,
        )

    def _should_publish_change_events(
        self,
        *,
        session: ClientSession | None = None,
    ) -> bool:
        if "_publish_change_event" in self.__dict__:
            return True
        return self._runtime.should_publish_change_events(session=session)

    def _mark_change_event_gap(self) -> None:
        self._runtime.mark_change_event_gap()

    async def _engine_update_with_operation(
        self,
        operation: UpdateOperation,
        *,
        upsert: bool = False,
        upsert_seed: Document | None = None,
        selector_filter: Filter | None = None,
        session: ClientSession | None = None,
        bypass_document_validation: bool = False,
        replacement_document: Document | None = None,
        publish_operation_type: str | None = None,
    ) -> MutationOutcome:
        return await self._runtime.engine_update_with_operation(
            operation,
            upsert=upsert,
            upsert_seed=upsert_seed,
            selector_filter=selector_filter,
            session=session,
            bypass_document_validation=bypass_document_validation,
            replacement_document=replacement_document,
            publish_operation_type=publish_operation_type,
        )

    def _engine_scan_with_operation(
        self,
        operation: FindOperation,
        *,
        session: ClientSession | None = None,
    ) -> AsyncIterable[Document]:
        return self._runtime.engine_scan_with_operation(
            operation,
            session=session,
        )

    async def _engine_delete_with_operation(
        self,
        operation: UpdateOperation,
        *,
        selector_filter: Filter | None = None,
        session: ClientSession | None = None,
        publish_change_event: bool = False,
    ) -> DeleteOutcome:
        return await self._runtime.engine_delete_with_operation(
            operation,
            selector_filter=selector_filter,
            session=session,
            publish_change_event=publish_change_event,
        )

    async def _engine_count_with_operation(
        self,
        operation: FindOperation,
        *,
        session: ClientSession | None = None,
    ) -> int:
        return await self._runtime.engine_count_with_operation(
            operation,
            session=session,
        )

    @staticmethod
    def _can_use_direct_id_lookup(filter_spec: Filter) -> bool:
        if len(filter_spec) != 1 or "_id" not in filter_spec:
            return False

        id_selector = filter_spec["_id"]
        return not (
            isinstance(id_selector, dict)
            and any(isinstance(key, str) and key.startswith("$") for key in id_selector)
        )

    async def _select_first_document(
        self,
        filter_spec: Filter,
        *,
        plan: QueryNode | None = None,
        collation: CollationDocument | None = None,
        sort: SortSpec | None = None,
        hint: HintSpec | None = None,
        comment: object | None = None,
        max_time_ms: int | None = None,
        variables=None,
        session: ClientSession | None = None,
    ) -> Document | None:
        return await self._runtime.select_first_document(
            filter_spec,
            plan=plan,
            collation=collation,
            sort=sort,
            hint=hint,
            comment=comment,
            max_time_ms=max_time_ms,
            variables=variables,
            session=session,
        )

    def _ensure_operation_executable(
        self, operation: FindOperation | UpdateOperation | AggregateOperation
    ) -> None:
        self._runtime.ensure_operation_executable(operation)

    def _build_cursor(
        self,
        operation: FindOperation,
        *,
        session: ClientSession | None = None,
        apply_codec_options: bool = True,
        execution_variables=None,
    ) -> AsyncCursor:
        return self._runtime.build_cursor(
            operation,
            session=session,
            apply_codec_options=apply_codec_options,
            execution_variables=execution_variables,
        )

    def _build_upsert_replacement_document(
        self,
        filter_spec: Filter,
        replacement: Document,
    ) -> Document:
        return self._runtime.build_upsert_replacement_document(
            filter_spec,
            replacement,
        )

    @staticmethod
    def _materialize_replacement_document(
        selected: Document, replacement: Document
    ) -> Document:
        return CollectionRuntimeCoordinator.materialize_replacement_document(
            selected,
            replacement,
        )

    def _validate_bulk_write_request_against_profile(self, request: WriteModel) -> None:
        if (
            isinstance(request, (UpdateOne, ReplaceOne))
            and request.sort is not None
            and not self._pymongo_profile.supports_update_one_sort()
        ):
            raise TypeError(
                f"sort is not supported by PyMongo profile {self._pymongo_profile.key} "
                f"for {type(request).__name__} in bulk_write()"
            )

    async def insert_one(
        self,
        document: Document,
        *,
        bypass_document_validation: bool = False,
        session: ClientSession | None = None,
        comment: object | None = None,
        _execution_context: ExpressionExecutionContext | None = None,
    ) -> InsertOneResult[DocumentId]:
        self._ensure_session_active(session)
        original = self._prepare_insert_document(document)
        acknowledged = write_acknowledged(self, session)
        request = {"insert": self.name, "ordered": True}
        if comment is not None:
            request["comment"] = comment
        if bypass_document_validation:
            request["bypassDocumentValidation"] = bypass_document_validation
        if not acknowledged:
            request["writeConcern"] = self.write_concern.document
        request["documents"] = [original]
        encoded = encode_bson_request(
            request,
            codec_options=self._codec_options,
            command_database=self._db_name,
            acknowledged=acknowledged,
        )
        try:
            await self._insert_one(
                encoded["documents"][0],
                bypass_document_validation=bypass_document_validation,
                session=session,
                comment=encoded.get("comment"),
                _execution_context=_execution_context,
            )
        except WriteError as error:
            if acknowledged:
                raise materialize_write_error(
                    error, codec_options=self._codec_options
                ) from error
        except OperationFailure:
            if acknowledged:
                raise
        return InsertOneResult(
            inserted_id=DocumentCodec.to_pymongo(original["_id"]),
            acknowledged=acknowledged,
        )

    async def _insert_one(
        self,
        document: Document,
        *,
        bypass_document_validation: bool = False,
        session: ClientSession | None = None,
        comment: object | None = None,
        _execution_context: ExpressionExecutionContext | None = None,
    ) -> InsertOneResult[DocumentId]:
        """Execute an internal insert after its owner admits the client packet."""
        self._ensure_session_active(session)
        comment = deepcopy(comment)
        context = self._new_operation_context(
            session=session,
            expressions=_execution_context,
            change_operation_type="insert",
            publication=(
                ChangePublicationPolicy.EMIT
                if self._should_publish_change_events(session=session)
                else ChangePublicationPolicy.RECORD_GAP
            ),
        )
        original = self._prepare_insert_document(document)
        record_insert_attempts(self._engine, 1)
        with transaction_statement(self._engine, session):
            assert_valid_root_document_id(original["_id"])
        doc = document_with_id_first(DocumentCodec.to_internal(deepcopy(original)))

        def _insert_one_profile_command() -> dict[str, object]:
            command = {
                "insert": self._collection_name,
                "documents": [deepcopy(doc)],
                "bypassDocumentValidation": bypass_document_validation,
            }
            if comment is not None:
                command["comment"] = deepcopy(comment)
            return command

        started_at = time.perf_counter_ns()
        try:
            with track_active_operation(
                self._engine,
                command_name="insert",
                operation_type="write",
                namespace=f"{self._db_name}.{self._collection_name}",
                session=session,
                comment=comment,
                metadata={"kind": "insert_one"},
                killable=False,
            ):
                outcome = await self._runtime.engine_insert_document(
                    doc,
                    overwrite=False,
                    session=session,
                    bypass_document_validation=bypass_document_validation,
                    operation_context=context,
                    on_commit=lambda committed: self._publish_insert_outcome(
                        committed,
                        session=session,
                    ),
                )
            if not outcome:
                if session is not None:
                    session._abort_server_transaction()
                raise duplicate_key_error(outcome, f"Duplicate key: _id={doc['_id']}")
        except Exception as exc:
            await self._profile_operation(
                op="insert",
                command_factory=_insert_one_profile_command,
                duration_ns=time.perf_counter_ns() - started_at,
                errmsg=error_message(exc),
            )
            if (
                isinstance(exc, DuplicateKeyError)
                and getattr(exc, "_duplicate_key_context", None) is not None
            ):
                message = duplicate_key_message(
                    exc._duplicate_key_context, command=False
                )
                raise DuplicateKeyError._from_server_document(
                    message,
                    code=exc.code,
                    details={
                        "index": 0,
                        "code": exc.code,
                        "errmsg": message,
                        **write_error_details(exc),
                    },
                ) from exc
            raise
        self._notify_instrumented_insert_outcome(outcome, session=session)
        await self._profile_operation(
            op="insert",
            command_factory=_insert_one_profile_command,
            duration_ns=time.perf_counter_ns() - started_at,
        )
        self._record_operation_metadata(
            operation="insert_one", comment=comment, session=session
        )
        return InsertOneResult(inserted_id=DocumentCodec.to_pymongo(doc["_id"]))

    def _publish_insert_change_events(
        self,
        documents: Iterable[Document],
        *,
        session: ClientSession | None,
    ) -> None:
        for document in documents:
            self._publish_change_event(
                operation_type="insert",
                document_key={"_id": deepcopy(document["_id"])},
                full_document=document,
                session=session,
            )

    def _publish_insert_outcome(
        self,
        outcome: InsertOutcome,
        *,
        session: ClientSession | None,
    ) -> None:
        if outcome.document is not None:
            self._publish_insert_change_events(
                [outcome.document],
                session=session,
            )

    def _notify_instrumented_insert_outcome(
        self,
        outcome: InsertOutcome,
        *,
        session: ClientSession | None,
    ) -> None:
        if (
            "_publish_change_event" in self.__dict__
            and self._runtime._engine_spi.capabilities.change_delivery
            in {"commit-sequence", "transactional-outbox"}
        ):
            self._publish_insert_outcome(outcome, session=session)

    async def insert_many(
        self,
        documents: Iterable[Document],
        *,
        ordered: bool = True,
        bypass_document_validation: bool = False,
        session: ClientSession | None = None,
        comment: object | None = None,
    ) -> InsertManyResult[DocumentId]:
        try:
            return await execute_insert_many(
                self,
                documents,
                ordered=ordered,
                bypass_document_validation=bypass_document_validation,
                session=session,
                comment=comment,
            )
        except BulkWriteError as error:
            raise materialize_write_error(
                error, codec_options=self._codec_options
            ) from error

    async def bulk_write(
        self,
        requests: list[WriteModel],
        *,
        ordered: bool = True,
        bypass_document_validation: bool = False,
        comment: object | None = None,
        let: dict[str, object] | None = None,
        session: ClientSession | None = None,
    ) -> BulkWriteResult[DocumentId]:
        if not isinstance(requests, list):
            message = "requests must be a list of write models"
            raise TypeError(message)
        if let is not None and not isinstance(
            let, (Mapping, ExpressionExecutionContext)
        ):
            message = "let must be a document"
            raise TypeError(message)
        try:
            result = await execute_bulk_write(
                self,
                requests,
                ordered=ordered,
                bypass_document_validation=bypass_document_validation,
                comment=comment,
                let=let,
                session=session,
            )
        except BulkWriteError as error:
            raise materialize_write_error(
                error, codec_options=self._codec_options
            ) from error
        self._record_operation_metadata(
            operation="bulk_write",
            comment=comment,
            session=session,
        )
        if not result.acknowledged:
            return result
        return BulkWriteResult(
            inserted_count=result.inserted_count,
            matched_count=result.matched_count,
            modified_count=result.modified_count,
            deleted_count=result.deleted_count,
            upserted_count=result.upserted_count,
            upserted_ids={
                item["index"]: item["_id"]
                for item in materialize_write_response(
                    {
                        "upserted": [
                            {"index": index, "_id": document_id}
                            for index, document_id in result.upserted_ids.items()
                        ]
                    },
                    codec_options=self._codec_options,
                )["upserted"]
            },
            acknowledged=result.acknowledged,
        )

    async def find_one(
        self,
        filter_spec: Filter | object = _FILTER_UNSET,
        projection: ProjectionInput | None = None,
        *,
        filter: Filter | object = _FILTER_UNSET,
        collation: CollationDocument | None = None,
        session: ClientSession | None = None,
        **kwargs: object,
    ) -> Document | None:
        return await _collection_reads.find_one(
            self,
            filter_spec,
            projection,
            filter=filter,
            collation=collation,
            session=session,
            extra_kwargs=kwargs,
        )

    def find(
        self,
        filter_spec: Filter | object = _FILTER_UNSET,
        projection: ProjectionInput | None = None,
        *,
        filter: Filter | object = _FILTER_UNSET,
        collation: CollationDocument | None = None,
        sort: SortSpec | None = None,
        skip: int = 0,
        limit: int | None = None,
        hint: HintSpec | None = None,
        comment: object | None = None,
        max_time_ms: int | None = None,
        batch_size: int | None = None,
        let: dict[str, object] | None = None,
        session: ClientSession | None = None,
        read_at: datetime | None = None,
        **kwargs: object,
    ):
        options = normalize_public_operation_arguments(
            COLLECTION_FIND_SPEC,
            explicit={
                "filter_spec": filter_spec,
                "projection": projection,
                "collation": collation,
                "sort": sort,
                "skip": skip,
                "limit": limit,
                "hint": hint,
                "comment": comment,
                "max_time_ms": max_time_ms,
                "batch_size": batch_size,
                "let": let,
                "session": session,
            },
            extra_kwargs={"filter": filter, **kwargs},
            profile=self._pymongo_profile,
        )
        query = options.get("filter_spec")
        if query is None:
            query = {}
        if not is_filter(query):
            message = "filter_spec must be a dict"
            raise TypeError(message)
        # The SDK validates argument shape now, but encodes their current values
        # only when executing. Keep the caller's filter alive until that point.
        self._normalize_batch_size(options.get("batch_size"))
        self._normalize_max_time_ms(options.get("max_time_ms"))
        limit, single_batch = normalize_cursor_limit(options.get("limit"))
        return AsyncCursor(
            self._read_collection_at(read_at),
            query,
            None,
            projection_document(options.get("projection")),
            collation=options.get("collation"),
            sort=sort_document(options.get("sort")),
            skip=_normalize_skip(options.get("skip", 0)),
            limit=limit,
            single_batch=single_batch,
            hint=self._normalize_hint(options.get("hint")),
            comment=options.get("comment"),
            max_time_ms=options.get("max_time_ms"),
            batch_size=options.get("batch_size"),
            let=options.get("let"),
            session=options.get("session"),
        )

    @sync_command_errors
    def aggregate(
        self,
        pipeline: Pipeline,
        *,
        collation: CollationDocument | None = None,
        hint: HintSpec | None = None,
        comment: object | None = None,
        max_time_ms: int | None = None,
        batch_size: int | None = None,
        allow_disk_use: object = ARG_UNSET,
        let: dict[str, object] | None = None,
        session: ClientSession | None = None,
        read_at: datetime | None = None,
        **kwargs: object,
    ) -> AsyncAggregationCursor:
        options = normalize_aggregate_operation_arguments(
            "AsyncCollection.aggregate",
            pipeline=pipeline,
            collation=collation,
            hint=hint,
            comment=comment,
            max_time_ms=max_time_ms,
            batch_size=batch_size,
            allow_disk_use=allow_disk_use,
            let=let,
            session=session,
            extra_kwargs=kwargs,
            profile=self._pymongo_profile,
        )
        options = encode_operation_bson(options, codec_options=self._codec_options)
        check_transaction_pipeline(
            self._engine,
            options.get("session"),
            options["pipeline"],
            self._mongodb_dialect,
        )
        with transaction_statement(self._engine, options.get("session")):
            operation = compile_aggregate_operation(
                DocumentCodec.to_internal(options["pipeline"]),
                collection=self._collection_name,
                collation=options.get("collation"),
                hint=options.get("hint"),
                comment=options.get("comment"),
                max_time_ms=options.get("max_time_ms"),
                batch_size=options.get("batch_size"),
                allow_disk_use=options.get("allow_disk_use"),
                let=self._normalize_let(options.get("let")),
                dialect=self._mongodb_dialect,
                planning_mode=self._planning_mode,
            )
        return self._read_collection_at(read_at)._build_aggregation_cursor(
            operation, session=options.get("session")
        )

    def find_raw_batches(
        self,
        filter_spec: Filter | object = _FILTER_UNSET,
        projection: ProjectionInput | None = None,
        *,
        filter: Filter | object = _FILTER_UNSET,
        collation: CollationDocument | None = None,
        sort: SortSpec | None = None,
        skip: int = 0,
        limit: int | None = None,
        hint: HintSpec | None = None,
        comment: object | None = None,
        max_time_ms: int | None = None,
        batch_size: int | None = None,
        session: ClientSession | None = None,
        **kwargs: object,
    ) -> AsyncRawBatchCursor:
        options = normalize_public_operation_arguments(
            COLLECTION_FIND_RAW_BATCHES_SPEC,
            explicit={
                "filter_spec": filter_spec,
                "projection": projection,
                "collation": collation,
                "sort": sort,
                "skip": skip,
                "limit": limit,
                "hint": hint,
                "comment": comment,
                "max_time_ms": max_time_ms,
                "batch_size": batch_size,
                "session": session,
            },
            extra_kwargs={"filter": filter, **kwargs},
            profile=self._pymongo_profile,
        )
        cursor = self.find(
            options.get("filter_spec", _FILTER_UNSET),
            options.get("projection"),
            collation=options.get("collation"),
            sort=options.get("sort"),
            skip=options.get("skip", 0),
            limit=options.get("limit"),
            hint=options.get("hint"),
            comment=options.get("comment"),
            max_time_ms=options.get("max_time_ms"),
            batch_size=options.get("batch_size"),
            session=options.get("session"),
        )
        cursor._apply_codec_options = False

        async def _fetch(size: int | None) -> list[Document]:
            return await cursor._read_driver_response(size)

        return AsyncRawBatchCursor(
            _fetch,
            batch_size=options.get("batch_size"),
            close=cursor.close,
            alive=lambda: cursor.alive,
        )

    def aggregate_raw_batches(
        self,
        pipeline: Pipeline,
        *,
        collation: CollationDocument | None = None,
        hint: HintSpec | None = None,
        comment: object | None = None,
        max_time_ms: int | None = None,
        batch_size: int | None = None,
        allow_disk_use: object = ARG_UNSET,
        let: dict[str, object] | None = None,
        session: ClientSession | None = None,
        **kwargs: object,
    ) -> AsyncRawBatchCursor:
        options = normalize_aggregate_operation_arguments(
            "AsyncCollection.aggregate_raw_batches",
            pipeline=pipeline,
            collation=collation,
            hint=hint,
            comment=comment,
            max_time_ms=max_time_ms,
            batch_size=batch_size,
            allow_disk_use=allow_disk_use,
            let=let,
            session=session,
            extra_kwargs=kwargs,
            profile=self._pymongo_profile,
        )
        cursor = self.aggregate(
            options["pipeline"],
            collation=options.get("collation"),
            hint=options.get("hint"),
            comment=options.get("comment"),
            max_time_ms=options.get("max_time_ms"),
            batch_size=options.get("batch_size"),
            allow_disk_use=options.get("allow_disk_use"),
            let=options.get("let"),
            session=options.get("session"),
        )
        cursor._apply_codec_options = False
        maximum = options.get("batch_size") or None
        if maximum == 1:
            maximum = 2

        async def _initialize():
            if cursor._split_terminal_writeback_stage(cursor._pipeline)[1]:
                await cursor._initialize()
            else:
                await cursor._read_response(0, initial=True)

        async def _fetch(_size: int | None) -> list[Document]:
            return await cursor._read_response(maximum)

        return AsyncRawBatchCursor(
            _fetch,
            batch_size=maximum,
            close=cursor.close,
            initialize=_initialize,
            alive=lambda: not cursor._closed or bool(cursor._response_buffer),
        )

    def _build_aggregation_cursor(
        self,
        operation: AggregateOperation,
        *,
        session: ClientSession | None = None,
        apply_codec_options: bool = True,
    ) -> AsyncAggregationCursor:
        return AsyncAggregationCursor(
            self,
            operation,
            session=session,
            apply_codec_options=apply_codec_options,
        )

    async def update_one(
        self,
        filter_spec: Filter | object = _FILTER_UNSET,
        update_spec: Update | object = _UPDATE_UNSET,
        upsert: bool = False,
        *,
        filter: Filter | object = _FILTER_UNSET,
        update: Update | object = _UPDATE_UNSET,
        collation: CollationDocument | None = None,
        sort: SortSpec | None = None,
        array_filters: ArrayFilters | None = None,
        hint: HintSpec | None = None,
        comment: object | None = None,
        let: dict[str, object] | None = None,
        bypass_document_validation: bool = False,
        session: ClientSession | None = None,
        **kwargs: object,
    ) -> UpdateResult[DocumentId]:
        operation = _collection_modify.update_one(
            self,
            filter_spec,
            update_spec,
            upsert,
            filter=filter,
            update=update,
            collation=collation,
            sort=sort,
            array_filters=array_filters,
            hint=hint,
            comment=comment,
            let=let,
            bypass_document_validation=bypass_document_validation,
            session=session,
            extra_kwargs=kwargs,
        )
        result = await receive_write_reply(self, session, operation)
        if result is None:
            return UpdateResult(0, 0, acknowledged=False)
        return self._to_public_update_result(result)

    async def update_many(
        self,
        filter_spec: Filter | object = _FILTER_UNSET,
        update_spec: Update | object = _UPDATE_UNSET,
        upsert: bool = False,
        *,
        filter: Filter | object = _FILTER_UNSET,
        update: Update | object = _UPDATE_UNSET,
        collation: CollationDocument | None = None,
        array_filters: ArrayFilters | None = None,
        hint: HintSpec | None = None,
        comment: object | None = None,
        let: dict[str, object] | None = None,
        bypass_document_validation: bool = False,
        session: ClientSession | None = None,
        **kwargs: object,
    ) -> UpdateResult[DocumentId]:
        operation = _collection_modify.update_many(
            self,
            filter_spec,
            update_spec,
            upsert,
            filter=filter,
            update=update,
            collation=collation,
            array_filters=array_filters,
            hint=hint,
            comment=comment,
            let=let,
            bypass_document_validation=bypass_document_validation,
            session=session,
            extra_kwargs=kwargs,
        )
        result = await receive_write_reply(self, session, operation)
        if result is None:
            return UpdateResult(0, 0, acknowledged=False)
        return self._to_public_update_result(result)

    async def replace_one(
        self,
        filter_spec: Filter | object = _FILTER_UNSET,
        replacement: Document | object = ARG_UNSET,
        upsert: bool = False,
        *,
        filter: Filter | object = _FILTER_UNSET,
        collation: CollationDocument | None = None,
        sort: SortSpec | None = None,
        hint: HintSpec | None = None,
        comment: object | None = None,
        let: dict[str, object] | None = None,
        bypass_document_validation: bool = False,
        session: ClientSession | None = None,
        **kwargs: object,
    ) -> UpdateResult[DocumentId]:
        operation = _collection_modify.replace_one(
            self,
            filter_spec,
            replacement,
            upsert,
            filter=filter,
            collation=collation,
            sort=sort,
            hint=hint,
            comment=comment,
            let=let,
            bypass_document_validation=bypass_document_validation,
            session=session,
            extra_kwargs=kwargs,
        )
        result = await receive_write_reply(self, session, operation)
        if result is None:
            return UpdateResult(0, 0, acknowledged=False)
        return self._to_public_update_result(result)

    async def find_one_and_update(
        self,
        filter_spec: Filter | object = _FILTER_UNSET,
        update_spec: Update | object = _UPDATE_UNSET,
        *,
        filter: Filter | object = _FILTER_UNSET,
        update: Update | object = _UPDATE_UNSET,
        projection: ProjectionInput | None = None,
        collation: CollationDocument | None = None,
        sort: SortSpec | None = None,
        upsert: bool = False,
        return_document: ReturnDocument | None = None,
        array_filters: ArrayFilters | None = None,
        hint: HintSpec | None = None,
        comment: object | None = None,
        max_time_ms: int | None = None,
        let: dict[str, object] | None = None,
        bypass_document_validation: bool = False,
        session: ClientSession | None = None,
        **kwargs: object,
    ) -> Document | None:
        operation = _collection_modify.find_one_and_update_outcome(
            self,
            filter_spec,
            update_spec,
            filter=filter,
            update=update,
            projection=projection,
            collation=collation,
            sort=sort,
            upsert=upsert,
            return_document=return_document,
            array_filters=array_filters,
            hint=hint,
            comment=comment,
            max_time_ms=max_time_ms,
            let=let,
            bypass_document_validation=bypass_document_validation,
            session=session,
            extra_kwargs=kwargs,
        )
        result = await receive_write_reply(self, session, operation)
        if result is None:
            return None
        response = _collection_modify.find_and_modify_response(result)
        return check_command_response(
            materialize_find_modify_response(
                response.to_document(), codec_options=self._codec_options
            )
        ).get("value")

    async def find_one_and_replace(
        self,
        filter_spec: Filter | object = _FILTER_UNSET,
        replacement: Document | object = ARG_UNSET,
        *,
        filter: Filter | object = _FILTER_UNSET,
        projection: ProjectionInput | None = None,
        collation: CollationDocument | None = None,
        sort: SortSpec | None = None,
        upsert: bool = False,
        return_document: ReturnDocument | None = None,
        hint: HintSpec | None = None,
        comment: object | None = None,
        max_time_ms: int | None = None,
        let: dict[str, object] | None = None,
        bypass_document_validation: bool = False,
        session: ClientSession | None = None,
        **kwargs: object,
    ) -> Document | None:
        operation = _collection_modify.find_one_and_replace_outcome(
            self,
            filter_spec,
            replacement,
            filter=filter,
            projection=projection,
            collation=collation,
            sort=sort,
            upsert=upsert,
            return_document=return_document,
            hint=hint,
            comment=comment,
            max_time_ms=max_time_ms,
            let=let,
            bypass_document_validation=bypass_document_validation,
            session=session,
            extra_kwargs=kwargs,
        )
        result = await receive_write_reply(self, session, operation)
        if result is None:
            return None
        response = _collection_modify.find_and_modify_response(result)
        return check_command_response(
            materialize_find_modify_response(
                response.to_document(), codec_options=self._codec_options
            )
        ).get("value")

    async def find_one_and_delete(
        self,
        filter_spec: Filter | object = _FILTER_UNSET,
        *,
        filter: Filter | object = _FILTER_UNSET,
        projection: ProjectionInput | None = None,
        collation: CollationDocument | None = None,
        sort: SortSpec | None = None,
        hint: HintSpec | None = None,
        comment: object | None = None,
        max_time_ms: int | None = None,
        let: dict[str, object] | None = None,
        session: ClientSession | None = None,
        **kwargs: object,
    ) -> Document | None:
        operation = _collection_modify.find_one_and_delete(
            self,
            filter_spec,
            filter=filter,
            projection=projection,
            collation=collation,
            sort=sort,
            hint=hint,
            comment=comment,
            max_time_ms=max_time_ms,
            let=let,
            session=session,
            extra_kwargs=kwargs,
        )
        document = await receive_write_reply(self, session, operation)
        if document is None:
            return None
        response = FindAndModifyCommandResult(
            last_error_object=FindAndModifyLastErrorObject(
                count=0 if document is None else 1
            ),
            value=document,
        )
        return check_command_response(
            materialize_find_modify_response(
                response.to_document(), codec_options=self._codec_options
            )
        ).get("value")

    async def delete_one(
        self,
        filter_spec: Filter | object = _FILTER_UNSET,
        *,
        filter: Filter | object = _FILTER_UNSET,
        collation: CollationDocument | None = None,
        hint: HintSpec | None = None,
        comment: object | None = None,
        let: dict[str, object] | None = None,
        session: ClientSession | None = None,
        **kwargs: object,
    ) -> DeleteResult:
        operation = _collection_modify.delete_one(
            self,
            filter_spec,
            filter=filter,
            collation=collation,
            hint=hint,
            comment=comment,
            let=let,
            session=session,
            extra_kwargs=kwargs,
        )
        result = await receive_write_reply(self, session, operation)
        return DeleteResult(0, acknowledged=False) if result is None else result

    async def delete_many(
        self,
        filter_spec: Filter | object = _FILTER_UNSET,
        *,
        filter: Filter | object = _FILTER_UNSET,
        collation: CollationDocument | None = None,
        hint: HintSpec | None = None,
        comment: object | None = None,
        let: dict[str, object] | None = None,
        session: ClientSession | None = None,
        **kwargs: object,
    ) -> DeleteResult:
        operation = _collection_modify.delete_many(
            self,
            filter_spec,
            filter=filter,
            collation=collation,
            hint=hint,
            comment=comment,
            let=let,
            session=session,
            extra_kwargs=kwargs,
        )
        result = await receive_write_reply(self, session, operation)
        return DeleteResult(0, acknowledged=False) if result is None else result

    async def count_documents(
        self,
        filter_spec: Filter | object = _FILTER_UNSET,
        *,
        filter: Filter | object = _FILTER_UNSET,
        collation: CollationDocument | None = None,
        hint: HintSpec | None = None,
        comment: object | None = None,
        max_time_ms: int | None = None,
        skip: int = 0,
        limit: int | None = None,
        let: dict[str, object] | None = None,
        session: ClientSession | None = None,
        **kwargs: object,
    ) -> int:
        return await _collection_reads.count_documents(
            self,
            filter_spec,
            filter=filter,
            collation=collation,
            hint=hint,
            comment=comment,
            max_time_ms=max_time_ms,
            skip=skip,
            limit=limit,
            let=let,
            session=session,
            extra_kwargs=kwargs,
        )

    async def estimated_document_count(
        self,
        *,
        comment: object | None = None,
        max_time_ms: int | None = None,
        session: ClientSession | None = None,
    ) -> int:
        return await _collection_reads.estimated_document_count(
            self,
            comment=comment,
            max_time_ms=max_time_ms,
            session=session,
        )

    async def distinct(
        self,
        key: str,
        filter_spec: Filter | object = _FILTER_UNSET,
        *,
        filter: Filter | object = _FILTER_UNSET,
        collation: CollationDocument | None = None,
        hint: HintSpec | None = None,
        comment: object | None = None,
        max_time_ms: int | None = None,
        session: ClientSession | None = None,
        **kwargs: object,
    ) -> list[object]:
        return await _collection_reads.distinct(
            self,
            key,
            filter_spec,
            filter=filter,
            collation=collation,
            hint=hint,
            comment=comment,
            max_time_ms=max_time_ms,
            session=session,
            extra_kwargs=kwargs,
        )

    async def create_index(
        self,
        keys: object,
        *,
        unique: bool | object = ARG_UNSET,
        name: str | None = None,
        sparse: bool | object = ARG_UNSET,
        background: bool = False,
        hidden: bool | object = ARG_UNSET,
        collation: dict[str, object] | None = None,
        partial_filter_expression: dict[str, object] | None = None,
        expire_after_seconds: int | None = None,
        weights: dict[str, int] | None = None,
        wildcard_projection: dict[str, object] | None = None,
        default_language: str | None = None,
        language_override: str | None = None,
        comment: object | None = None,
        max_time_ms: int | None = None,
        session: ClientSession | None = None,
        **kwargs: object,
    ) -> str:
        options = normalize_public_operation_arguments(
            COLLECTION_CREATE_INDEX_SPEC,
            explicit={
                "unique": unique,
                "name": name,
                "sparse": sparse,
                "background": background,
                "hidden": hidden,
                "collation": collation,
                "weights": weights,
                "comment": comment,
                "session": session,
                "partial_filter_expression": partial_filter_expression
                if partial_filter_expression is not None
                else ARG_UNSET,
                "expire_after_seconds": expire_after_seconds
                if expire_after_seconds is not None
                else ARG_UNSET,
                "wildcard_projection": wildcard_projection
                if wildcard_projection is not None
                else ARG_UNSET,
                "default_language": default_language
                if default_language is not None
                else ARG_UNSET,
                "language_override": language_override
                if language_override is not None
                else ARG_UNSET,
                "max_time_ms": max_time_ms if max_time_ms is not None else ARG_UNSET,
            },
            extra_kwargs=kwargs,
        )
        return await _collection_indexing.create_index(self, keys, **options)

    async def create_indexes(
        self,
        indexes: object,
        *,
        comment: object | None = None,
        max_time_ms: int | None = None,
        session: ClientSession | None = None,
        **kwargs: object,
    ) -> list[str]:
        options = normalize_public_operation_arguments(
            COLLECTION_CREATE_INDEXES_SPEC,
            explicit={
                "max_time_ms": max_time_ms if max_time_ms is not None else ARG_UNSET
            },
            extra_kwargs=kwargs,
        )
        return await _collection_indexing.create_indexes(
            self,
            indexes,
            comment=comment,
            max_time_ms=options.get("max_time_ms"),
            session=session,
        )

    def list_indexes(
        self,
        *,
        comment: object | None = None,
        session: ClientSession | None = None,
    ):
        return _collection_indexing.list_indexes(
            self,
            comment=comment,
            session=session,
        )

    async def index_information(
        self,
        *,
        comment: object | None = None,
        session: ClientSession | None = None,
    ) -> IndexInformation:
        return await _collection_indexing.index_information(
            self,
            comment=comment,
            session=session,
        )

    async def drop_index(
        self,
        index_or_name: str | object,
        *,
        comment: object | None = None,
        session: ClientSession | None = None,
    ) -> None:
        await _collection_indexing.drop_index(
            self,
            index_or_name,
            comment=comment,
            session=session,
        )

    async def drop_indexes(
        self,
        *,
        comment: object | None = None,
        session: ClientSession | None = None,
    ) -> None:
        await _collection_indexing.drop_indexes(
            self,
            comment=comment,
            session=session,
        )

    async def create_search_index(
        self,
        model: object,
        *,
        comment: object | None = None,
        max_time_ms: int | None = None,
        session: ClientSession | None = None,
    ) -> str:
        return await _collection_search_indexes.create_search_index(
            self,
            model,
            comment=comment,
            max_time_ms=max_time_ms,
            session=session,
        )

    async def create_search_indexes(
        self,
        indexes: object,
        *,
        comment: object | None = None,
        max_time_ms: int | None = None,
        session: ClientSession | None = None,
    ) -> list[str]:
        return await _collection_search_indexes.create_search_indexes(
            self,
            indexes,
            comment=comment,
            max_time_ms=max_time_ms,
            session=session,
        )

    def list_search_indexes(
        self,
        name: str | None = None,
        *,
        comment: object | None = None,
        session: ClientSession | None = None,
        **kwargs: object,
    ) -> AsyncSearchIndexCursor:
        normalize_public_operation_arguments(
            COLLECTION_LIST_SEARCH_INDEXES_SPEC,
            explicit={},
            extra_kwargs=kwargs,
            profile=self._pymongo_profile,
        )
        return _collection_search_indexes.list_search_indexes(
            self,
            name=name,
            comment=comment,
            session=session,
        )

    async def update_search_index(
        self,
        name: str,
        definition: Document,
        *,
        comment: object | None = None,
        max_time_ms: int | None = None,
        session: ClientSession | None = None,
    ) -> None:
        await _collection_search_indexes.update_search_index(
            self,
            name,
            definition,
            comment=comment,
            max_time_ms=max_time_ms,
            session=session,
        )

    async def drop_search_index(
        self,
        name: str,
        *,
        comment: object | None = None,
        max_time_ms: int | None = None,
        session: ClientSession | None = None,
    ) -> None:
        await _collection_search_indexes.drop_search_index(
            self,
            name,
            comment=comment,
            max_time_ms=max_time_ms,
            session=session,
        )

    async def drop(self, *, session: ClientSession | None = None) -> None:
        name = _collection_namespace.prepare_drop(self, session=session)
        await self._drop_prepared(name=name, session=session)

    async def _drop_prepared(
        self, *, name: str | None = None, session: ClientSession | None = None,
    ) -> None:
        name = self._collection_name if name is None else name
        self._ensure_session_active(session)
        with self._runtime._engine_change_delivery_scope(session=session):
            await self._engine.drop_collection(
                self._db_name,
                name,
                context=session,
            )
        if self._runtime._engine_spi.capabilities.change_delivery == "none":
            self._publish_change_event(
                operation_type="invalidate",
                document_key={"_id": f"{self._db_name}.{name}"},
                session=session,
            )

    async def rename(
        self,
        new_name: str,
        *,
        session: ClientSession | None = None,
        **kwargs: object,
    ) -> "AsyncCollection":
        source, target, drop_target = _collection_namespace.prepare_rename(
            self, new_name, session=session, **kwargs,
        )
        await self.database._admin._write_commands.execute_rename_namespaces(
            source, target, drop_target=drop_target, session=session,
        )
        new_name = target[1]
        return self._new_collection(
            new_name,
            mongodb_dialect=self._mongodb_dialect,
            mongodb_dialect_resolution=self._mongodb_dialect_resolution,
            pymongo_profile=self._pymongo_profile,
            pymongo_profile_resolution=self._pymongo_profile_resolution,
            write_concern=self._write_concern,
            read_concern=self._read_concern,
            read_preference=self._read_preference,
            codec_options=self._codec_options,
            planning_mode=self._planning_mode,
            change_hub=self._change_hub,
            change_stream_history_size=self._change_stream_history_size,
            change_stream_journal_path=self._change_stream_journal_path,
            change_stream_journal_fsync=self._change_stream_journal_fsync,
            change_stream_journal_max_bytes=self._change_stream_journal_max_bytes,
            now_factory=self._now_factory,
        )

    async def options(
        self, *, session: ClientSession | None = None
    ) -> dict[str, object]:
        self._ensure_session_active(session)
        options = await self._engine.collection_options(
            self._db_name, self._collection_name, context=session
        )
        return materialize_public_value(options)

    def watch(
        self,
        pipeline: object | None = None,
        *,
        max_await_time_ms: int | None = None,
        resume_after: dict[str, object] | None = None,
        start_after: dict[str, object] | None = None,
        start_at_operation_time: int | None = None,
        full_document: str | None = "default",
        session: ClientSession | None = None,
    ) -> AsyncChangeStreamCursor:
        return open_collection_change_stream(
            self,
            pipeline=pipeline,
            max_await_time_ms=max_await_time_ms,
            resume_after=resume_after,
            start_after=start_after,
            start_at_operation_time=start_at_operation_time,
            full_document=full_document,
            session=session,
        )

    def change_stream_state(self) -> dict[str, object]:
        return self._change_hub.state.to_document()

    def change_stream_backend_info(self) -> dict[str, object]:
        return self._change_hub.backend_info.to_document()

    @property
    def name(self) -> str:
        return self._collection_name

    @property
    def full_name(self) -> str:
        return f"{self._db_name}.{self._collection_name}"

    @property
    def database(self):
        from mongoeco.api._async.client import AsyncDatabase

        database = AsyncDatabase(
            self._engine,
            self._db_name,
            mongodb_dialect=self._mongodb_dialect,
            mongodb_dialect_resolution=self._mongodb_dialect_resolution,
            pymongo_profile=self._pymongo_profile,
            pymongo_profile_resolution=self._pymongo_profile_resolution,
            write_concern=self._write_concern,
            read_concern=self._read_concern,
            read_preference=self._read_preference,
            codec_options=self._codec_options,
            change_hub=self._change_hub,
            change_stream_history_size=self._change_stream_history_size,
            change_stream_journal_path=self._change_stream_journal_path,
            change_stream_journal_fsync=self._change_stream_journal_fsync,
            change_stream_journal_max_bytes=self._change_stream_journal_max_bytes,
            now_factory=self._now_factory,
        )
        database._client = self._client
        database._validated_engine_spi = getattr(
            self,
            "_validated_engine_spi",
            None,
        )
        return database

    @property
    def mongodb_dialect(self) -> MongoDialect:
        return self._mongodb_dialect

    @property
    def mongodb_dialect_resolution(self) -> MongoDialectResolution:
        return self._mongodb_dialect_resolution

    @property
    def pymongo_profile(self) -> PyMongoProfile:
        return self._pymongo_profile

    @property
    def pymongo_profile_resolution(self) -> PyMongoProfileResolution:
        return self._pymongo_profile_resolution

    @property
    def write_concern(self) -> WriteConcern:
        return self._write_concern

    @property
    def read_concern(self) -> ReadConcern:
        return self._read_concern

    @property
    def read_preference(self) -> ReadPreference:
        return self._read_preference

    @property
    def codec_options(self) -> CodecOptions:
        return self._codec_options

    @property
    def change_stream_history_size(self) -> int | None:
        return self._change_stream_history_size

    @property
    def change_stream_journal_path(self) -> str | None:
        return self._change_stream_journal_path

    @property
    def change_stream_journal_fsync(self) -> bool:
        return self._change_stream_journal_fsync

    @property
    def change_stream_journal_max_bytes(self) -> int | None:
        return self._change_stream_journal_max_bytes
