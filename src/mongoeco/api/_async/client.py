from __future__ import annotations

import asyncio
import inspect

from collections.abc import Callable
from datetime import datetime
from typing import TYPE_CHECKING

from mongoeco._async_lifecycle import finish_cleanup
from mongoeco.api._change_delivery import change_delivery_scope, prepare_change_watch
from mongoeco.api._async._collection_watch import lookup_change_document
from mongoeco.api._async.aggregation_cursor import AsyncAggregationCursor  # noqa: TC001
from mongoeco.api._async.collection import AsyncCollection
from mongoeco.api._async.database_admin import AsyncDatabaseAdminService
from mongoeco.api._async.database_commands import build_info_document
from mongoeco.api.argument_validation import validate_batch_size
from mongoeco.api.bson_input import encode_bson_request
from mongoeco.api.public_api import ARG_UNSET
from mongoeco.change_streams import (
    AsyncChangeStreamCursor,
    ChangeStreamHub,
    ChangeStreamScope,
)
from mongoeco.compat import (
    MongoDialect,
    MongoDialectResolution,
    PyMongoProfile,
    PyMongoProfileResolution,
    resolve_mongodb_dialect_resolution,
    resolve_pymongo_profile_resolution,
)
from mongoeco.core.bson_scalars import normalize_utc_bson_datetime, utc_bson_now
from mongoeco.core._public_materialization import materialize_public_document
from mongoeco.core.error_documents import command_errors
from mongoeco.core.expression_context import ExpressionExecutionContext
from mongoeco.driver import (
    AsyncCommandTransport,
    AuthPolicy,
    ConcernPolicy,
    DriverRuntime,
    MongoUri,
    PreparedRequestExecution,
    RequestExecutionPlan,
    RequestExecutionResult,
    RetryPolicy,
    SelectionPolicy,
    SrvResolution,
    TimeoutPolicy,
    TlsPolicy,
    TopologyDescription,
    sdam_capabilities_info,
)
from mongoeco.driver.monitoring import (  # noqa: TC001 - public annotations are introspectable
    DriverMonitor,
)
from mongoeco.engines.adapter import EngineSpiAdapter
from mongoeco.engines.base import (  # noqa: TC001 - public annotations are introspectable
    AsyncStorageEngine,
)
from mongoeco.engines.capabilities import resolve_engine_capabilities
from mongoeco.errors import InvalidOperation
from mongoeco.core.aggregation import Pipeline  # noqa: TC001 - public annotations
from mongoeco.session import ClientSession
from mongoeco.types import (
    BuildInfoDocument,
    CodecOptions,
    CollectionValidationDocument,
    Filter,
    ReadConcern,
    ReadPreference,
    TransactionOptions,
    WriteConcern,
    normalize_codec_options,
    normalize_read_concern,
    normalize_read_preference,
    normalize_transaction_options,
    normalize_write_concern,
)


if TYPE_CHECKING:
    from mongoeco.driver.transports import WireProtocolCommandTransport


type NowFactory = Callable[[], datetime]


def _materialize_change_document(
    document: dict[str, object],
    codec_options: CodecOptions,
) -> dict[str, object]:
    materialized = materialize_public_document(
        document,
        codec_options=codec_options,
    )
    if not isinstance(materialized, dict):
        raise TypeError(
            "codec_options.document_class must produce dict-compatible documents"
        )
    return materialized


def _validate_now_factory(now_factory: NowFactory | None) -> None:
    if now_factory is None:
        return
    if not callable(now_factory):
        raise TypeError("now_factory must be callable")
    normalize_utc_bson_datetime(now_factory())


def _resolve_now(now_factory: NowFactory | None) -> datetime:
    return (
        utc_bson_now()
        if now_factory is None
        else normalize_utc_bson_datetime(now_factory())
    )


def _validate_watch_session(session: ClientSession | None) -> None:
    if session is not None:
        raise InvalidOperation("watch does not support explicit sessions")


def _ensure_session_active(session: object | None) -> None:
    if session is not None:
        ensure_active = getattr(session, "ensure_active", None)
        if callable(ensure_active):
            ensure_active()


class AsyncDatabase:
    """Representa una base de datos de MongoDB."""

    def __init__(
        self,
        engine: AsyncStorageEngine,
        db_name: str,
        *,
        mongodb_dialect: MongoDialect | str | None = None,
        mongodb_dialect_resolution: MongoDialectResolution | None = None,
        pymongo_profile: PyMongoProfile | str | None = None,
        pymongo_profile_resolution: PyMongoProfileResolution | None = None,
        write_concern: WriteConcern | None = None,
        read_concern: ReadConcern | None = None,
        read_preference: ReadPreference | None = None,
        codec_options: CodecOptions | None = None,
        change_hub: ChangeStreamHub | None = None,
        change_stream_history_size: int | None = 10_000,
        change_stream_journal_path: str | None = None,
        change_stream_journal_fsync: bool = False,
        change_stream_journal_max_bytes: int | None = 1_048_576,
        now_factory: NowFactory | None = None,
    ):
        self._client = None
        self._engine = engine
        self._now_factory = now_factory
        self._db_name = db_name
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
        self._change_stream_history_size = change_stream_history_size
        self._change_stream_journal_path = change_stream_journal_path
        self._change_stream_journal_fsync = change_stream_journal_fsync
        self._change_stream_journal_max_bytes = change_stream_journal_max_bytes
        self._change_hub = (
            ChangeStreamHub(
                max_retained_events=change_stream_history_size,
                journal_path=change_stream_journal_path,
                journal_fsync=change_stream_journal_fsync,
                journal_max_log_bytes=change_stream_journal_max_bytes,
            )
            if change_hub is None
            else change_hub
        )
        self._admin = AsyncDatabaseAdminService(self)
        self._validated_engine_spi = None

    def _new_execution_context(self):
        return ExpressionExecutionContext(now=_resolve_now(self._now_factory))

    @property
    def now_factory(self) -> NowFactory | None:
        """Factory de reloj heredada del cliente que creó esta base de datos."""
        return self._now_factory

    @property
    def client(self):
        """Return the client which owns this database handle."""
        return self._client

    def __getattr__(self, name: str) -> AsyncCollection:
        return self.get_collection(name)

    def __getitem__(self, name: str) -> AsyncCollection:
        return self.get_collection(name)

    def get_collection(
        self,
        name: str,
        *,
        write_concern: WriteConcern | None = None,
        read_concern: ReadConcern | None = None,
        read_preference: ReadPreference | None = None,
        codec_options: CodecOptions | None = None,
    ) -> AsyncCollection:
        collection_kwargs = {
            "mongodb_dialect": self._mongodb_dialect,
            "mongodb_dialect_resolution": self._mongodb_dialect_resolution,
            "pymongo_profile": self._pymongo_profile,
            "pymongo_profile_resolution": self._pymongo_profile_resolution,
            "write_concern": (
                self._write_concern if write_concern is None else write_concern
            ),
            "read_concern": (
                self._read_concern if read_concern is None else read_concern
            ),
            "read_preference": (
                self._read_preference if read_preference is None else read_preference
            ),
            "codec_options": (
                self._codec_options if codec_options is None else codec_options
            ),
            "change_hub": self._change_hub,
            "change_stream_history_size": self._change_stream_history_size,
            "change_stream_journal_path": self._change_stream_journal_path,
            "change_stream_journal_fsync": self._change_stream_journal_fsync,
            "change_stream_journal_max_bytes": (self._change_stream_journal_max_bytes),
            "now_factory": self._now_factory,
        }
        if self._validated_engine_spi is None:
            collection = AsyncCollection(
                self._engine,
                self._db_name,
                name,
                **collection_kwargs,
            )
        else:
            collection = AsyncCollection._from_validated_engine(
                self._validated_engine_spi,
                self._engine,
                self._db_name,
                name,
                **collection_kwargs,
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
    ) -> "AsyncDatabase":
        database = type(self)(
            self._engine,
            self._db_name,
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
            change_hub=self._change_hub,
            change_stream_history_size=self._change_stream_history_size,
            change_stream_journal_path=self._change_stream_journal_path,
            change_stream_journal_fsync=self._change_stream_journal_fsync,
            change_stream_journal_max_bytes=self._change_stream_journal_max_bytes,
            now_factory=self._now_factory,
        )
        database._validated_engine_spi = self._validated_engine_spi
        database._client = self._client
        return database

    async def list_collection_names(
        self,
        filter_spec: Filter | object = ARG_UNSET,
        *,
        filter: Filter | object = ARG_UNSET,
        session: ClientSession | None = None,
        **kwargs: object,
    ) -> list[str]:
        return await self._admin.list_collection_names(
            filter_spec,
            filter=filter,
            session=session,
            **kwargs,
        )

    def list_collections(
        self,
        filter_spec: Filter | object = ARG_UNSET,
        *,
        filter: Filter | object = ARG_UNSET,
        session: ClientSession | None = None,
        **kwargs: object,
    ):
        return self._admin.list_collections(
            filter_spec,
            filter=filter,
            session=session,
            **kwargs,
        )

    async def create_collection(
        self,
        name: str,
        *,
        session: ClientSession | None = None,
        **options: object,
    ) -> AsyncCollection:
        return await self._admin.create_collection(name, session=session, **options)

    async def drop_collection(
        self,
        name: str,
        *,
        session: ClientSession | None = None,
    ) -> None:
        await self._admin.drop_collection(name, session=session)

    async def _drop_database(self, *, session=None):
        _ensure_session_active(session)
        adapter = self._validated_engine_spi
        if adapter is None:
            adapter = self._validated_engine_spi = EngineSpiAdapter(self._engine)
        with change_delivery_scope(adapter, self._change_hub, session=session):
            fast_drop = getattr(self._engine, "drop_database", None)
            if callable(fast_drop):
                await fast_drop(self._db_name, context=session)
                return
            while True:
                names = await self._engine.list_collections(
                    self._db_name, context=session
                )
                if not names:
                    return
                for name in names:
                    await self.drop_collection(name, session=session)

    async def validate_collection(
        self,
        name_or_collection: object,
        *,
        scandata: bool = False,
        full: bool = False,
        background: bool | None = None,
        session: ClientSession | None = None,
        comment: object | None = None,
    ) -> CollectionValidationDocument:
        return await self._admin.validate_collection(
            name_or_collection,
            scandata=scandata,
            full=full,
            background=background,
            session=session,
            comment=comment,
        )

    @command_errors
    async def aggregate(
        self,
        pipeline: Pipeline,
        session: ClientSession | None = None,
        **options: object,
    ) -> AsyncAggregationCursor:
        """Open a collectionless aggregation cursor over a $documents source."""
        if not isinstance(pipeline, list):
            message = "pipeline must be a list"
            raise TypeError(message)
        unsupported = options.keys() - {
            "batchSize",
            "cursor",
            "collation",
            "hint",
            "comment",
            "maxTimeMS",
            "allowDiskUse",
            "let",
        }
        if unsupported:
            message = f"Unknown database aggregate option: {min(unsupported)}"
            raise TypeError(message)
        batch_size = options.pop("batchSize", None)
        cursor_options = options.pop("cursor", {})
        if batch_size is not None:
            validate_batch_size(batch_size)
            if isinstance(cursor_options, dict):
                cursor_options = {**cursor_options, "batchSize": batch_size}
        spec = encode_bson_request(
            {"aggregate": 1, "pipeline": pipeline, "cursor": cursor_options, **options},
            codec_options=self._codec_options,
        )
        return await self._admin._commands.open_aggregate_cursor(
            spec, session=session, batch_size=batch_size
        )

    async def command(
        self,
        command: object,
        value: object = 1,
        *,
        session: ClientSession | None = None,
        **kwargs: object,
    ) -> dict[str, object]:
        return await self._admin.command(
            command, value=value, session=session, **kwargs
        )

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
        _validate_watch_session(session)
        prepare_change_watch(
            self._validated_engine_spi or EngineSpiAdapter(self._engine),
            self._change_hub,
        )
        return AsyncChangeStreamCursor(
            self._change_hub,
            scope=ChangeStreamScope(db_name=self._db_name),
            lookup_full_document=lambda event: lookup_change_document(
                self.get_collection(event.coll_name), event
            ),
            dialect=self._mongodb_dialect,
            execution_context=self._new_execution_context(),
            pipeline=pipeline,
            max_await_time_ms=max_await_time_ms,
            resume_after=resume_after,
            start_after=start_after,
            start_at_operation_time=start_at_operation_time,
            full_document=full_document,
            materialize_document=lambda document: _materialize_change_document(
                document, self._codec_options
            ),
        )

    def change_stream_state(self) -> dict[str, object]:
        return self._change_hub.state.to_document()

    def change_stream_backend_info(self) -> dict[str, object]:
        return self._change_hub.backend_info.to_document()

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
    def name(self) -> str:
        return self._db_name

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


class AsyncMongoClient:
    """Cliente principal para mongoeco."""

    def __init__(
        self,
        engine: AsyncStorageEngine | None = None,
        *,
        uri: str | None = None,
        srv_host_validator: Callable[[str], bool] | None = None,
        mongodb_dialect: MongoDialect | str | None = None,
        pymongo_profile: PyMongoProfile | str | None = None,
        write_concern: WriteConcern | None = None,
        read_concern: ReadConcern | None = None,
        read_preference: ReadPreference | None = None,
        codec_options: CodecOptions | None = None,
        transaction_options: TransactionOptions | None = None,
        change_stream_history_size: int | None = 10_000,
        change_stream_journal_path: str | None = None,
        change_stream_journal_fsync: bool = False,
        change_stream_journal_max_bytes: int | None = 1_048_576,
        now_factory: NowFactory | None = None,
    ):
        self._engine = engine or self._create_default_engine()
        self._validated_engine_spi = EngineSpiAdapter(self._engine)
        _validate_now_factory(now_factory)
        if (
            now_factory is not None
            and not resolve_engine_capabilities(self._engine).injected_clock
        ):
            raise ValueError(
                "now_factory requires an engine that supports injected clocks"
            )
        self._now_factory = now_factory
        self._mongodb_dialect_resolution = resolve_mongodb_dialect_resolution(
            mongodb_dialect
        )
        self._mongodb_dialect = self._mongodb_dialect_resolution.resolved_dialect
        self._pymongo_profile_resolution = resolve_pymongo_profile_resolution(
            pymongo_profile
        )
        self._pymongo_profile = self._pymongo_profile_resolution.resolved_profile
        self._write_concern = normalize_write_concern(write_concern)
        self._read_concern = normalize_read_concern(read_concern)
        self._read_preference = normalize_read_preference(read_preference)
        self._codec_options = normalize_codec_options(codec_options)
        self._transaction_options = normalize_transaction_options(transaction_options)
        self._driver_runtime = DriverRuntime(
            uri=uri,
            srv_host_validator=srv_host_validator,
            pymongo_profile=self._pymongo_profile,
            write_concern=self._write_concern,
            read_concern=self._read_concern,
            read_preference=self._read_preference,
        )
        self._write_concern = self._driver_runtime.concern_policy.write_concern
        self._read_concern = self._driver_runtime.concern_policy.read_concern
        self._read_preference = self._driver_runtime.concern_policy.read_preference
        self._change_stream_history_size = change_stream_history_size
        self._change_stream_journal_path = change_stream_journal_path
        self._change_stream_journal_fsync = change_stream_journal_fsync
        self._change_stream_journal_max_bytes = change_stream_journal_max_bytes
        self._change_hub = ChangeStreamHub(
            max_retained_events=change_stream_history_size,
            journal_path=change_stream_journal_path,
            journal_fsync=change_stream_journal_fsync,
            journal_max_log_bytes=change_stream_journal_max_bytes,
        )
        self._sessions: dict[str, ClientSession] = {}
        self._connection_lock = asyncio.Lock()
        self._connected = False
        self._closing = False
        self._closed = False
        self._close_task: asyncio.Task[None] | None = None

    @staticmethod
    def _create_default_engine() -> AsyncStorageEngine:
        from mongoeco.engines.memory import MemoryEngine

        return MemoryEngine()

    def _ensure_open(self) -> None:
        if self._closed or self._closing:
            message = "El cliente asincrono ya esta cerrado"
            raise InvalidOperation(message)

    async def _acquire_engine(self) -> None:
        await self._engine.connect()
        self._change_hub._client_connected()
        self._connected = True

    async def _release_engine(self) -> None:
        if self._connected:
            try:
                await self._engine.disconnect()
            finally:
                self._change_hub._client_disconnected()
                self._connected = False

    async def __aenter__(self):
        async with self._connection_lock:
            self._ensure_open()
            if not self._connected:
                try:
                    # A submitted SQLite connect can acquire a physical lease
                    # after cancellation. Wait for its outcome before releasing it.
                    await finish_cleanup(self._acquire_engine())
                except asyncio.CancelledError:
                    await finish_cleanup(self._release_engine())
                    raise
                self._ensure_open()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        del exc_type, exc_val, exc_tb
        await self.close()

    async def _close_resources(
        self,
        requesting_task: asyncio.Task[object] | None,
    ) -> None:
        errors: list[Exception] = []
        try:
            self._change_hub.close()
            for session in tuple(self._sessions.values()):
                try:
                    session.close()
                except Exception as error:
                    errors.append(error)
            self._sessions.clear()
            try:
                await self._driver_runtime.stop_topology_monitoring(
                    requesting_task=requesting_task,
                )
            except Exception as error:
                errors.append(error)
            try:
                await self._driver_runtime.clear_connections_async()
            except Exception as error:
                errors.append(error)
            async with self._connection_lock:
                try:
                    await self._release_engine()
                except Exception as error:
                    errors.append(error)
        finally:
            self._closing = False
            self._closed = True
        if errors:
            message = "errors while closing AsyncMongoClient"
            raise ExceptionGroup(message, errors)

    async def close(self) -> None:
        close_task = self._close_task
        if close_task is None:
            if self._closed:
                return
            # Publish the state transition before scheduling cleanup so a
            # concurrent operation cannot slip between close() and its task.
            self._closing = True
            try:
                close_task = asyncio.create_task(
                    self._close_resources(asyncio.current_task()),
                    name="mongoeco-async-client-close",
                )
            except BaseException:
                self._closing = False
                raise
            self._close_task = close_task
        # Cancellation belongs to the caller, not to shared client cleanup.
        # Every concurrent close waits for the same terminal transition.
        await asyncio.shield(close_task)

    @property
    def now_factory(self) -> NowFactory | None:
        return self._now_factory

    def _resolve_now(self) -> datetime:
        return _resolve_now(self._now_factory)

    def __getattr__(self, name: str) -> AsyncDatabase:
        return self.get_database(name)

    def __getitem__(self, name: str) -> AsyncDatabase:
        return self.get_database(name)

    def with_options(
        self,
        *,
        write_concern: WriteConcern | None = None,
        read_concern: ReadConcern | None = None,
        read_preference: ReadPreference | None = None,
        codec_options: CodecOptions | None = None,
        transaction_options: TransactionOptions | None = None,
    ) -> "AsyncMongoClient":
        view = type(self)(
            self._engine,
            uri=self.client_uri.original,
            mongodb_dialect=self._mongodb_dialect,
            pymongo_profile=self._pymongo_profile,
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
            transaction_options=(
                self._transaction_options
                if transaction_options is None
                else transaction_options
            ),
            change_stream_history_size=self._change_stream_history_size,
            change_stream_journal_fsync=self._change_stream_journal_fsync,
            change_stream_journal_max_bytes=self._change_stream_journal_max_bytes,
            now_factory=self._now_factory,
        )
        view._inherit_change_history(self)
        return view

    def _inherit_change_history(self, parent: AsyncMongoClient) -> None:
        self._change_stream_journal_path = parent._change_stream_journal_path
        self._change_hub = parent._change_hub._client_view()

    def get_database(
        self,
        name: str,
        *,
        write_concern: WriteConcern | None = None,
        read_concern: ReadConcern | None = None,
        read_preference: ReadPreference | None = None,
        codec_options: CodecOptions | None = None,
    ) -> AsyncDatabase:
        database = AsyncDatabase(
            self._engine,
            name,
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
            change_hub=self._change_hub,
            change_stream_history_size=self._change_stream_history_size,
            change_stream_journal_path=self._change_stream_journal_path,
            change_stream_journal_fsync=self._change_stream_journal_fsync,
            change_stream_journal_max_bytes=self._change_stream_journal_max_bytes,
            now_factory=self._now_factory,
        )
        database._validated_engine_spi = self._validated_engine_spi
        database._client = self
        return database

    def get_default_database(
        self,
        default: str | None = None,
        *,
        write_concern: WriteConcern | None = None,
        read_concern: ReadConcern | None = None,
        read_preference: ReadPreference | None = None,
        codec_options: CodecOptions | None = None,
    ) -> AsyncDatabase:
        name = self.client_uri.default_database or default
        if not isinstance(name, str) or not name:
            raise InvalidOperation("No default database name defined or provided")
        return self.get_database(
            name,
            write_concern=write_concern,
            read_concern=read_concern,
            read_preference=read_preference,
            codec_options=codec_options,
        )

    def start_session(
        self,
        *,
        default_transaction_options: TransactionOptions | None = None,
        causal_consistency: bool = True,
    ) -> ClientSession:
        self._ensure_open()
        self._sessions = {
            session_id: active
            for session_id, active in self._sessions.items()
            if active.active
        }
        session = ClientSession(
            default_transaction_options=(
                self._transaction_options
                if default_transaction_options is None
                else normalize_transaction_options(default_transaction_options)
            ),
            causal_consistency=causal_consistency,
        )
        self._engine.create_session_state(session)
        self._sessions[session.session_id] = session
        return session

    async def with_transaction(
        self,
        callback,
        *args,
        read_concern: ReadConcern | None = None,
        write_concern: WriteConcern | None = None,
        read_preference: ReadPreference | None = None,
        max_commit_time_ms: int | None = None,
        default_transaction_options: TransactionOptions | None = None,
        causal_consistency: bool = True,
        **kwargs: object,
    ) -> object:
        session = self.start_session(
            default_transaction_options=default_transaction_options,
            causal_consistency=causal_consistency,
        )
        try:
            result = session.with_transaction(
                callback,
                *args,
                read_concern=read_concern,
                write_concern=write_concern,
                read_preference=read_preference,
                max_commit_time_ms=max_commit_time_ms,
                **kwargs,
            )
            if inspect.isawaitable(result):
                return await result
            return result
        finally:
            session.close()

    async def list_database_names(
        self,
        *,
        session: ClientSession | None = None,
    ) -> list[str]:
        _ensure_session_active(session)
        return await self._engine.list_databases(context=session)

    async def drop_database(
        self,
        name: str,
        *,
        session: ClientSession | None = None,
    ) -> None:
        await self.get_database(name)._drop_database(session=session)

    async def server_info(self) -> BuildInfoDocument:
        return build_info_document(self._mongodb_dialect)

    def plan_command_request(
        self,
        database: str,
        command_name: str,
        payload: dict[str, object],
        *,
        session: ClientSession | None = None,
        read_only: bool = False,
    ) -> RequestExecutionPlan:
        return self._driver_runtime.plan_command_request(
            database,
            command_name,
            payload,
            session=session,
            read_only=read_only,
        )

    async def prepare_command_request_execution(
        self,
        database: str,
        command_name: str,
        payload: dict[str, object],
        *,
        session: ClientSession | None = None,
        read_only: bool = False,
    ) -> PreparedRequestExecution:
        plan = self.plan_command_request(
            database,
            command_name,
            payload,
            session=session,
            read_only=read_only,
        )
        return await self._driver_runtime.prepare_request_execution(plan)

    async def complete_command_request_execution(
        self, execution: PreparedRequestExecution
    ) -> None:
        await self._driver_runtime.complete_request_execution(execution)

    async def execute_driver_command(
        self,
        database: str,
        command_name: str,
        payload: dict[str, object],
        *,
        session: ClientSession | None = None,
        read_only: bool = False,
        transport: AsyncCommandTransport | None = None,
    ) -> RequestExecutionResult:
        from mongoeco.driver.transports import LocalCommandTransport

        plan = self.plan_command_request(
            database,
            command_name,
            payload,
            session=session,
            read_only=read_only,
        )
        return await self._driver_runtime.execute_request(
            plan,
            LocalCommandTransport(self) if transport is None else transport,
        )

    async def execute_network_command(
        self,
        database: str,
        command_name: str,
        payload: dict[str, object],
        *,
        session: ClientSession | None = None,
        read_only: bool = False,
        transport: WireProtocolCommandTransport | None = None,
    ) -> RequestExecutionResult:
        plan = self.plan_command_request(
            database,
            command_name,
            payload,
            session=session,
            read_only=read_only,
        )
        return await self._driver_runtime.execute_request(
            plan,
            self._driver_runtime.create_network_transport()
            if transport is None
            else transport,
        )

    async def refresh_topology(
        self, *, transport: WireProtocolCommandTransport | None = None
    ) -> TopologyDescription:
        return await self._driver_runtime.refresh_topology(transport=transport)

    async def start_topology_monitoring(
        self,
        *,
        transport: WireProtocolCommandTransport | None = None,
    ) -> None:
        await self._driver_runtime.start_topology_monitoring(transport=transport)

    async def stop_topology_monitoring(self) -> None:
        await self._driver_runtime.stop_topology_monitoring()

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
        _validate_watch_session(session)
        prepare_change_watch(
            self._validated_engine_spi or EngineSpiAdapter(self._engine),
            self._change_hub,
        )
        return AsyncChangeStreamCursor(
            self._change_hub,
            scope=ChangeStreamScope(),
            lookup_full_document=lambda event: lookup_change_document(
                self.get_database(event.db_name).get_collection(event.coll_name), event
            ),
            dialect=self._mongodb_dialect,
            execution_context=ExpressionExecutionContext(now=self._resolve_now()),
            pipeline=pipeline,
            max_await_time_ms=max_await_time_ms,
            resume_after=resume_after,
            start_after=start_after,
            start_at_operation_time=start_at_operation_time,
            full_document=full_document,
            materialize_document=lambda document: _materialize_change_document(
                document, self._codec_options
            ),
        )

    def change_stream_state(self) -> dict[str, object]:
        return self._change_hub.state.to_document()

    def change_stream_backend_info(self) -> dict[str, object]:
        return self._change_hub.backend_info.to_document()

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
    def transaction_options(self) -> TransactionOptions:
        return self._transaction_options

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

    @property
    def client_uri(self) -> MongoUri:
        return self._driver_runtime.uri

    @property
    def topology_description(self) -> TopologyDescription:
        return self._driver_runtime.topology

    def sdam_capabilities(self) -> dict[str, object]:
        return sdam_capabilities_info().to_document()

    @property
    def effective_client_uri(self) -> MongoUri:
        return self._driver_runtime.effective_uri

    @property
    def timeout_policy(self) -> TimeoutPolicy:
        return self._driver_runtime.timeout_policy

    @property
    def retry_policy(self) -> RetryPolicy:
        return self._driver_runtime.retry_policy

    @property
    def selection_policy(self) -> SelectionPolicy:
        return self._driver_runtime.selection_policy

    @property
    def concern_policy(self) -> ConcernPolicy:
        return self._driver_runtime.concern_policy

    @property
    def auth_policy(self) -> AuthPolicy:
        return self._driver_runtime.auth_policy

    @property
    def tls_policy(self) -> TlsPolicy:
        return self._driver_runtime.tls_policy

    @property
    def srv_resolution(self) -> SrvResolution | None:
        return self._driver_runtime.srv_resolution

    @property
    def driver_runtime(self) -> DriverRuntime:
        return self._driver_runtime

    @property
    def driver_monitor(self) -> DriverMonitor:
        return self._driver_runtime.monitor

    @property
    def network_transport(self) -> WireProtocolCommandTransport:
        return self._driver_runtime.create_network_transport()
