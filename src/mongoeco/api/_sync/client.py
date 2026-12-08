from __future__ import annotations

import asyncio
import inspect
import queue
import sys
import threading

from collections.abc import Callable
from datetime import datetime
from typing import TYPE_CHECKING

from mongoeco.api._async.client import AsyncMongoClient
from mongoeco.api._sync._finalization import finalize_best_effort
from mongoeco.api._sync.aggregation_cursor import AggregationCursor  # noqa: TC001
from mongoeco.api._sync.collection import Collection
from mongoeco.api._sync.database_admin import DatabaseAdminService
from mongoeco.api._sync.listing_cursor import (  # noqa: TC001 - runtime get_type_hints contract
    ListingCursor,
)
from mongoeco.api.public_api import (
    ARG_UNSET,
    DATABASE_LIST_COLLECTION_NAMES_SPEC,
    DATABASE_LIST_COLLECTIONS_SPEC,
    normalize_public_operation_arguments,
)
from mongoeco.change_streams import ChangeStreamCursor
from mongoeco.compat import (  # noqa: TC001 - public annotations are introspectable
    MongoDialect,
    MongoDialectResolution,
    PyMongoProfile,
    PyMongoProfileResolution,
)
from mongoeco.driver import (  # noqa: TC001 - public annotations are introspectable
    AsyncCommandTransport,
    RequestExecutionResult,
    TopologyDescription,
)
from mongoeco.driver.monitoring import (  # noqa: TC001 - public annotations are introspectable
    DriverMonitor,
)
from mongoeco.engines.base import (  # noqa: TC001 - public annotations are introspectable
    AsyncStorageEngine,
)
from mongoeco.errors import (
    ExecutionTimeout,
    InvalidOperation,
    ServerSelectionTimeoutError,
)
from mongoeco.core.aggregation import Pipeline  # noqa: TC001 - public annotations
from mongoeco.session import (
    ClientSession,  # noqa: TC001 - runtime get_type_hints contract
)
from mongoeco.types import (  # noqa: TC001 - public annotations are introspectable
    BuildInfoDocument,
    CodecOptions,
    CollectionValidationDocument,
    Filter,
    ReadConcern,
    ReadPreference,
    TransactionOptions,
    WriteConcern,
)


if TYPE_CHECKING:
    from mongoeco.driver.transports import WireProtocolCommandTransport

_FILTER_UNSET = ARG_UNSET


class _SyncRunner:
    """Ejecuta la API async en un loop dedicado y estable."""

    def __init__(self):
        self._runner = self._new_asyncio_runner()
        self._closed = False
        self._closing = False
        self._state_condition = threading.Condition()
        self._active_runs = 0
        # A failed open drains and closes its loop inside the current operation.
        self._runner_lock = threading.RLock()
        self._runner_owner_thread_id: int | None = None
        # GC finalizers may reenter defer() while helper state is inspected.
        self._helper_lock = threading.RLock()
        # SimpleQueue.put() is reentrant in CPython and is safe from __del__.
        self._helper_queue: queue.SimpleQueue[object] = queue.SimpleQueue()
        self._helper_thread: threading.Thread | None = None
        self._deferred_helper_close = False
        self._draining_helper = False

    @staticmethod
    def _new_asyncio_runner() -> asyncio.Runner:
        # A private loop avoids installing a thread-local global event loop;
        # the runner may legitimately execute from the helper thread.
        return asyncio.Runner(
            debug=False,
            loop_factory=asyncio.new_event_loop,
        )

    def _run_direct(self, awaitable, *, opening_connection: bool = False):
        try:
            with self._runner_lock:
                self._runner_owner_thread_id = threading.get_ident()
                try:
                    return self._runner.run(awaitable)
                except BaseException:
                    if opening_connection:
                        # A failed __enter__ has no matching __exit__. Release the
                        # loop before the exception can retain it until cyclic GC.
                        # Queued retries use a fresh loop under the same runner lock.
                        try:
                            self._close_runner_resources()
                        finally:
                            self._runner = self._new_asyncio_runner()
                    raise
                finally:
                    self._runner_owner_thread_id = None
        except ExecutionTimeout as exc:
            raise ExecutionTimeout(
                f"sync operation timed out: {exc}",
                code=exc.code,
                details=exc.details,
                error_labels=exc.error_labels,
            ) from exc
        except ServerSelectionTimeoutError as exc:
            raise ServerSelectionTimeoutError(f"sync server selection timed out: {exc}") from exc

    def _run_inline_direct(self, awaitable):
        try:
            with self._runner_lock:
                self._runner_owner_thread_id = threading.get_ident()
                try:
                    try:
                        awaitable.send(None)
                    except StopIteration as exc:
                        return exc.value
                finally:
                    self._runner_owner_thread_id = None
        except ExecutionTimeout as exc:
            raise ExecutionTimeout(
                f"sync operation timed out: {exc}",
                code=exc.code,
                details=exc.details,
                error_labels=exc.error_labels,
            ) from exc
        except ServerSelectionTimeoutError as exc:
            raise ServerSelectionTimeoutError(f"sync server selection timed out: {exc}") from exc
        close = getattr(awaitable, "close", None)
        if callable(close):
            close()
        raise InvalidOperation("sync inline operation suspended unexpectedly")

    @staticmethod
    def _rethrow_helper_error(outcome: dict[str, object]) -> None:
        error = outcome.get("error")
        if isinstance(error, BaseException):
            raise error

    def _invoke_on_helper_thread(self, operation):
        if threading.current_thread() is self._helper_thread:
            return operation()
        outcome: dict[str, object] = {}
        done = threading.Event()
        self._ensure_helper_thread()
        self._helper_queue.put((operation, outcome, done))
        done.wait()
        self._rethrow_helper_error(outcome)
        return outcome.get("result")

    def _ensure_helper_thread(self) -> None:
        with self._helper_lock:
            while self._helper_thread is not None:
                observed = self._helper_thread
                is_alive = observed.is_alive()
                # A reentrant finalizer may have replaced a dead helper while
                # is_alive() was running. Re-evaluate instead of starting a
                # second worker and overwriting the live reference.
                if self._helper_thread is not observed:
                    continue
                if is_alive:
                    return
                break
            worker = threading.Thread(
                target=self._helper_worker,
                name="mongoeco-sync-runner-helper",
                daemon=True,
            )
            self._helper_thread = worker
            worker.start()

    def _helper_worker(self) -> None:
        while True:
            item = self._helper_queue.get()
            if item is None:
                return
            self._execute_helper_item(*item)
            # Queue.get() can block indefinitely. Release the previous request,
            # including any returned value or exception traceback, before waiting.
            del item

    @staticmethod
    def _execute_helper_item(operation, outcome, done):
        try:
            result = operation()
            if outcome is not None:
                outcome["result"] = result
        except BaseException as exc:  # pragma: no cover - rethrown synchronously below
            if outcome is not None:
                outcome["error"] = exc
        finally:
            if done is not None:
                done.set()

    def defer(self, operation: Callable[[], object]) -> bool:
        """Queue best-effort cleanup without blocking a GC finalizer."""
        # Keep admission, helper creation, and enqueue in one critical section
        # so close() cannot strand work behind its sentinel.
        with self._helper_lock:
            with self._state_condition:
                if self._closed or self._closing:
                    return False
            self._ensure_helper_thread()
            self._helper_queue.put((operation, None, None))
            return True

    def _stop_helper_thread(self) -> None:
        with self._helper_lock:
            helper_thread = self._helper_thread
            if helper_thread is None:
                return
            self._helper_queue.put(None)
        if threading.current_thread() is helper_thread:
            return
        helper_thread.join(timeout=1)
        with self._helper_lock:
            if self._helper_thread is helper_thread:
                self._helper_thread = None

    def _cleanup_pending_tasks(self) -> None:
        if self._closed:
            return
        get_loop = getattr(self._runner, "get_loop", None)
        if not callable(get_loop):
            return
        try:
            loop = get_loop()
        except Exception:
            return
        if loop.is_closed():
            return
        pending = [task for task in asyncio.all_tasks(loop) if not task.done()]
        if not pending:
            return
        for task in pending:
            task.cancel()

        async def _drain_pending() -> None:
            try:
                await asyncio.wait_for(
                    asyncio.gather(*pending, return_exceptions=True),
                    timeout=0.25,
                )
            except TimeoutError:
                pass

        with self._runner_lock:
            self._runner.run(_drain_pending())
        shutdown_asyncgens = getattr(loop, "shutdown_asyncgens", None)
        if callable(shutdown_asyncgens):

            async def _shutdown_async_generators() -> None:
                shutdown = shutdown_asyncgens()
                try:
                    await asyncio.wait_for(shutdown, timeout=0.25)
                except TimeoutError:
                    close = getattr(shutdown, "close", None)
                    if callable(close):
                        close()

            with self._runner_lock:
                self._runner.run(_shutdown_async_generators())

    @staticmethod
    def _dispose_rejected_awaitable(awaitable):
        close = getattr(awaitable, "close", None)
        if callable(close):
            close()

    def run(self, awaitable, *, inline: bool = False, opening_connection: bool = False):
        if self._runner_owner_thread_id == threading.get_ident():
            self._dispose_rejected_awaitable(awaitable)
            message = (
                "sync MongoClient operations cannot be re-entered "
                "from an active callback"
            )
            raise InvalidOperation(message)
        with self._state_condition:
            helper_cleanup = (
                self._draining_helper
                and threading.current_thread() is self._helper_thread
            )
            if self._closed or (self._closing and not helper_cleanup):
                self._dispose_rejected_awaitable(awaitable)
                message = "El cliente sincronico ya esta cerrado"
                raise InvalidOperation(message)
            self._active_runs += 1

        deferred_close = False
        try:
            try:
                asyncio.get_running_loop()
            except RuntimeError:
                if inline:
                    return self._run_inline_direct(awaitable)
                return self._run_direct(
                    awaitable, opening_connection=opening_connection
                )

            return self._invoke_on_helper_thread(
                lambda: self._run_direct(
                    awaitable, opening_connection=opening_connection
                )
            )
        finally:
            with self._state_condition:
                self._active_runs -= 1
                if self._active_runs == 0 and self._deferred_helper_close:
                    self._deferred_helper_close = False
                    deferred_close = True
                self._state_condition.notify_all()
            if deferred_close:
                self.close()

    def _close_runner_resources(self) -> None:
        self._cleanup_pending_tasks()
        get_loop = getattr(self._runner, "get_loop", None)
        if not callable(get_loop):
            close_runner = getattr(self._runner, "close", None)
            if callable(close_runner):
                with self._runner_lock:
                    close_runner()
            return
        try:
            loop = get_loop()
        except Exception:
            return
        if loop.is_closed():
            return
        with self._runner_lock:
            # BaseEventLoop.close() asks the default executor to stop without
            # joining arbitrary user threads. All Mongoeco-owned blocking
            # waits are cancelled explicitly before this point.
            loop.close()

    def close(self) -> None:
        current_thread_owns_runner = (
            self._runner_owner_thread_id == threading.get_ident()
        )
        with self._state_condition:
            if self._closed:
                return
            if current_thread_owns_runner and self._active_runs > 0:
                self._closing = True
                self._deferred_helper_close = True
                self._state_condition.notify_all()
                return
            self._closing = True
            while self._active_runs > 0:
                self._state_condition.wait()
            self._draining_helper = True
        if not self._closed:
            try:
                try:
                    asyncio.get_running_loop()
                    running_loop_active = True
                except RuntimeError:
                    running_loop_active = False

                if running_loop_active:
                    self._invoke_on_helper_thread(self._close_runner_resources)
                    self._stop_helper_thread()
                else:
                    self._stop_helper_thread()
                    self._close_runner_resources()
            finally:
                with self._state_condition:
                    self._closed = True
                    self._closing = False
                    self._draining_helper = False
                    self._state_condition.notify_all()

    def __del__(self):
        def finalize() -> None:
            try:
                self.close()
            except Exception:
                self._closed = True
                self._helper_queue.put(None)

        if sys.is_finalizing():
            self._closed = True
            return
        try:
            accepted = self.defer(finalize)
        except BaseException:
            accepted = False
        if not accepted:
            self._closed = True


class Database:
    """Representa una base de datos de MongoDB."""

    def __init__(
        self,
        client: "MongoClient",
        name: str,
        *,
        write_concern: WriteConcern | None = None,
        read_concern: ReadConcern | None = None,
        read_preference: ReadPreference | None = None,
        codec_options: CodecOptions | None = None,
    ):
        self._client = client
        self._name = name
        self._write_concern = (
            client.write_concern if write_concern is None else write_concern
        )
        self._read_concern = (
            client.read_concern if read_concern is None else read_concern
        )
        self._read_preference = (
            client.read_preference if read_preference is None else read_preference
        )
        self._codec_options = (
            client.codec_options if codec_options is None else codec_options
        )
        self._admin = DatabaseAdminService(self)

    def _async_database(self):
        self._client._ensure_connected()
        return self._client._async_client.get_database(
            self._name,
            write_concern=self._write_concern,
            read_concern=self._read_concern,
            read_preference=self._read_preference,
            codec_options=self._codec_options,
        )

    @property
    def now_factory(self) -> Callable[[], datetime] | None:
        return self._client.now_factory

    @property
    def client(self):
        """Return the client which owns this database handle."""
        return self._client

    def __getattr__(self, name: str) -> Collection:
        return self.get_collection(name)

    def __getitem__(self, name: str) -> Collection:
        return self.get_collection(name)

    def get_collection(
        self,
        name: str,
        *,
        write_concern: WriteConcern | None = None,
        read_concern: ReadConcern | None = None,
        read_preference: ReadPreference | None = None,
        codec_options: CodecOptions | None = None,
    ) -> Collection:
        return Collection(
            self._client,
            self._name,
            name,
            write_concern=self._write_concern if write_concern is None else write_concern,
            read_concern=self._read_concern if read_concern is None else read_concern,
            read_preference=self._read_preference if read_preference is None else read_preference,
            codec_options=self._codec_options if codec_options is None else codec_options,
        )

    def with_options(
        self,
        *,
        write_concern: WriteConcern | None = None,
        read_concern: ReadConcern | None = None,
        read_preference: ReadPreference | None = None,
        codec_options: CodecOptions | None = None,
    ) -> "Database":
        return type(self)(
            self._client,
            self._name,
            write_concern=self._write_concern if write_concern is None else write_concern,
            read_concern=self._read_concern if read_concern is None else read_concern,
            read_preference=self._read_preference if read_preference is None else read_preference,
            codec_options=self._codec_options if codec_options is None else codec_options,
        )

    def list_collection_names(
        self,
        filter_spec: Filter | object = _FILTER_UNSET,
        *,
        filter: Filter | object = _FILTER_UNSET,
        session: ClientSession | None = None,
        **kwargs: object,
    ) -> list[str]:
        options = normalize_public_operation_arguments(
            DATABASE_LIST_COLLECTION_NAMES_SPEC,
            explicit={"filter_spec": filter_spec, "session": session},
            extra_kwargs={"filter": filter, **kwargs},
        )
        return self._admin.list_collection_names(
            options.get("filter_spec", _FILTER_UNSET),
            session=options.get("session"),
            comment=options.get("comment"),
        )

    def list_collections(
        self,
        filter_spec: Filter | object = _FILTER_UNSET,
        *,
        filter: Filter | object = _FILTER_UNSET,
        session: ClientSession | None = None,
        **kwargs: object,
    ) -> ListingCursor:
        options = normalize_public_operation_arguments(
            DATABASE_LIST_COLLECTIONS_SPEC,
            explicit={"filter_spec": filter_spec, "session": session},
            extra_kwargs={"filter": filter, **kwargs},
        )
        return self._admin.list_collections(
            options.get("filter_spec", _FILTER_UNSET),
            session=options.get("session"),
            comment=options.get("comment"),
        )

    def create_collection(
        self,
        name: str,
        *,
        session: ClientSession | None = None,
        **options: object,
    ) -> Collection:
        return self._admin.create_collection(name, session=session, **options)

    def drop_collection(self, name: str, *, session: ClientSession | None = None) -> None:
        self._admin.drop_collection(name, session=session)

    def validate_collection(
        self,
        name_or_collection: object,
        *,
        scandata: bool = False,
        full: bool = False,
        background: bool | None = None,
        session: ClientSession | None = None,
        comment: object | None = None,
    ) -> CollectionValidationDocument:
        return self._admin.validate_collection(
            name_or_collection,
            scandata=scandata,
            full=full,
            background=background,
            session=session,
            comment=comment,
        )

    def aggregate(
        self,
        pipeline: Pipeline,
        session: ClientSession | None = None,
        **options: object,
    ) -> AggregationCursor:
        """Open a collectionless aggregation cursor over a $documents source."""
        cursor = self._client._run(
            self._async_database().aggregate(pipeline, session, **options)
        )
        return AggregationCursor(self._client, cursor)

    def command(
        self,
        command: object,
        value: object = 1,
        *,
        session: ClientSession | None = None,
        **kwargs: object,
    ) -> dict[str, object]:
        return self._admin.command(command, value=value, session=session, **kwargs)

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
    ) -> ChangeStreamCursor:
        return ChangeStreamCursor(
            self._client,
            self._async_database().watch(
                pipeline,
                max_await_time_ms=max_await_time_ms,
                resume_after=resume_after,
                start_after=start_after,
                start_at_operation_time=start_at_operation_time,
                full_document=full_document,
                session=session,
            ),
        )

    def change_stream_state(self) -> dict[str, object]:
        return self._async_database().change_stream_state()

    def change_stream_backend_info(self) -> dict[str, object]:
        return self._async_database().change_stream_backend_info()

    @property
    def mongodb_dialect(self) -> MongoDialect:
        return self._client.mongodb_dialect

    @property
    def mongodb_dialect_resolution(self) -> MongoDialectResolution:
        return self._client.mongodb_dialect_resolution

    @property
    def pymongo_profile(self) -> PyMongoProfile:
        return self._client.pymongo_profile

    @property
    def pymongo_profile_resolution(self) -> PyMongoProfileResolution:
        return self._client.pymongo_profile_resolution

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
        return self._name

    @property
    def change_stream_history_size(self) -> int | None:
        return self._client.change_stream_history_size

    @property
    def change_stream_journal_path(self) -> str | None:
        return self._client.change_stream_journal_path

    @property
    def change_stream_journal_fsync(self) -> bool:
        return self._client.change_stream_journal_fsync

    @property
    def change_stream_journal_max_bytes(self) -> int | None:
        return self._client.change_stream_journal_max_bytes


class MongoClient:
    """Cliente sincronico que adapta la implementacion async."""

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
        now_factory: Callable[[], datetime] | None = None,
    ):
        self._async_client = AsyncMongoClient(
            engine,
            uri=uri,
            srv_host_validator=srv_host_validator,
            mongodb_dialect=mongodb_dialect,
            pymongo_profile=pymongo_profile,
            write_concern=write_concern,
            read_concern=read_concern,
            read_preference=read_preference,
            codec_options=codec_options,
            transaction_options=transaction_options,
            change_stream_history_size=change_stream_history_size,
            change_stream_journal_path=change_stream_journal_path,
            change_stream_journal_fsync=change_stream_journal_fsync,
            change_stream_journal_max_bytes=change_stream_journal_max_bytes,
            now_factory=now_factory,
        )
        self._runner = _SyncRunner()
        self._connected = False
        self._closed = False

    def _run(self, awaitable, *, inline: bool = False):
        return self._runner.run(awaitable, inline=inline)

    def _can_inline_collection_operation(
        self,
        operation_name: str,
        *,
        session: ClientSession | None,
    ) -> bool:
        if session is not None:
            return False
        inline_operations = getattr(
            self._async_client._engine,
            "sync_inline_collection_operations",
            (),
        )
        return operation_name in inline_operations

    def _run_resource(self, awaitable, factory):
        self._run(awaitable)
        return factory()

    def _defer_cleanup(self, operation: Callable[[], object]) -> bool:
        return self._runner.defer(operation)

    def _ensure_close_not_reentrant(self) -> None:
        if self._runner._runner_owner_thread_id == threading.get_ident():
            message = "MongoClient.close() cannot run from an active client callback"
            raise InvalidOperation(message)

    def _ensure_connected(self) -> None:
        if self._closed:
            raise InvalidOperation("El cliente sincronico ya esta cerrado")
        if not self._connected:
            self._runner.run(self._async_client.__aenter__(), opening_connection=True)
            self._connected = True

    def close(self) -> None:
        if self._closed:
            return
        self._ensure_close_not_reentrant()
        self._async_client._change_hub.close()
        try:
            if self._connected:
                self._run(self._async_client.__aexit__(None, None, None))
                self._connected = False
        finally:
            try:
                self._runner.close()
            finally:
                self._closed = True

    def __enter__(self):
        self._ensure_connected()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if self._closed:
            return False
        self._ensure_close_not_reentrant()
        self._async_client._change_hub.close()

        try:
            if self._connected:
                self._run(self._async_client.__aexit__(exc_type, exc_val, exc_tb))
                self._connected = False
        finally:
            try:
                self._runner.close()
            finally:
                self._closed = True
        return False

    def __del__(self):
        finalize_best_effort(self, self.close)

    def __getattr__(self, name: str) -> Database:
        return self.get_database(name)

    def __getitem__(self, name: str) -> Database:
        return self.get_database(name)

    @property
    def now_factory(self) -> Callable[[], datetime] | None:
        return self._async_client.now_factory

    def with_options(
        self,
        *,
        write_concern: WriteConcern | None = None,
        read_concern: ReadConcern | None = None,
        read_preference: ReadPreference | None = None,
        codec_options: CodecOptions | None = None,
        transaction_options: TransactionOptions | None = None,
    ) -> "MongoClient":
        view = type(self)(
            self._async_client._engine,
            uri=self.client_uri.original,
            mongodb_dialect=self.mongodb_dialect,
            pymongo_profile=self.pymongo_profile,
            write_concern=self.write_concern if write_concern is None else write_concern,
            read_concern=self.read_concern if read_concern is None else read_concern,
            read_preference=self.read_preference if read_preference is None else read_preference,
            codec_options=self.codec_options if codec_options is None else codec_options,
            transaction_options=(
                self.transaction_options
                if transaction_options is None
                else transaction_options
            ),
            change_stream_history_size=self.change_stream_history_size,
            change_stream_journal_fsync=self.change_stream_journal_fsync,
            change_stream_journal_max_bytes=self.change_stream_journal_max_bytes,
            now_factory=self.now_factory,
        )
        view._async_client._inherit_change_history(self._async_client)
        return view

    def get_database(
        self,
        name: str,
        *,
        write_concern: WriteConcern | None = None,
        read_concern: ReadConcern | None = None,
        read_preference: ReadPreference | None = None,
        codec_options: CodecOptions | None = None,
    ) -> Database:
        return Database(
            self,
            name,
            write_concern=write_concern,
            read_concern=read_concern,
            read_preference=read_preference,
            codec_options=codec_options,
        )

    def get_default_database(
        self,
        default: str | None = None,
        *,
        write_concern: WriteConcern | None = None,
        read_concern: ReadConcern | None = None,
        read_preference: ReadPreference | None = None,
        codec_options: CodecOptions | None = None,
    ) -> Database:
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
        self._ensure_connected()
        return self._async_client.start_session(
            default_transaction_options=default_transaction_options,
            causal_consistency=causal_consistency,
        )

    def with_transaction(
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
        self._ensure_connected()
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
                return self._runner.run(result)
            return result
        finally:
            session.close()

    def list_database_names(self, *, session: ClientSession | None = None) -> list[str]:
        self._ensure_connected()
        return self._run(self._async_client.list_database_names(session=session))

    def drop_database(self, name: str, *, session: ClientSession | None = None) -> None:
        self._ensure_connected()
        self._run(self._async_client.drop_database(name, session=session))

    def server_info(self) -> BuildInfoDocument:
        self._ensure_connected()
        return self._run(self._async_client.server_info())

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
    ) -> ChangeStreamCursor:
        self._ensure_connected()
        return ChangeStreamCursor(
            self,
            self._async_client.watch(
                pipeline,
                max_await_time_ms=max_await_time_ms,
                resume_after=resume_after,
                start_after=start_after,
                start_at_operation_time=start_at_operation_time,
                full_document=full_document,
                session=session,
            ),
        )

    def change_stream_state(self) -> dict[str, object]:
        self._ensure_connected()
        return self._async_client.change_stream_state()

    def change_stream_backend_info(self) -> dict[str, object]:
        self._ensure_connected()
        return self._async_client.change_stream_backend_info()

    @property
    def mongodb_dialect(self) -> MongoDialect:
        return self._async_client.mongodb_dialect

    @property
    def mongodb_dialect_resolution(self) -> MongoDialectResolution:
        return self._async_client.mongodb_dialect_resolution

    @property
    def pymongo_profile(self) -> PyMongoProfile:
        return self._async_client.pymongo_profile

    @property
    def pymongo_profile_resolution(self) -> PyMongoProfileResolution:
        return self._async_client.pymongo_profile_resolution

    @property
    def write_concern(self) -> WriteConcern:
        return self._async_client.write_concern

    @property
    def read_concern(self) -> ReadConcern:
        return self._async_client.read_concern

    @property
    def read_preference(self) -> ReadPreference:
        return self._async_client.read_preference

    @property
    def codec_options(self) -> CodecOptions:
        return self._async_client.codec_options

    @property
    def transaction_options(self) -> TransactionOptions:
        return self._async_client.transaction_options

    @property
    def change_stream_history_size(self) -> int | None:
        return self._async_client.change_stream_history_size

    @property
    def change_stream_journal_path(self) -> str | None:
        return self._async_client.change_stream_journal_path

    @property
    def change_stream_journal_fsync(self) -> bool:
        return self._async_client.change_stream_journal_fsync

    @property
    def change_stream_journal_max_bytes(self) -> int | None:
        return self._async_client.change_stream_journal_max_bytes

    @property
    def client_uri(self):
        return self._async_client.client_uri

    @property
    def topology_description(self):
        return self._async_client.topology_description

    def sdam_capabilities(self) -> dict[str, object]:
        return self._async_client.sdam_capabilities()

    @property
    def effective_client_uri(self):
        return self._async_client.effective_client_uri

    @property
    def timeout_policy(self):
        return self._async_client.timeout_policy

    @property
    def retry_policy(self):
        return self._async_client.retry_policy

    @property
    def selection_policy(self):
        return self._async_client.selection_policy

    @property
    def concern_policy(self):
        return self._async_client.concern_policy

    @property
    def auth_policy(self):
        return self._async_client.auth_policy

    @property
    def tls_policy(self):
        return self._async_client.tls_policy

    @property
    def srv_resolution(self):
        return self._async_client.srv_resolution

    @property
    def driver_runtime(self):
        return self._async_client.driver_runtime

    @property
    def driver_monitor(self) -> DriverMonitor:
        return self._async_client.driver_monitor

    def execute_driver_command(
        self,
        database: str,
        command_name: str,
        payload: dict[str, object],
        *,
        session: ClientSession | None = None,
        read_only: bool = False,
        transport: AsyncCommandTransport | None = None,
    ) -> RequestExecutionResult:
        self._ensure_connected()
        return self._runner.run(
            self._async_client.execute_driver_command(
                database,
                command_name,
                payload,
                session=session,
                read_only=read_only,
                transport=transport,
            )
        )

    def execute_network_command(
        self,
        database: str,
        command_name: str,
        payload: dict[str, object],
        *,
        session: ClientSession | None = None,
        read_only: bool = False,
        transport: WireProtocolCommandTransport | None = None,
    ) -> RequestExecutionResult:
        self._ensure_connected()
        return self._runner.run(
            self._async_client.execute_network_command(
                database,
                command_name,
                payload,
                session=session,
                read_only=read_only,
                transport=transport,
            )
        )

    def refresh_topology(self, *, transport: WireProtocolCommandTransport | None = None) -> TopologyDescription:
        self._ensure_connected()
        return self._runner.run(self._async_client.refresh_topology(transport=transport))

    def start_topology_monitoring(
        self,
        *,
        transport: WireProtocolCommandTransport | None = None,
    ) -> None:
        self._ensure_connected()
        self._runner.run(self._async_client.start_topology_monitoring(transport=transport))

    def stop_topology_monitoring(self) -> None:
        self._runner.run(self._async_client.stop_topology_monitoring())

    @property
    def network_transport(self) -> WireProtocolCommandTransport:
        return self._async_client.network_transport
