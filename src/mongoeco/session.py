from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
import inspect
import time
import uuid

from mongoeco.core.server_errors import ErrorScope, server_error
from mongoeco.error_catalog import EXECUTION_TIMEOUT_ERROR
from mongoeco.errors import InvalidOperation, OperationFailure
from mongoeco.types import (
    ReadConcern,
    ReadPreference,
    TransactionOptions,
    WriteConcern,
    normalize_read_concern,
    normalize_read_preference,
    normalize_transaction_options,
    normalize_write_concern,
)


type SessionCallback = Callable[["ClientSession"], None]
_TRANSIENT_TRANSACTION_ERROR = "TransientTransactionError"
_UNKNOWN_TRANSACTION_COMMIT_RESULT = "UnknownTransactionCommitResult"
_TRANSACTION_RETRY_ATTEMPTS = 3


@dataclass
class _TransactionHooks:
    start: SessionCallback | None = None
    commit: SessionCallback | None = None
    abort: SessionCallback | None = None


@dataclass
class TransactionState:
    active: bool = False
    number: int = 0
    options: TransactionOptions | None = None
    _server_aborted: bool = field(default=False, init=False, repr=False)


@dataclass
class EngineTransactionContext:
    engine_key: str
    connected: bool | None = None
    supports_transactions: bool | None = None
    transaction_active: bool | None = None
    metadata: dict[str, object] = field(default_factory=dict)

    @classmethod
    def from_document(
        cls,
        engine_key: str,
        state: object,
    ) -> "EngineTransactionContext":
        if isinstance(state, EngineTransactionContext):
            return state
        if not isinstance(state, dict):
            return cls(engine_key=engine_key)
        return cls(
            engine_key=engine_key,
            connected=(
                bool(state["connected"])
                if "connected" in state
                else None
            ),
            supports_transactions=(
                bool(state["supports_transactions"])
                if "supports_transactions" in state
                else None
            ),
            transaction_active=(
                bool(state["transaction_active"])
                if "transaction_active" in state
                else None
            ),
            metadata={
                key: value
                for key, value in state.items()
                if key not in {"connected", "supports_transactions", "transaction_active"}
            },
        )

    def update(self, **updates: object) -> None:
        for key, value in updates.items():
            if key == "connected":
                self.connected = bool(value)
            elif key == "supports_transactions":
                self.supports_transactions = bool(value)
            elif key == "transaction_active":
                self.transaction_active = bool(value)
            else:
                self.metadata[key] = value

    def to_document(self) -> dict[str, object]:
        document = dict(self.metadata)
        if self.connected is not None:
            document["connected"] = self.connected
        if self.supports_transactions is not None:
            document["supports_transactions"] = self.supports_transactions
        if self.transaction_active is not None:
            document["transaction_active"] = self.transaction_active
        return document


@dataclass
class SessionState:
    active: bool = True
    transaction: TransactionState = field(default_factory=TransactionState)
    engine_contexts: dict[str, EngineTransactionContext] = field(default_factory=dict)


@dataclass
class ClientSession:
    """Contexto de sesion compartido entre cliente y engine."""

    session_id: str = field(default_factory=lambda: uuid.uuid4().hex)
    default_transaction_options: TransactionOptions = field(default_factory=TransactionOptions)
    causal_consistency: bool = True
    cluster_time: int | None = None
    operation_time: int | None = None
    _state: SessionState = field(default_factory=SessionState, repr=False)
    _transaction_hooks: dict[str, _TransactionHooks] = field(default_factory=dict, repr=False)

    def ensure_active(self) -> None:
        if not self.active:
            raise InvalidOperation("La sesion ya esta cerrada")

    @property
    def active(self) -> bool:
        return self._state.active

    @property
    def has_ended(self) -> bool:
        return not self.active

    @property
    def in_transaction(self) -> bool:
        return self._state.transaction.active

    @property
    def transaction_active(self) -> bool:
        return self._state.transaction.active

    @property
    def transaction_number(self) -> int:
        return self._state.transaction.number

    @property
    def transaction_options(self) -> TransactionOptions | None:
        return self._state.transaction.options

    @property
    def engine_state(self) -> dict[str, dict[str, object]]:
        return {
            engine_key: context.to_document()
            for engine_key, context in self._state.engine_contexts.items()
        }

    def bind_engine_state(self, engine_key: str, state: object) -> None:
        self.ensure_active()
        self._state.engine_contexts[engine_key] = EngineTransactionContext.from_document(
            engine_key,
            state,
        )

    def bind_engine_context(
        self,
        context: EngineTransactionContext,
    ) -> None:
        self.ensure_active()
        self._state.engine_contexts[context.engine_key] = context

    def get_engine_state(self, engine_key: str) -> object | None:
        self.ensure_active()
        context = self._state.engine_contexts.get(engine_key)
        return None if context is None else context.to_document()

    def get_engine_context(
        self,
        engine_key: str,
    ) -> EngineTransactionContext | None:
        self.ensure_active()
        return self._state.engine_contexts.get(engine_key)

    def update_engine_state(self, engine_key: str, **updates: object) -> None:
        self.ensure_active()
        context = self._state.engine_contexts.get(engine_key)
        if context is not None:
            context.update(**updates)

    def register_transaction_hooks(
        self,
        engine_key: str,
        *,
        start: SessionCallback | None = None,
        commit: SessionCallback | None = None,
        abort: SessionCallback | None = None,
    ) -> None:
        self.ensure_active()
        self._transaction_hooks[engine_key] = _TransactionHooks(
            start=start,
            commit=commit,
            abort=abort,
        )

    def advance_cluster_time(self, value: int | None) -> None:
        self.ensure_active()
        if value is None:
            return
        if not isinstance(value, int) or isinstance(value, bool) or value < 0:
            raise TypeError("cluster_time must be a non-negative int or None")
        if self.cluster_time is None or value > self.cluster_time:
            self.cluster_time = value

    def advance_operation_time(self, value: int | None) -> None:
        self.ensure_active()
        if value is None:
            return
        if not isinstance(value, int) or isinstance(value, bool) or value < 0:
            raise TypeError("operation_time must be a non-negative int or None")
        if self.operation_time is None or value > self.operation_time:
            self.operation_time = value

    def observe_operation(self, value: int | None = None) -> int:
        self.ensure_active()
        observed = int(time.time_ns() // 1_000_000) if value is None else value
        self.advance_operation_time(observed)
        self.advance_cluster_time(observed)
        return observed

    @staticmethod
    def _has_error_label(exc: BaseException, label: str) -> bool:
        has_label = getattr(exc, "has_error_label", None)
        if callable(has_label):
            return bool(has_label(label))
        labels = getattr(exc, "error_labels", ())
        return isinstance(labels, (tuple, list)) and label in labels

    @classmethod
    def _should_retry_transaction_phase(cls, phase: str, exc: Exception) -> bool:
        if phase == "commit":
            return (
                cls._has_error_label(exc, _UNKNOWN_TRANSACTION_COMMIT_RESULT)
                and getattr(exc, "code", None) != EXECUTION_TIMEOUT_ERROR.code
            )
        return phase == "abort" and cls._has_error_label(
            exc, _TRANSIENT_TRANSACTION_ERROR
        )

    def _run_transaction_phase(self, phase: str) -> None:
        for hooks in self._transaction_hooks.values():
            callback = getattr(hooks, phase)
            if callback is None:
                continue
            for attempt in range(1, _TRANSACTION_RETRY_ATTEMPTS + 1):
                try:
                    callback(self)
                    break
                except Exception as exc:
                    if (
                        attempt == _TRANSACTION_RETRY_ATTEMPTS
                        or not self._should_retry_transaction_phase(phase, exc)
                    ):
                        raise

    def _finish_with_transaction(self, attempt: int) -> bool:
        if self.in_transaction:
            try:
                self.commit_transaction()
            except Exception as exc:
                self._abort_after_transaction_error()
                if (
                    attempt < _TRANSACTION_RETRY_ATTEMPTS
                    and self._has_error_label(exc, _TRANSIENT_TRANSACTION_ERROR)
                    and not self._should_retry_transaction_phase("commit", exc)
                ):
                    return False
                raise
        return True

    def _start_transaction_for_with_transaction(
        self,
        *,
        read_concern: ReadConcern | None,
        write_concern: WriteConcern | None,
        read_preference: ReadPreference | None,
        max_commit_time_ms: int | None,
    ) -> None:
        self.start_transaction(
            read_concern=read_concern,
            write_concern=write_concern,
            read_preference=read_preference,
            max_commit_time_ms=max_commit_time_ms,
        )

    def _abort_after_transaction_error(self) -> None:
        if not self.in_transaction:
            return
        self.abort_transaction()

    @property
    def _transaction_aborted(self) -> bool:
        return self.transaction_active and self._state.transaction._server_aborted

    def _abort_server_transaction(self) -> None:
        if self.transaction_active and not self._transaction_aborted:
            self._run_transaction_phase("abort")
            self._state.transaction._server_aborted = True

    def _ensure_transaction_available(self) -> None:
        if self._transaction_aborted:
            raise self._aborted_transaction_error()

    def _aborted_transaction_error(self) -> OperationFailure:
        message = (
            f"Transaction with {{ txnNumber: {self.transaction_number} }} "
            "has been aborted."
        )
        return server_error(
            message, code=251, scope=ErrorScope.COMMAND,
            context={"errorLabels": [_TRANSIENT_TRANSACTION_ERROR]},
        )

    def _start_numbered_transaction(self, number: int) -> None:
        previous = self.transaction_number
        self._state.transaction.number = number - 1
        try:
            self.start_transaction()
        except BaseException:
            self._state.transaction.number = previous
            raise

    def start_transaction(
        self,
        *,
        read_concern: ReadConcern | None = None,
        write_concern: WriteConcern | None = None,
        read_preference: ReadPreference | None = None,
        max_commit_time_ms: int | None = None,
    ) -> None:
        self.ensure_active()
        if self.transaction_active:
            raise InvalidOperation("Ya hay una transaccion activa en esta sesion")
        resolved_read_concern = (
            self.default_transaction_options.read_concern
            if read_concern is None
            else normalize_read_concern(read_concern)
        )
        resolved_write_concern = (
            self.default_transaction_options.write_concern
            if write_concern is None
            else normalize_write_concern(write_concern)
        )
        resolved_read_preference = (
            self.default_transaction_options.read_preference
            if read_preference is None
            else normalize_read_preference(read_preference)
        )
        resolved_max_commit_time_ms = (
            self.default_transaction_options.max_commit_time_ms
            if max_commit_time_ms is None
            else max_commit_time_ms
        )
        self._state.transaction.number += 1
        self._state.transaction.active = True
        self._state.transaction._server_aborted = False
        self._state.transaction.options = TransactionOptions(
            read_concern=resolved_read_concern,
            write_concern=resolved_write_concern,
            read_preference=resolved_read_preference,
            max_commit_time_ms=resolved_max_commit_time_ms,
        )
        if (
            resolved_write_concern.w is not None
            and isinstance(resolved_write_concern.w, int)
            and resolved_write_concern.w == 0
        ):
            self._state.transaction.active = False
            self._state.transaction.number -= 1
            self._state.transaction.options = None
            raise InvalidOperation("transactions do not support unacknowledged write concern w=0")
        try:
            self._run_transaction_phase("start")
        except Exception:
            self._state.transaction.active = False
            self._state.transaction.number -= 1
            self._state.transaction.options = None
            raise

    def commit_transaction(self) -> None:
        self.ensure_active()
        if not self.transaction_active:
            raise InvalidOperation("No hay una transaccion activa en esta sesion")
        if self._transaction_aborted:
            self._state.transaction.active = False
            self._state.transaction.options = None
            raise self._aborted_transaction_error()
        try:
            self._run_transaction_phase("commit")
        except Exception as exc:
            if (
                self._has_error_label(exc, _TRANSIENT_TRANSACTION_ERROR)
                and not self._has_error_label(exc, _UNKNOWN_TRANSACTION_COMMIT_RESULT)
            ):
                self.abort_transaction()
                self._state.transaction._server_aborted = True
            raise
        self._state.transaction.active = False
        self._state.transaction.options = None

    def abort_transaction(self) -> None:
        self.ensure_active()
        if not self.transaction_active:
            raise InvalidOperation("No hay una transaccion activa en esta sesion")
        if not self._transaction_aborted:
            self._run_transaction_phase("abort")
        self._state.transaction.active = False
        self._state.transaction.options = None

    def end_transaction(self) -> None:
        self.commit_transaction()

    def with_transaction(
        self,
        callback: Callable[["ClientSession"], object],
        *args,
        read_concern: ReadConcern | None = None,
        write_concern: WriteConcern | None = None,
        read_preference: ReadPreference | None = None,
        max_commit_time_ms: int | None = None,
        **kwargs,
    ) -> object:
        self.ensure_active()
        attempts = 0
        while True:
            attempts += 1
            self._start_transaction_for_with_transaction(
                read_concern=read_concern,
                write_concern=write_concern,
                read_preference=read_preference,
                max_commit_time_ms=max_commit_time_ms,
            )
            try:
                result = callback(self, *args, **kwargs)
            except BaseException as exc:
                self._abort_after_transaction_error()
                if (
                    isinstance(exc, Exception)
                    and attempts < _TRANSACTION_RETRY_ATTEMPTS
                    and self._has_error_label(exc, _TRANSIENT_TRANSACTION_ERROR)
                ):
                    continue
                raise
            if inspect.isawaitable(result):
                return self._with_transaction_async(
                    callback,
                    args=args,
                    kwargs=kwargs,
                    first_result=result,
                    attempts=attempts,
                    read_concern=read_concern,
                    write_concern=write_concern,
                    read_preference=read_preference,
                    max_commit_time_ms=max_commit_time_ms,
                )
            if self._finish_with_transaction(attempts):
                return result

    async def _with_transaction_async(
        self,
        callback: Callable[["ClientSession"], object],
        *,
        args: tuple[object, ...],
        kwargs: dict[str, object],
        first_result: Awaitable[object],
        attempts: int,
        read_concern: ReadConcern | None,
        write_concern: WriteConcern | None,
        read_preference: ReadPreference | None,
        max_commit_time_ms: int | None,
    ) -> object:
        pending_result: Awaitable[object] | None = first_result
        while True:
            try:
                callback_result = (
                    callback(self, *args, **kwargs)
                    if pending_result is None
                    else pending_result
                )
                result = (
                    await callback_result
                    if inspect.isawaitable(callback_result)
                    else callback_result
                )
            except BaseException as exc:
                self._abort_after_transaction_error()
                if (
                    not isinstance(exc, Exception)
                    or attempts >= _TRANSACTION_RETRY_ATTEMPTS
                    or not self._has_error_label(exc, _TRANSIENT_TRANSACTION_ERROR)
                ):
                    raise
            else:
                if self._finish_with_transaction(attempts):
                    return result

            attempts += 1
            pending_result = None
            self._start_transaction_for_with_transaction(
                read_concern=read_concern,
                write_concern=write_concern,
                read_preference=read_preference,
                max_commit_time_ms=max_commit_time_ms,
            )

    def close(self) -> None:
        if not self.active:
            return
        if self.transaction_active:
            if not self._transaction_aborted:
                self._run_transaction_phase("abort")
            self._state.transaction.active = False
            self._state.transaction.options = None
        self._transaction_hooks.clear()
        self._state.engine_contexts.clear()
        self._state.active = False

    def __enter__(self) -> "ClientSession":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> bool:
        self.close()
        return False

    async def __aenter__(self) -> "ClientSession":
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> bool:
        self.close()
        return False
