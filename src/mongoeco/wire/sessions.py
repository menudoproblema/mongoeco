from __future__ import annotations

import asyncio

from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal, Never
from weakref import WeakValueDictionary

from mongoeco.core.bson_scalars import BsonInt64
from mongoeco.core.server_errors import ErrorScope, server_error
from mongoeco.session_guards import check_transaction_command
from mongoeco.wire._session_identity import wire_principal_key, wire_session_key

if TYPE_CHECKING:
    from collections.abc import Callable

    from mongoeco.api import AsyncMongoClient
    from mongoeco.session import ClientSession
    from mongoeco.wire.capabilities import WireCommandCapability
    from mongoeco.wire.connections import WireConnectionContext
    from mongoeco.wire.requests import WireRequestContext


type _SessionKey = tuple[tuple[tuple[str, str], ...], str]
_NO_SUCH_TRANSACTION = 251
_CONTROL = {"commitTransaction", "abortTransaction"}
_RETRYABLE = {"insert", "update", "delete", "findAndModify", "bulkWrite"}


def _reject(message: str, code: int) -> Never:
    raise server_error(
        message,
        code=code,
        scope=ErrorScope.COMMAND,
        context={"errorLabels": ["TransientTransactionError"]}
        if code == _NO_SUCH_TRANSACTION
        else None,
    )


@dataclass(slots=True)
class _WireSession:
    session: ClientSession
    number: int = -1
    state: Literal["retryable", "active", "committed", "aborted"] = "retryable"

    def bind(
        self, command: str, number: int | None, *, start: bool, transactional: bool
    ) -> ClientSession | None:
        if number is None:
            # An lsid alone also appears on reads outside the active transaction.
            return None if self.session.in_transaction else self.session
        if number < self.number:
            _reject(f"Transaction number {number} is too old", 225)
        if start or not transactional:
            if number == self.number:
                if start:
                    _reject("Cannot restart a transaction at the active number", 117)
                if self.state != "retryable":
                    _reject(
                        "Cannot retry a write with a multi-document transaction number",
                        217,
                    )
            else:
                if self.session.in_transaction:
                    self.session.abort_transaction()
                if start:
                    self.session._start_numbered_transaction(number)
                self.number = number
                self.state = "active" if start else "retryable"
            return self.session
        if number != self.number or self.state == "retryable":
            _reject(f"No transaction with number {number}", 251)
        if self.state == "aborted" or self.session._transaction_aborted:
            raise self.session._aborted_transaction_error()
        if self.state == "committed" and command != "commitTransaction":
            _reject(f"Transaction {number} has been committed", 256)
        return self.session


def _transaction_number(body: dict[str, Any], command: str) -> int | None:
    start = body.get("startTransaction")
    auto = body.get("autocommit")
    number = body.get("txnNumber")
    for field, value in (("startTransaction", start), ("autocommit", auto)):
        if value is not None and type(value) is not bool:
            _reject(f"{field} must be a BSON bool", 14)
    if number is not None and not isinstance(number, BsonInt64):
        _reject("txnNumber must be a BSON long", 14)
    if auto is True:
        _reject("Transactions require autocommit=false", 72)
    if start is False or (start is True and auto is None):
        _reject("startTransaction requires autocommit=false", 72)
    if auto is False and number is None:
        _reject("autocommit requires a transaction number", 72)
    if number is not None:
        if number.value < 0:
            _reject("Transaction number cannot be negative", 72)
        if auto is None and command not in _RETRYABLE:
            _reject("Command does not support retryable writes", 50768)
    check_transaction_command(command, in_transaction=auto is False)
    if command in _CONTROL:
        if start:
            _reject(f"Cannot start a transaction with {command}", 263)
        if auto is None:
            _reject(f"{command} must be run within a transaction", 125)
    return number.value if number is not None else None


class WireSessionStore:
    def __init__(self) -> None:
        self._sessions: dict[_SessionKey, _WireSession] = {}
        self._checkouts: WeakValueDictionary[_SessionKey, asyncio.Lock] = (
            WeakValueDictionary()
        )

    def __len__(self) -> int:
        return len(self._sessions)

    def clear(self) -> None:
        for record in self._sessions.values():
            record.session.close()
        self._sessions.clear()

    @asynccontextmanager
    async def checkout(self, context: WireRequestContext):
        # A newer request must not replace the transaction while an older
        # operation is still awaiting its storage engine. Other lsids run freely.
        if context.command_name == "endSessions":
            ids = context.command_document["endSessions"]
        elif (
            context.capability.binds_session
            or context.command_name in {"getMore", "killCursors"}
        ) and context.raw_body.get("lsid") is not None:
            ids = [context.raw_body["lsid"]]
        else:
            yield
            return
        principal = wire_principal_key(context.connection)
        keys = sorted({(principal, wire_session_key(lsid)) for lsid in ids})
        async with AsyncExitStack() as held:
            for key in keys:
                lock = self._checkouts.get(key)
                if lock is None:
                    lock = asyncio.Lock()
                    self._checkouts[key] = lock
                await held.enter_async_context(lock)
            yield

    def resolve_for_command(
        self,
        client: AsyncMongoClient,
        body: dict[str, Any],
        *,
        capability: WireCommandCapability,
        connection: WireConnectionContext | None = None,
    ) -> ClientSession | None:
        cursor_transaction = capability.name == "getMore" and any(
            key in body for key in ("txnNumber", "autocommit", "startTransaction")
        )
        if not capability.binds_session and not cursor_transaction:
            return None
        lsid = body.get("lsid")
        if lsid is None:
            if capability.name in _CONTROL or body.get("txnNumber") is not None:
                _reject("wire transaction command requires lsid", 72)
            if body.get("autocommit") is None and body.get("startTransaction") is None:
                return None
        number = _transaction_number(body, capability.name)
        key = wire_principal_key(connection), wire_session_key(lsid)
        record = self._sessions.get(key)
        if record is None or not record.session.active:
            if body.get("autocommit") is False and not body.get("startTransaction"):
                _reject(f"No transaction with number {number}", 251)
            record = _WireSession(client.start_session())
            self._sessions[key] = record
        return record.bind(
            capability.name,
            number,
            start=body.get("startTransaction") is True,
            transactional=body.get("autocommit") is False,
        )

    def end_sessions(
        self, session_specs: object, *, connection: WireConnectionContext | None = None
    ) -> dict[str, Any]:
        if not isinstance(session_specs, list):
            raise TypeError("endSessions must be a list")
        for session_spec in session_specs:
            key = wire_principal_key(connection), wire_session_key(session_spec)
            record = self._sessions.get(key)
            if record is not None:
                record.session.close()
                self._sessions.pop(key, None)
        return {"ok": 1.0}

    def commit_transaction(
        self,
        body: dict[str, Any],
        *,
        connection: WireConnectionContext | None = None,
        on_committed: Callable[[], None] | None = None,
    ) -> dict[str, Any]:
        record = self._require_session(body, connection)
        if record.state != "committed":
            try:
                record.session.commit_transaction()
            except Exception:
                if not record.session.in_transaction:
                    record.state = "aborted"
                raise
            record.state = "committed"
            if on_committed is not None:
                on_committed()
        return {"ok": 1.0}

    def abort_transaction(
        self, body: dict[str, Any], *, connection: WireConnectionContext | None = None
    ) -> dict[str, Any]:
        record = self._require_session(body, connection)
        record.session.abort_transaction()
        record.state = "aborted"
        return {"ok": 1.0}

    def _require_session(
        self, body: dict[str, Any], connection: WireConnectionContext | None
    ) -> _WireSession:
        lsid = body.get("lsid")
        if lsid is None:
            _reject("wire transaction command requires lsid", 72)
        key = wire_principal_key(connection), wire_session_key(lsid)
        record = self._sessions.get(key)
        if record is None or not record.session.active:
            _reject(
                "wire transaction command requires an active session",
                _NO_SUCH_TRANSACTION,
            )
        return record
