from __future__ import annotations

from typing import TYPE_CHECKING, Any

from mongoeco.core.bson_scalars import BsonInt64
from mongoeco.errors import OperationFailure
from mongoeco.wire._session_identity import wire_principal_key, wire_session_key

if TYPE_CHECKING:
    from mongoeco.api import AsyncMongoClient
    from mongoeco.session import ClientSession
    from mongoeco.wire.capabilities import WireCommandCapability
    from mongoeco.wire.connections import WireConnectionContext


class WireSessionStore:
    def __init__(self) -> None:
        self._sessions: dict[
            tuple[tuple[tuple[str, str], ...], str], ClientSession
        ] = {}

    def __len__(self) -> int:
        return len(self._sessions)

    def clear(self) -> None:
        for session in self._sessions.values():
            session.close()
        self._sessions.clear()

    def resolve_for_command(
        self,
        client: AsyncMongoClient,
        body: dict[str, Any],
        *,
        capability: WireCommandCapability,
        connection: WireConnectionContext | None = None,
    ) -> ClientSession | None:
        if not capability.binds_session:
            return None
        lsid = body.get("lsid")
        if lsid is None:
            return None
        key = wire_principal_key(connection), wire_session_key(lsid)
        session = self._sessions.get(key)
        if session is None or not session.active:
            session = client.start_session()
            self._sessions[key] = session
        self._apply_transaction_metadata(session, body)
        return session

    def end_sessions(
        self, session_specs: object, *, connection: WireConnectionContext | None = None
    ) -> dict[str, Any]:
        if not isinstance(session_specs, list):
            raise TypeError("endSessions must be a list")
        for session_spec in session_specs:
            key = wire_principal_key(connection), wire_session_key(session_spec)
            session = self._sessions.get(key)
            if session is not None:
                session.close()
                self._sessions.pop(key, None)
        return {"ok": 1.0}

    def commit_transaction(
        self, body: dict[str, Any], *, connection: WireConnectionContext | None = None
    ) -> dict[str, Any]:
        session = self._require_session(body, connection)
        if session.transaction_active:
            session.commit_transaction()
        return {"ok": 1.0}

    def abort_transaction(
        self, body: dict[str, Any], *, connection: WireConnectionContext | None = None
    ) -> dict[str, Any]:
        session = self._require_session(body, connection)
        if session.transaction_active:
            session.abort_transaction()
        return {"ok": 1.0}

    def _require_session(
        self, body: dict[str, Any], connection: WireConnectionContext | None
    ) -> ClientSession:
        lsid = body.get("lsid")
        if lsid is None:
            raise OperationFailure("wire transaction command requires lsid")
        key = wire_principal_key(connection), wire_session_key(lsid)
        session = self._sessions.get(key)
        if session is None or not session.active:
            raise OperationFailure("wire transaction command requires an active session")
        return session

    @staticmethod
    def _apply_transaction_metadata(session: ClientSession, body: dict[str, Any]) -> None:
        start_transaction = body.get("startTransaction")
        autocommit = body.get("autocommit")
        number = body.get("txnNumber")
        if isinstance(number, BsonInt64):
            number = number.value
        if (
            autocommit is False
            and session._state.transaction._server_aborted
            and number == session.transaction_number
        ):
            if session.transaction_active and (
                "commitTransaction" in body or "abortTransaction" in body
            ):
                session.abort_transaction()
            raise session._aborted_transaction_error()
        if start_transaction is True:
            if autocommit not in (None, False):
                raise OperationFailure("startTransaction requires autocommit=false")
            if session._transaction_aborted:
                session.abort_transaction()
            if not session.transaction_active:
                session.start_transaction()
                if isinstance(number, int) and not isinstance(number, bool):
                    session._state.transaction.number = number
