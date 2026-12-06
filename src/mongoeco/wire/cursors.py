from __future__ import annotations

import asyncio

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from mongoeco.api._command_bson import legacy_command_int64
from mongoeco.core._public_materialization import cursor_response_document
from mongoeco.core.server_errors import server_error
from mongoeco.errors import OperationFailure
from mongoeco._async_lifecycle import finish_cleanup
from mongoeco.wire._session_identity import wire_principal_key, wire_session_key


if TYPE_CHECKING:
    from mongoeco.wire.connections import WireConnectionContext


@dataclass(slots=True)
class WireCursorState:
    namespace: str
    remaining_batch: list[object]
    session_key: str | None = None
    principal_key: tuple[tuple[str, str], ...] = ()
    source: Any = None
    lock: Any = field(default_factory=asyncio.Lock)
    transaction_number: int | None = None


class WireCursorStore:
    def __init__(self) -> None:
        self._next_cursor_id = 1
        self._state: dict[int, WireCursorState] = {}

    def __len__(self) -> int:
        return len(self._state)

    def clear(self) -> None:
        if any(state.source is not None for state in self._state.values()):
            message = "live wire cursors require async cleanup"
            raise RuntimeError(message)
        self._state.clear()

    async def aclear(self):
        states = list(self._state.values())
        self._state.clear()
        await finish_cleanup(self._close_states(states))

    @staticmethod
    async def _close_states(states):
        errors = []
        for state in states:
            if state.source is not None:
                try:
                    async with state.lock:
                        await state.source.close()
                except Exception as error:
                    errors.append(error)
        if errors:
            message = "wire cursor cleanup failed"
            raise ExceptionGroup(message, errors)

    @staticmethod
    def _source_alive(source):
        return not (source._closed or getattr(source, "_exhausted", False))

    async def open_stream(  # noqa: PLR0913 - explicit command and owner metadata
        self, source, namespace, *, command_document, lsid=None, connection=None,
        transaction_number=None,
    ):
        try:
            session_key = wire_session_key(lsid) if lsid is not None else None
            principal = wire_principal_key(connection)
            single_batch = False
            if "find" in command_document and "singleBatch" in command_document:
                single_batch = command_document["singleBatch"]
                if not isinstance(single_batch, bool):
                    message = "singleBatch must be a boolean"
                    raise server_error(message, code=14)
            maximum = self._resolve_batch_size(command_document)
            maximum = 101 if maximum is None else maximum
            batch = await self._read_source(source, maximum, initial=True)
            cursor_id = 0
            if not single_batch and self._source_alive(source):
                cursor_id = self._next_cursor_id
                self._next_cursor_id += 1
                self._state[cursor_id] = WireCursorState(
                    namespace=namespace,
                    remaining_batch=[],
                    source=source,
                    session_key=session_key,
                    principal_key=principal,
                    transaction_number=transaction_number,
                )
            else:
                await finish_cleanup(source.close())
            return {
                "cursor": cursor_response_document(
                    batch, cursor_id=cursor_id, namespace=namespace, initial=True
                ),
                "ok": 1.0,
            }
        except BaseException as error:
            try:
                await finish_cleanup(source.close())
            except BaseException as cleanup_error:
                error.add_note(f"wire cursor cleanup failed: {cleanup_error}")
            raise

    @staticmethod
    async def _read_source(source, maximum, *, initial=False):
        read_response = getattr(source, "_read_response", None)
        if callable(read_response):
            return await read_response(maximum, initial=initial)
        return await source.to_list(length=maximum)

    async def get_more_async(
        self, command_document, *, db_name, lsid=None, connection=None,
        transaction_number=None,
    ):
        cursor_id, batch_size, state = self._resolve_get_more(
            command_document, db_name=db_name, lsid=lsid, connection=connection,
            transaction_number=transaction_number,
        )
        if state.source is None:
            return self._materialized_batch(cursor_id, batch_size, state)
        async with state.lock:
            if self._state.get(cursor_id) is not state:
                message = f"cursor id {cursor_id} not found"
                raise server_error(message, code=43)
            try:
                batch = await self._read_source(state.source, batch_size or None)
                next_cursor_id = cursor_id
                if not self._source_alive(state.source):
                    self._state.pop(cursor_id, None)
                    next_cursor_id = 0
                    await finish_cleanup(state.source.close())
                return {
                    "cursor": cursor_response_document(
                        batch,
                        cursor_id=next_cursor_id,
                        namespace=state.namespace,
                        initial=False,
                    ),
                    "ok": 1.0,
                }
            except BaseException as error:
                self._state.pop(cursor_id, None)
                try:
                    await finish_cleanup(state.source.close())
                except BaseException as cleanup_error:
                    error.add_note(f"wire cursor cleanup failed: {cleanup_error}")
                raise

    async def kill_cursors_async(
        self, command_document, *, db_name, lsid=None, connection=None
    ):
        states = (
            {
                cursor_id: self._state[cursor_id]
                for cursor_id in command_document.get("cursors", ())
                if isinstance(cursor_id, int) and cursor_id in self._state
            }
            if isinstance(command_document.get("cursors"), list)
            else {}
        )
        result = self.kill_cursors(
            command_document, db_name=db_name, lsid=lsid, connection=connection
        )
        await finish_cleanup(
            self._close_states(
                [states[cursor_id] for cursor_id in result["cursorsKilled"]]
            )
        )
        return result

    def materialize_command_result(
        self,
        command_document: dict[str, Any],
        result: dict[str, Any],
        *,
        lsid: object | None = None,
        transaction_number: int | None = None,
        connection: WireConnectionContext | None = None,
    ) -> dict[str, Any]:
        cursor = result.get("cursor")
        if not isinstance(cursor, dict):
            return result
        first_batch = cursor.get("firstBatch")
        if not isinstance(first_batch, list):
            return result
        batch_size = self._resolve_batch_size(command_document)
        if batch_size is None or batch_size <= 0 or len(first_batch) <= batch_size:
            cursor["id"] = 0
            return result
        namespace = cursor.get("ns")
        if not isinstance(namespace, str) or not namespace:
            message = "wire cursor namespace must be a non-empty string"
            raise OperationFailure(message)
        cursor_id = self._next_cursor_id
        self._next_cursor_id += 1
        self._state[cursor_id] = WireCursorState(
            namespace=namespace,
            remaining_batch=list(first_batch[batch_size:]),
            session_key=wire_session_key(lsid) if lsid is not None else None,
            principal_key=wire_principal_key(connection),
            transaction_number=transaction_number,
        )
        cursor["id"] = cursor_id
        cursor["firstBatch"] = list(first_batch[:batch_size])
        return result

    def _resolve_get_more(
        self, command_document, *, db_name, lsid=None, connection=None,
        transaction_number=None,
    ):
        cursor_id = command_document.get("getMore")
        if not isinstance(cursor_id, int) or isinstance(cursor_id, bool):
            message = "getMore cursor id must be an integer"
            raise TypeError(message)
        collection_name = command_document.get("collection", "")
        if not isinstance(collection_name, str):
            message = "collection must be a string"
            raise TypeError(message)
        batch_size = command_document.get("batchSize")
        if batch_size is not None and (
            not isinstance(batch_size, int)
            or isinstance(batch_size, bool)
            or batch_size < 0
        ):
            message = "batchSize must be a non-negative integer"
            raise TypeError(message)
        # A zero getMore size means unbounded count, unlike an initial batch.
        if batch_size == 0:
            batch_size = None
        state = self._state.get(cursor_id)
        if state is None:
            message = f"cursor id {cursor_id} not found"
            raise server_error(message, code=43)
        if state.principal_key != wire_principal_key(connection):
            message = "getMore cursor user does not match the creating command"
            raise OperationFailure(message, code=13)
        expected_namespace = f"{db_name}.{collection_name}"
        if state.namespace != expected_namespace:
            message = "getMore cursor namespace does not match the command"
            raise OperationFailure(message, code=13)
        request_session_key = wire_session_key(lsid) if lsid is not None else None
        if state.session_key != request_session_key:
            message = "getMore cursor session does not match the creating command"
            code = (
                50736
                if state.session_key is None
                else 50737
                if request_session_key is None
                else 50738
            )
            raise OperationFailure(message, code=code)
        if state.transaction_number != transaction_number:
            if transaction_number is None:
                message = (
                    f"Cannot run getMore on cursor {cursor_id}, which was created in "
                    f"transaction {state.transaction_number}, without a txnNumber"
                )
                raise server_error(message, code=50740)
            if state.transaction_number is None:
                message = (
                    f"Cannot run getMore on cursor {cursor_id}, which was not "
                    f"created in a transaction, in transaction {transaction_number}"
                )
                raise server_error(message, code=50739)
            message = (
                f"Cannot run getMore on cursor {cursor_id}, which was created in "
                f"transaction {state.transaction_number}, in transaction "
                f"{transaction_number}"
            )
            raise server_error(message, code=50741)
        return cursor_id, batch_size, state

    def get_more(
        self,
        command_document: dict[str, Any],
        *,
        db_name: str,
        lsid: object | None = None,
        transaction_number: int | None = None,
        connection: WireConnectionContext | None = None,
    ) -> dict[str, Any]:
        cursor_id, batch_size, state = self._resolve_get_more(
            command_document, db_name=db_name, lsid=lsid, connection=connection,
            transaction_number=transaction_number,
        )
        return self._materialized_batch(cursor_id, batch_size, state)

    def _materialized_batch(self, cursor_id, batch_size, state):
        effective_batch_size = (
            batch_size or len(state.remaining_batch)
        )
        next_batch = list(state.remaining_batch[:effective_batch_size])
        state.remaining_batch = state.remaining_batch[effective_batch_size:]
        next_cursor_id = cursor_id
        if not state.remaining_batch:
            self._state.pop(cursor_id, None)
            next_cursor_id = 0
        return {
            "cursor": cursor_response_document(
                next_batch,
                cursor_id=next_cursor_id,
                namespace=state.namespace,
                initial=False,
            ),
            "ok": 1.0,
        }

    def kill_cursors(
        self,
        command_document: dict[str, Any],
        *,
        db_name: str,
        lsid: object | None = None,
        connection: WireConnectionContext | None = None,
    ) -> dict[str, Any]:
        collection_name = command_document.get("killCursors")
        if not isinstance(collection_name, str) or not collection_name:
            raise TypeError("killCursors must name a collection")
        cursors = command_document.get("cursors")
        if not isinstance(cursors, list):
            raise TypeError("cursors must be a list")
        if any(
            not isinstance(cursor_id, int) or isinstance(cursor_id, bool)
            for cursor_id in cursors
        ):
            raise TypeError("cursor ids must be integers")
        killed: list[int] = []
        not_found: list[int] = []
        expected_namespace = f"{db_name}.{collection_name}"
        request_session_key = wire_session_key(lsid) if lsid is not None else None
        request_principal = wire_principal_key(connection)
        for cursor_id in cursors:
            state = self._state.get(cursor_id)
            if (
                state is None
                or state.namespace != expected_namespace
                or state.principal_key != request_principal
                or (
                    request_session_key is not None
                    and state.session_key != request_session_key
                )
            ):
                not_found.append(cursor_id)
            else:
                self._state.pop(cursor_id)
                killed.append(cursor_id)
        return {
            "cursorsKilled": killed,
            "cursorsUnknown": [],
            "cursorsAlive": [],
            "cursorsNotFound": not_found,
            "ok": 1.0,
        }

    @staticmethod
    def _resolve_batch_size(command_document: dict[str, Any]) -> int | None:
        batch_size = command_document.get("batchSize")
        if batch_size is None:
            cursor_spec = command_document.get("cursor")
            if isinstance(cursor_spec, dict):
                batch_size = cursor_spec.get("batchSize")
        if batch_size is None:
            return None
        native_field = "find" in command_document or (
            "aggregate" in command_document
            and command_document.get("batchSize") is None
        )
        if native_field:
            integer = legacy_command_int64(batch_size)
            if integer is not None:
                batch_size = integer
        if (
            not isinstance(batch_size, int)
            or isinstance(batch_size, bool)
            or batch_size < 0
        ):
            message = "batchSize must be a non-negative integer"
            raise TypeError(message)
        return batch_size
