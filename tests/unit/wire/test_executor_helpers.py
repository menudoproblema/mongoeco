import unittest
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import patch

from mongoeco.api import AsyncMongoClient
from mongoeco.engines.memory import MemoryEngine
from mongoeco.core.expression_context import current_execution_now
from mongoeco.core.bson_scalars import BsonInt64
from mongoeco.errors import OperationFailure
from mongoeco.wire._executor_handlers import WireSpecialCommandHandlers
from mongoeco.wire._executor_passthrough import _materialize_passthrough_result, execute_passthrough_command
from mongoeco.wire._executor_validation import _make_collection_name_validator
from mongoeco.wire.executor import WireCommandExecutor
from mongoeco.wire.auth import WireAuthUser, WireAuthenticationService
from mongoeco.wire.capabilities import resolve_wire_command_capability
from mongoeco.wire.connections import WireConnectionContext
from mongoeco.wire.cursors import WireCursorStore
from mongoeco.wire.requests import WireRequestContext
from mongoeco.wire.sessions import WireSessionStore
from mongoeco.wire.surface import WireSurface


class _FakeDatabase:
    def __init__(self, result):
        self._result = result

    async def command(self, *_args, **_kwargs):
        return self._result


class _FakeClient:
    mongodb_dialect = None

    def __init__(self, result):
        self._result = result

    def get_database(self, _name):
        return _FakeDatabase(self._result)


class WireExecutorHelperCoverageTests(unittest.IsolatedAsyncioTestCase):
    async def test_authentication_precedes_session_resolution(self):
        async with AsyncMongoClient(MemoryEngine()) as client:
            store = WireSessionStore()
            auth = WireAuthenticationService((WireAuthUser("reader", "example"),))
            executor = WireCommandExecutor(client, WireCursorStore(), store, auth=auth)
            connection = WireConnectionContext(connection_id=1)
            with patch.object(
                store, "resolve_for_command", wraps=store.resolve_for_command
            ) as resolve:
                with self.assertRaises(OperationFailure) as error:
                    await executor.execute_command(
                        {"find": "events", "$db": "db"}, connection=connection
                    )
                self.assertEqual(error.exception.code, 13)
                resolve.assert_not_called()
            self.assertEqual(len(store), 0)

    async def test_session_identity_follows_database_user_across_connections(self):
        async with AsyncMongoClient(MemoryEngine()) as client:
            store = WireSessionStore()
            connections = [WireConnectionContext(connection_id=i) for i in range(3)]
            sessions = []
            for connection, source in zip(
                connections, ("one", "two", "one"), strict=True
            ):
                connection.authenticate(
                    username="reader", db=source, mechanism="SCRAM-SHA-256"
                )
                sessions.append(
                    store.resolve_for_command(
                        client,
                        {"lsid": {"id": "test"}},
                        connection=connection,
                        capability=resolve_wire_command_capability("find"),
                    )
                )
            self.assertIs(sessions[0], sessions[2])
            self.assertIsNot(sessions[0], sessions[1])
            store.end_sessions([{"id": "test"}], connection=connections[2])
            self.assertFalse(sessions[0].active)
            self.assertTrue(sessions[1].active)
            store.clear()

    async def test_cursor_control_ids_normalize_without_changing_bson_documents(self):
        async with AsyncMongoClient(MemoryEngine()) as client:
            executor = WireCommandExecutor(
                client, WireCursorStore(), WireSessionStore()
            )
            connection = WireConnectionContext(connection_id=1)
            for command in (
                {"getMore": BsonInt64(1), "collection": "events", "$db": "db"},
                {"killCursors": "events", "cursors": [BsonInt64(1)], "$db": "db"},
            ):
                with self.subTest(command=next(iter(command))):
                    context = executor._build_request_context(
                        command, connection=connection
                    )
                    if "getMore" in command:
                        self.assertIs(type(context.command_document["getMore"]), int)
                        self.assertIsInstance(command["getMore"], BsonInt64)
                    else:
                        self.assertIs(type(context.command_document["cursors"][0]), int)
                        self.assertIsInstance(command["cursors"][0], BsonInt64)
            value = {"getMore": BsonInt64(2)}
            context = executor._build_request_context(
                {"find": "events", "filter": value, "$db": "db"}, connection=connection
            )
            self.assertIsInstance(
                context.command_document["filter"]["getMore"], BsonInt64
            )

    async def test_wire_execution_scopes_and_restores_the_captured_clock(self):
        fixed = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
        client = AsyncMongoClient(MemoryEngine(), now_factory=lambda: fixed)
        executor = WireCommandExecutor(
            client,
            WireCursorStore(),
            WireSessionStore(),
        )
        observed: list[datetime | None] = []

        async def dispatch(_context):
            observed.append(current_execution_now())
            return {'ok': 1.0}

        executor._handlers.dispatch = dispatch
        before = current_execution_now()
        await executor.execute_command(
            {'find': 'events', '$db': 'db'},
            connection=WireConnectionContext(connection_id=4),
        )

        self.assertEqual(observed, [fixed.replace(tzinfo=None)])
        self.assertEqual(current_execution_now(), before)

    async def test_wire_request_captures_the_injected_clock_once(self):
        fixed = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
        calls: list[datetime] = []

        def factory() -> datetime:
            calls.append(fixed)
            return fixed

        client = AsyncMongoClient(MemoryEngine(), now_factory=factory)
        executor = WireCommandExecutor(
            client,
            WireCursorStore(),
            WireSessionStore(),
        )
        calls.clear()
        context = executor._build_request_context(
            {'find': 'events', '$db': 'db'},
            connection=WireConnectionContext(connection_id=3),
        )
        self.assertEqual(calls, [fixed])
        self.assertEqual(context.execution_context.now, fixed.replace(tzinfo=None))

    async def test_connection_status_passthrough_requires_document_response(self):
        context = WireRequestContext(
            db_name="admin",
            command_name="connectionStatus",
            command_document={"connectionStatus": 1},
            raw_body={"connectionStatus": 1, "$db": "admin"},
            capability=resolve_wire_command_capability("connectionStatus"),
            connection=WireConnectionContext(connection_id=1),
        )

        with self.assertRaisesRegex(OperationFailure, "document response"):
            await execute_passthrough_command(
                context,
                client=_FakeClient(["bad"]),
                cursor_store=WireCursorStore(),
                auth=SimpleNamespace(require_authenticated=lambda *_args, **_kwargs: None),
                surface=WireSurface(),
            )

        with self.assertRaisesRegex(OperationFailure, "document response"):
            _materialize_passthrough_result({"find": "events"}, ["bad"], cursor_store=WireCursorStore())

    async def test_wire_list_commands_rejects_malformed_database_catalog(self):
        context = WireRequestContext(
            db_name="admin",
            command_name="listCommands",
            command_document={"listCommands": 1},
            raw_body={"listCommands": 1, "$db": "admin"},
            capability=resolve_wire_command_capability("listCommands"),
            connection=WireConnectionContext(connection_id=1),
        )
        auth = SimpleNamespace(require_authenticated=lambda *_args, **_kwargs: None)
        for invalid in ([], {"commands": []}):
            with self.subTest(result=invalid), self.assertRaisesRegex(
                OperationFailure, "command catalog"
            ):
                await execute_passthrough_command(
                    context,
                    client=_FakeClient(invalid),
                    cursor_store=WireCursorStore(),
                    auth=auth,
                    surface=WireSurface(),
                )

    async def test_special_command_handlers_dispatch_authenticate(self):
        auth = WireAuthenticationService((WireAuthUser("ada", "pencil"),))
        handlers = WireSpecialCommandHandlers(
            client=_FakeClient({"ok": 1.0}),
            cursor_store=WireCursorStore(),
            session_store=WireSessionStore(),
            surface=WireSurface(),
            auth=auth,
        )
        connection = WireConnectionContext(connection_id=2)
        context = WireRequestContext(
            db_name="admin",
            command_name="authenticate",
            command_document={
                "authenticate": 1,
                "mechanism": "SCRAM-SHA-256",
                "user": "ada",
                "pwd": "pencil",
                "db": "admin",
            },
            raw_body={
                "authenticate": 1,
                "mechanism": "SCRAM-SHA-256",
                "user": "ada",
                "pwd": "pencil",
                "db": "admin",
                "$db": "admin",
            },
            capability=resolve_wire_command_capability("authenticate"),
            connection=connection,
        )

        self.assertEqual(await handlers.dispatch(context), {"ok": 1.0})
        self.assertEqual(connection.authenticated_users[0]["user"], "ada")

    def test_collection_name_validator_requires_non_empty_names(self):
        validator = _make_collection_name_validator("count")

        validator({}, {"count": "events"})
        with self.assertRaisesRegex(OperationFailure, "non-empty collection name"):
            validator({}, {"count": ""})
