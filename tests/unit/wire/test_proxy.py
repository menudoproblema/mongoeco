import ast
import datetime
import struct
import unittest
import uuid

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from mongoeco.core.bson_scalars import BsonInt64
from mongoeco.errors import (
    ExecutionTimeout,
    MongoEcoError,
    OperationFailure,
    PyMongoError,
)
from mongoeco.types import Binary, ObjectId
from mongoeco.wire._executor_support import patch_connection_status_auth_info
from mongoeco.wire._executor_validation import validate_wire_command_document
from mongoeco.wire.auth import WireAuthenticationService, WireAuthUser
from mongoeco.wire.capabilities import resolve_wire_command_capability
from mongoeco.wire.connections import WireConnectionContext, WireConnectionRegistry
from mongoeco.wire.executor import WireCommandExecutor
from mongoeco.wire.handshake import WireHandshakeService
from mongoeco.wire.protocol import OP_MSG, OP_QUERY, parse_message_header
from mongoeco.wire.proxy import AsyncMongoEcoProxyServer
from mongoeco.wire.scram import build_scram_client_final
from mongoeco.wire.sessions import WireSessionStore
from mongoeco.wire.surface import WireSurface


class WireProxyUnitTests(unittest.TestCase):
    def test_proxy_requires_client_or_engine_not_both(self):
        with self.assertRaisesRegex(TypeError, "mutually exclusive"):
            AsyncMongoEcoProxyServer(client=AsyncMongoEcoProxyServer()._client, engine=object())  # type: ignore[arg-type]

    def test_capability_registry_resolves_special_commands(self):
        self.assertEqual(resolve_wire_command_capability("getMore").kind, "get_more")
        self.assertEqual(resolve_wire_command_capability("killCursors").kind, "kill_cursors")
        self.assertEqual(resolve_wire_command_capability("commitTransaction").kind, "commit_transaction")
        self.assertEqual(resolve_wire_command_capability("hello").kind, "handshake")
        self.assertEqual(resolve_wire_command_capability("saslStart").kind, "sasl_start")
        self.assertEqual(resolve_wire_command_capability("saslContinue").kind, "sasl_continue")
        self.assertEqual(resolve_wire_command_capability("find").kind, "passthrough")
        self.assertEqual(resolve_wire_command_capability("find").family, "admin_read")
        self.assertEqual(resolve_wire_command_capability("buildInfo").family, "admin_introspection")
        self.assertEqual(resolve_wire_command_capability("dbHash").family, "admin_introspection")
        self.assertEqual(resolve_wire_command_capability("serverStatus").family, "admin_status")
        self.assertEqual(resolve_wire_command_capability("profile").family, "admin_control")
        self.assertEqual(resolve_wire_command_capability("listCollections").family, "admin_namespace")
        self.assertEqual(resolve_wire_command_capability("createIndexes").family, "admin_index")
        self.assertEqual(resolve_wire_command_capability("findAndModify").family, "admin_find_and_modify")
        self.assertEqual(resolve_wire_command_capability("connectionStatus").family, "admin_status")

    def test_wire_executor_module_stays_thin_coordinator(self):
        module_path = Path(__file__).resolve().parents[3] / "src" / "mongoeco" / "wire" / "executor.py"
        tree = ast.parse(module_path.read_text(encoding="utf-8"))
        imported_modules = {
            node.module
            for node in tree.body
            if isinstance(node, ast.ImportFrom) and node.module is not None
        }

        self.assertIn("mongoeco.wire._executor_support", imported_modules)
        self.assertIn("mongoeco.wire._executor_handlers", imported_modules)

    def test_wire_executor_support_delegates_command_validation_to_registry_module(self):
        module_path = Path(__file__).resolve().parents[3] / "src" / "mongoeco" / "wire" / "_executor_support.py"
        tree = ast.parse(module_path.read_text(encoding="utf-8"))
        imported_modules = {
            node.module
            for node in tree.body
            if isinstance(node, ast.ImportFrom) and node.module is not None
        }

        self.assertIn("mongoeco.wire._executor_validation", imported_modules)

    def test_wire_command_validation_covers_more_shape_errors(self):
        def _validate(name: str, body: dict, command_document: dict):
            return validate_wire_command_document(
                body, command_document, capability=SimpleNamespace(name=name)
            )

        with self.assertRaisesRegex(
            OperationFailure, "wire profile level must be an integer"
        ):
            _validate("profile", {}, {"profile": True})
        with self.assertRaisesRegex(
            OperationFailure, "wire profile slowms must be an integer"
        ):
            _validate("profile", {}, {"profile": 1, "slowms": "10"})
        self.assertIsNone(
            _validate(
                "aggregate",
                {},
                {"aggregate": "events", "pipeline": [], "allowDiskUse": "yes"},
            )
        )
        self.assertIsNone(
            _validate(
                "aggregate", {}, {"aggregate": "events", "pipeline": [], "let": []}
            )
        )
        self.assertIsNone(
            _validate(
                "aggregate", {}, {"aggregate": "events", "pipeline": [], "cursor": []}
            )
        )
        self.assertIsNone(_validate("distinct", {}, {"distinct": "events", "key": ""}))
        # Legacy validation flag grammar belongs to the shared command parser.
        self.assertIsNone(
            _validate("validate", {}, {"validate": "events", "scandata": 1})
        )
        self.assertIsNone(
            _validate("validate", {}, {"validate": "events", "background": "yes"})
        )
        self.assertIsNone(
            _validate("listIndexes", {}, {"listIndexes": "events", "comment": 1})
        )
        with self.assertRaisesRegex(OperationFailure, "wire createIndexes"):
            _validate(
                "createIndexes", {}, {"createIndexes": "events", "indexes": "bad"}
            )
        self.assertIsNone(
            _validate(
                "dropIndexes", {}, {"dropIndexes": "events", "index": "*", "comment": 1}
            )
        )
        self.assertIsNone(
            _validate(
                "findAndModify", {}, {"findAndModify": "events", "query": {}, "let": []}
            )
        )
        self.assertIsNone(
            _validate("listCollections", {}, {"listCollections": 1, "comment": 1})
        )
        with self.assertRaisesRegex(
            OperationFailure, "wire listDatabases filter must be a document"
        ):
            _validate("listDatabases", {}, {"listDatabases": 1, "filter": []})
        with self.assertRaisesRegex(
            OperationFailure, "wire endSessions requires a list"
        ):
            _validate("endSessions", {}, {"endSessions": "bad"})

    def test_wire_command_validation_covers_more_find_auth_and_payload_paths(self):
        def _validate(name: str, body: dict, command_document: dict):
            return validate_wire_command_document(
                body, command_document, capability=SimpleNamespace(name=name)
            )

        with self.assertRaisesRegex(OperationFailure, "requires db"):
            _validate(
                "authenticate",
                {"db": ""},
                {"authenticate": 1, "mechanism": "SCRAM-SHA-256", "user": "ada"},
            )
        with self.assertRaisesRegex(
            OperationFailure, "wire find requires a non-empty collection name"
        ):
            _validate("find", {}, {"find": "", "filter": {}})
        with self.assertRaisesRegex(OperationFailure, "sort must be a list"):
            _validate("find", {}, {"find": "events", "hint": 1.5})
        with self.assertRaisesRegex(OperationFailure, "max_time_ms must be >= 0"):
            _validate("find", {}, {"find": "events", "maxTimeMS": -1})
        self.assertIsNone(
            _validate(
                "listCollections",
                {},
                {"listCollections": 1, "authorizedCollections": "yes"},
            )
        )
        with self.assertRaisesRegex(OperationFailure, "comment must be a string"):
            _validate("listDatabases", {}, {"listDatabases": 1, "comment": 1})
        self.assertIsNone(
            _validate(
                "aggregate", {}, {"aggregate": "events", "pipeline": [], "cursor": []}
            )
        )
        with self.assertRaisesRegex(OperationFailure, "sort must be a list"):
            _validate(
                "aggregate", {}, {"aggregate": "events", "pipeline": [], "hint": 1.5}
            )
        with self.assertRaisesRegex(
            OperationFailure,
            "findAndModify",
        ):
            _validate(
                "findAndModify",
                {},
                {"findAndModify": "events", "query": [], "update": {"$set": {"x": 1}}},
            )
        self.assertIsNone(
            _validate(
                "findAndModify",
                {},
                {
                    "findAndModify": "events",
                    "query": {},
                    "sort": [],
                    "update": {"$set": {"x": 1}},
                },
            )
        )
        self.assertIsNone(
            _validate(
                "findAndModify",
                {},
                {
                    "findAndModify": "events",
                    "query": {},
                    "fields": [],
                    "update": {"$set": {"x": 1}},
                },
            )
        )
        self.assertIsNone(
            _validate("insert", {}, {"insert": "events", "documents": []})
        )
        with self.assertRaisesRegex(
            OperationFailure, "wire killOp requires a non-empty string op"
        ):
            _validate("killOp", {}, {"killOp": 1, "op": ""})
        self.assertIsNone(_validate("dbStats", {}, {"dbStats": 1, "scale": 0}))
        # The shared listCollections parser supplies the native code 14.
        self.assertIsNone(
            _validate("listCollections", {}, {"listCollections": 1, "filter": []})
        )
        self.assertIsNone(
            _validate("listDatabases", {}, {"listDatabases": 1, "nameOnly": "yes"})
        )
        with self.assertRaisesRegex(
            OperationFailure, "wire listIndexes requires a non-empty collection name"
        ):
            _validate("listIndexes", {}, {"listIndexes": ""})
        with self.assertRaisesRegex(
            OperationFailure, "wire aggregate max_time_ms must be >= 0"
        ):
            _validate(
                "aggregate",
                {},
                {"aggregate": "events", "pipeline": [], "maxTimeMS": -1},
            )
        with self.assertRaisesRegex(OperationFailure, "sort must be a list"):
            _validate(
                "findAndModify",
                {},
                {"findAndModify": "events", "query": {}, "hint": 1.5},
            )
        with self.assertRaisesRegex(OperationFailure, "max_time_ms must be >= 0"):
            _validate(
                "findAndModify",
                {},
                {"findAndModify": "events", "query": {}, "maxTimeMS": -1},
            )

    def test_wire_command_validation_allows_simple_flag_and_collection_commands(self):
        def _validate(name: str, body: dict, command_document: dict):
            return validate_wire_command_document(
                body, command_document, capability=SimpleNamespace(name=name)
            )

        _validate("currentOp", {}, {"currentOp": 1})
        _validate(
            "listCollections",
            {},
            {"listCollections": 1, "nameOnly": True, "filter": {"name": "events"}},
        )
        _validate(
            "listDatabases",
            {},
            {"listDatabases": 1, "nameOnly": False, "filter": {"name": "alpha"}},
        )
        _validate(
            "aggregate",
            {},
            {"aggregate": "events", "pipeline": [], "cursor": {"batchSize": 2}},
        )
        _validate(
            "findAndModify",
            {},
            {
                "findAndModify": "events",
                "query": {},
                "hint": {"_id": 1},
                "maxTimeMS": 5,
            },
        )

    def test_error_document_includes_catalog_metadata_and_labels(self):
        exc = ExecutionTimeout("took too long")

        document = WireCommandExecutor.error_document(exc)

        self.assertEqual(document["ok"], 0.0)
        self.assertEqual(document["errmsg"], "took too long")
        self.assertEqual(document["code"], 50)
        self.assertEqual(document["codeName"], "MaxTimeMSExpired")
        self.assertNotIn("errorLabels", document)

    def test_get_more_with_unknown_cursor_returns_empty_batch(self):
        proxy = AsyncMongoEcoProxyServer()

        response = proxy._cursor_store.get_more({"getMore": 99, "collection": "events"}, db_name="alpha")

        self.assertEqual(
            response,
            {
                "cursor": {
                    "id": 0,
                    "ns": "alpha.events",
                    "nextBatch": [],
                },
                "ok": 1.0,
            },
        )

    def test_cursor_store_splits_first_batch_and_serves_get_more(self):
        proxy = AsyncMongoEcoProxyServer()
        result = proxy._cursor_store.materialize_command_result(
            {"find": "events", "batchSize": 2},
            {
                "cursor": {
                    "id": 0,
                    "ns": "alpha.events",
                    "firstBatch": [{"seq": 1}, {"seq": 2}, {"seq": 3}],
                },
                "ok": 1.0,
            },
        )

        cursor_id = result["cursor"]["id"]
        self.assertNotEqual(cursor_id, 0)
        self.assertEqual(result["cursor"]["firstBatch"], [{"seq": 1}, {"seq": 2}])

        next_page = proxy._cursor_store.get_more(
            {"getMore": cursor_id, "collection": "events", "batchSize": 2},
            db_name="alpha",
        )
        self.assertEqual(next_page["cursor"]["id"], 0)
        self.assertEqual(next_page["cursor"]["nextBatch"], [{"seq": 3}])

    def test_cursor_field_contract_exact_responses(self):
        store = AsyncMongoEcoProxyServer()._cursor_store
        first = store.materialize_command_result(
            {"find": "events", "batchSize": 1},
            {
                "cursor": {
                    "id": 0,
                    "ns": "alpha.events",
                    "firstBatch": [{"seq": 1}, {"seq": 2}, {"seq": 3}],
                },
                "ok": 1.0,
            },
        )
        cursor_id = first["cursor"]["id"]
        self.assertIsInstance(cursor_id, int)
        self.assertGreater(cursor_id, 0)
        self.assertEqual(
            first,
            {
                "cursor": {
                    "id": cursor_id,
                    "ns": "alpha.events",
                    "firstBatch": [{"seq": 1}],
                },
                "ok": 1.0,
            },
        )
        second = store.get_more(
            {"getMore": cursor_id, "collection": "events", "batchSize": 1},
            db_name="alpha",
        )
        self.assertEqual(
            second,
            {
                "cursor": {
                    "id": cursor_id,
                    "ns": "alpha.events",
                    "nextBatch": [{"seq": 2}],
                },
                "ok": 1.0,
            },
        )
        killed = store.kill_cursors(
            {"killCursors": "events", "cursors": [cursor_id, 999]},
            db_name="alpha",
        )
        self.assertEqual(
            killed,
            {
                "cursorsKilled": [cursor_id],
                "cursorsUnknown": [],
                "cursorsAlive": [],
                "cursorsNotFound": [999],
                "ok": 1.0,
            },
        )
        self.assertEqual(
            store.get_more(
                {"getMore": cursor_id, "collection": "events"},
                db_name="alpha",
            ),
            {
                "cursor": {"id": 0, "ns": "alpha.events", "nextBatch": []},
                "ok": 1.0,
            },
        )
        unpaged = store.materialize_command_result(
            {"find": "events", "batchSize": 2},
            {
                "cursor": {
                    "id": 77,
                    "ns": "alpha.events",
                    "firstBatch": [{"seq": 4}, {"seq": 5}],
                },
                "ok": 1.0,
            },
        )
        self.assertEqual(unpaged["cursor"]["id"], 0)
        zero_batch_first = store.materialize_command_result(
            {"find": "events", "batchSize": 1},
            {
                "cursor": {
                    "id": 0,
                    "ns": "alpha.events",
                    "firstBatch": [{"seq": 6}, {"seq": 7}, {"seq": 8}],
                },
                "ok": 1.0,
            },
        )
        zero_batch_id = zero_batch_first["cursor"]["id"]
        zero_batch_result = store.get_more(
            {"getMore": zero_batch_id, "collection": "events", "batchSize": 0},
            db_name="alpha",
        )
        self.assertEqual(
            zero_batch_result,
            {
                "cursor": {
                    "id": 0,
                    "ns": "alpha.events",
                    "nextBatch": [{"seq": 7}, {"seq": 8}],
                },
                "ok": 1.0,
            },
        )

    def test_kill_cursors_reports_killed_and_unknown_ids(self):
        proxy = AsyncMongoEcoProxyServer()
        result = proxy._cursor_store.materialize_command_result(
            {"find": "events", "batchSize": 1},
            {
                "cursor": {
                    "id": 0,
                    "ns": "alpha.events",
                    "firstBatch": [{"seq": 1}, {"seq": 2}],
                },
                "ok": 1.0,
            },
        )
        cursor_id = result["cursor"]["id"]

        response = proxy._cursor_store.kill_cursors(
            {"killCursors": "events", "cursors": [cursor_id, 999]},
            db_name="alpha",
        )

        self.assertEqual(response["cursorsKilled"], [cursor_id])
        self.assertEqual(response["cursorsUnknown"], [])

    def test_cursor_namespace_is_required_for_get_more_and_kill(self):
        store = AsyncMongoEcoProxyServer()._cursor_store
        result = store.materialize_command_result(
            {"find": "events", "batchSize": 1},
            {
                "cursor": {
                    "id": 0,
                    "ns": "alpha.events",
                    "firstBatch": [{"seq": 1}, {"seq": 2}],
                },
                "ok": 1.0,
            },
        )
        cursor_id = result["cursor"]["id"]

        for db_name, collection in (("beta", "events"), ("alpha", "other")):
            with self.subTest(db_name=db_name, collection=collection):
                with self.assertRaisesRegex(OperationFailure, "namespace"):
                    store.get_more(
                        {"getMore": cursor_id, "collection": collection},
                        db_name=db_name,
                    )
                rejected_kill = store.kill_cursors(
                    {"killCursors": collection, "cursors": [cursor_id]},
                    db_name=db_name,
                )
                self.assertEqual(rejected_kill["cursorsKilled"], [])
                self.assertEqual(rejected_kill["cursorsUnknown"], [])
                self.assertEqual(rejected_kill["cursorsAlive"], [])
                self.assertEqual(rejected_kill["cursorsNotFound"], [cursor_id])
                self.assertEqual(rejected_kill["ok"], 1.0)

        correct_page = store.get_more(
            {"getMore": cursor_id, "collection": "events"},
            db_name="alpha",
        )
        self.assertEqual(correct_page["cursor"]["nextBatch"], [{"seq": 2}])

    def test_cursor_rejects_incomplete_authenticated_user_identity(self):
        store = AsyncMongoEcoProxyServer()._cursor_store
        connection = WireConnectionContext(connection_id=1)
        connection.authenticated_users = [{"user": "ada"}]
        with self.assertRaisesRegex(OperationFailure, "identity is incomplete"):
            store.materialize_command_result(
                {"find": "events", "batchSize": 1},
                {
                    "cursor": {
                        "id": 0,
                        "ns": "alpha.events",
                        "firstBatch": [{"seq": 1}, {"seq": 2}],
                    },
                    "ok": 1.0,
                },
                connection=connection,
            )

    def test_cursor_session_key_distinguishes_boolean_and_integer_values(self):
        store = AsyncMongoEcoProxyServer()._cursor_store
        first = store.materialize_command_result(
            {"find": "events", "batchSize": 1},
            {
                "cursor": {
                    "id": 0,
                    "ns": "alpha.events",
                    "firstBatch": [{"seq": 1}, {"seq": 2}],
                },
                "ok": 1.0,
            },
            lsid={"id": True},
        )
        cursor_id = first["cursor"]["id"]
        with self.assertRaisesRegex(OperationFailure, "session"):
            store.get_more(
                {"getMore": cursor_id, "collection": "events"},
                db_name="alpha",
                lsid={"id": 1},
            )
        correct = store.get_more(
            {"getMore": cursor_id, "collection": "events"},
            db_name="alpha",
            lsid={"id": True},
        )
        self.assertEqual(correct["cursor"]["nextBatch"], [{"seq": 2}])

    def test_session_store_reuses_lsid_and_starts_transaction_when_requested(self):
        proxy = AsyncMongoEcoProxyServer()
        store = WireSessionStore()
        capability = resolve_wire_command_capability("find")
        lsid = {"id": "session-1"}

        session = store.resolve_for_command(
            proxy._client,
            {
                "lsid": lsid,
                "find": "events",
                "txnNumber": BsonInt64(1),
                "startTransaction": True,
                "autocommit": False,
            },
            capability=capability,
        )
        self.assertIsNotNone(session)
        assert session is not None
        self.assertTrue(session.transaction_active)

        same_session = store.resolve_for_command(
            proxy._client,
            {
                "lsid": lsid,
                "find": "events",
                "autocommit": False,
                "txnNumber": BsonInt64(1),
            },
            capability=capability,
        )
        self.assertIs(session, same_session)

        committed = store.commit_transaction({"lsid": lsid})
        self.assertEqual(committed, {"ok": 1.0})
        self.assertFalse(session.transaction_active)

    def test_wire_surface_declares_supported_commands_and_opcodes(self):
        surface = WireSurface()

        self.assertTrue(surface.supports_command("find"))
        self.assertTrue(surface.supports_command("getMore"))
        self.assertTrue(surface.supports_opcode(2004))
        self.assertTrue(surface.supports_opcode(2013))
        self.assertFalse(surface.supports_opcode(2012))

    def test_proxy_address_requires_running_server(self):
        proxy = AsyncMongoEcoProxyServer()
        with self.assertRaisesRegex(RuntimeError, "not running"):
            _ = proxy.address

    def test_error_document_handles_generic_mongoeco_and_generic_exception(self):
        mongoeco_document = WireCommandExecutor.error_document(MongoEcoError("broken"))
        generic_document = WireCommandExecutor.error_document(RuntimeError("boom"))

        self.assertEqual(mongoeco_document, {"ok": 0.0, "errmsg": "broken"})
        self.assertEqual(generic_document, {"ok": 0.0, "errmsg": "boom"})

    def test_error_document_copies_labels_for_pymongo_errors(self):
        error = PyMongoError("bad")
        error.code = 999
        error.code_name = "BadThing"
        error.details = {}
        error.error_labels = ("RetryableWriteError",)

        document = WireCommandExecutor.error_document(error)

        self.assertEqual(document["code"], 999)
        self.assertEqual(document["codeName"], "BadThing")
        self.assertEqual(document["errorLabels"], ["RetryableWriteError"])

    def test_error_document_merges_details_and_preserves_existing_error_labels(self):
        error = PyMongoError("bad")
        error.details = {"code": 17, "errorLabels": ["FromDetails"], "extra": True}
        error.error_labels = ("RetryableWriteError",)

        document = WireCommandExecutor.error_document(error)

        self.assertEqual(document["code"], 17)
        self.assertEqual(document["errorLabels"], ["FromDetails"])
        self.assertTrue(document["extra"])

    def test_patch_connection_status_auth_info_updates_auth_lists(self):
        connection = WireConnectionContext(connection_id=1, peer_host="127.0.0.1", peer_port=27017)
        connection.authenticated_users[:] = [{"user": "ada", "db": "admin"}]
        connection.authenticated_roles[:] = [{"role": "readWrite", "db": "admin"}]

        result = patch_connection_status_auth_info(
            {
                "authInfo": {
                    "authenticatedUsers": [],
                    "authenticatedUserRoles": [],
                    "authenticatedUserPrivileges": ["stale"],
                }
            },
            connection=connection,
        )

        self.assertEqual(result["authInfo"]["authenticatedUsers"], connection.authenticated_users)
        self.assertEqual(result["authInfo"]["authenticatedUserRoles"], connection.authenticated_roles)
        self.assertEqual(result["authInfo"]["authenticatedUserPrivileges"], [])

    def test_session_store_returns_none_when_capability_does_not_bind_or_lsid_missing(self):
        proxy = AsyncMongoEcoProxyServer()
        store = WireSessionStore()

        session = store.resolve_for_command(
            proxy._client,
            {"hello": 1},
            capability=resolve_wire_command_capability("hello"),
        )
        self.assertIsNone(session)

        session = store.resolve_for_command(
            proxy._client,
            {"find": "events"},
            capability=resolve_wire_command_capability("find"),
        )
        self.assertIsNone(session)

    def test_session_store_validates_end_sessions_and_transaction_requirements(self):
        store = WireSessionStore()

        with self.assertRaisesRegex(TypeError, "list"):
            store.end_sessions("bad")

        with self.assertRaisesRegex(OperationFailure, "requires lsid"):
            store.commit_transaction({})

        with self.assertRaisesRegex(OperationFailure, "requires an active session"):
            store.abort_transaction({"lsid": {"id": "missing"}})

    def test_session_store_rejects_invalid_autocommit_and_can_end_sessions(self):
        proxy = AsyncMongoEcoProxyServer()
        store = WireSessionStore()
        capability = resolve_wire_command_capability("find")
        lsid = {"id": "session-2"}

        with self.assertRaisesRegex(OperationFailure, "autocommit=false"):
            store.resolve_for_command(
                proxy._client,
                {"lsid": lsid, "find": "events", "startTransaction": True, "autocommit": True},
                capability=capability,
            )

        session = store.resolve_for_command(
            proxy._client,
            {"lsid": lsid, "find": "events"},
            capability=capability,
        )
        assert session is not None
        self.assertTrue(session.active)
        self.assertEqual(store.end_sessions([lsid]), {"ok": 1.0})
        self.assertFalse(session.active)

    def test_session_store_keeps_session_when_end_sessions_close_fails(self):
        proxy = AsyncMongoEcoProxyServer()
        store = WireSessionStore()
        capability = resolve_wire_command_capability("find")
        lsid = {"id": "session-close-fails"}
        session = store.resolve_for_command(
            proxy._client,
            {"lsid": lsid, "find": "events"},
            capability=capability,
        )
        assert session is not None
        original_close = session.close

        def _close_boom():
            raise RuntimeError("close boom")

        session.close = _close_boom  # type: ignore[method-assign]
        with self.assertRaisesRegex(RuntimeError, "close boom"):
            store.end_sessions([lsid])

        self.assertTrue(session.active)
        self.assertEqual(len(store._sessions), 1)

        session.close = original_close  # type: ignore[method-assign]
        self.assertEqual(store.end_sessions([lsid]), {"ok": 1.0})
        self.assertFalse(session.active)
        self.assertEqual(store._sessions, {})

    def test_session_store_clear_closes_sessions_and_aborts_active_transactions(self):
        proxy = AsyncMongoEcoProxyServer()
        store = WireSessionStore()
        capability = resolve_wire_command_capability("find")
        transactional_lsid = "session-3"

        session = store.resolve_for_command(
            proxy._client,
            {
                "lsid": transactional_lsid,
                "find": "events",
                "txnNumber": BsonInt64(1),
                "startTransaction": True,
                "autocommit": False,
            },
            capability=capability,
        )
        assert session is not None
        self.assertTrue(session.transaction_active)
        self.assertEqual(store.abort_transaction({"lsid": transactional_lsid}), {"ok": 1.0})
        self.assertFalse(session.transaction_active)

        second = store.resolve_for_command(
            proxy._client,
            {"lsid": {"id": "session-4"}, "find": "events"},
            capability=capability,
        )
        assert second is not None

        store.clear()
        self.assertFalse(session.active)
        self.assertFalse(second.active)

    def test_session_store_freezes_supported_lsid_scalar_types(self):
        proxy = AsyncMongoEcoProxyServer()
        store = WireSessionStore()
        capability = resolve_wire_command_capability("find")
        lsid = {
            "uuid": uuid.UUID("12345678-1234-5678-1234-567812345678"),
            "bytes": b"abc",
            "oid": ObjectId("507f1f77bcf86cd799439011"),
            "nested": [{"a": 1}],
        }

        session = store.resolve_for_command(
            proxy._client,
            {"lsid": lsid, "find": "events"},
            capability=capability,
        )
        self.assertIsNotNone(session)

    def test_handshake_service_uses_surface_limits(self):
        proxy = AsyncMongoEcoProxyServer(mongodb_dialect="7.0")
        connection = WireConnectionContext(connection_id=7, compression=("zlib",))
        surface = WireSurface(
            min_wire_version=1,
            max_wire_version=9,
            max_bson_object_size=123,
            max_message_size_bytes=456,
            max_write_batch_size=789,
            logical_session_timeout_minutes=12,
            compression=("snappy",),
        )
        service = WireHandshakeService(proxy._client.mongodb_dialect, surface=surface)

        before = datetime.datetime.now(datetime.UTC)
        document = service.build_hello_response(command_name="ismaster", body={}, connection=connection)
        after = datetime.datetime.now(datetime.UTC)

        self.assertEqual(
            set(document),
            {
                "helloOk", "isWritablePrimary", "ismaster", "maxBsonObjectSize",
                "maxMessageSizeBytes", "maxWriteBatchSize",
                "logicalSessionTimeoutMinutes",
                "connectionId", "minWireVersion", "maxWireVersion", "readOnly",
                "localTime", "ok", "version", "versionArray", "gitVersion",
            },
        )

        self.assertEqual(document["connectionId"], 7)
        self.assertEqual(document["minWireVersion"], 1)
        self.assertEqual(document["maxWireVersion"], 9)
        self.assertEqual(document["maxBsonObjectSize"], 123)
        self.assertEqual(document["maxMessageSizeBytes"], 456)
        self.assertEqual(document["maxWriteBatchSize"], 789)
        self.assertEqual(document["logicalSessionTimeoutMinutes"], 12)
        self.assertTrue(document["helloOk"])
        self.assertTrue(document["isWritablePrimary"])
        self.assertFalse(document["readOnly"])
        self.assertEqual(document["ok"], 1.0)
        self.assertEqual(document["version"], "7.0.0")
        self.assertEqual(document["versionArray"], [7, 0, 0, 0])
        self.assertEqual(document["gitVersion"], "mongoeco")
        self.assertLessEqual(before, document["localTime"])
        self.assertLessEqual(document["localTime"], after)
        self.assertNotIn("compression", document)
        self.assertTrue(document["ismaster"])

        modern = service.build_hello_response(
            command_name="hello", body={}, connection=connection
        )
        self.assertEqual(set(modern), set(document) - {"ismaster"})
        self.assertTrue(modern["isWritablePrimary"])
        self.assertEqual(modern["connectionId"], 7)
        another = service.build_hello_response(
            command_name="hello",
            body={},
            connection=WireConnectionContext(connection_id=8),
        )
        self.assertEqual(another["connectionId"], 8)

    def test_authentication_service_authenticates_logout_and_requires_auth(self):
        service = WireAuthenticationService(
            (
                WireAuthUser(
                    username="ada",
                    password="secret",
                    source="admin",
                    mechanisms=("SCRAM-SHA-256",),
                    roles=({"role": "root", "db": "admin"},),
                ),
            )
        )
        connection = WireConnectionContext(connection_id=1)

        response = service.authenticate(
            {
                "authenticate": 1,
                "mechanism": "SCRAM-SHA-256",
                "user": "ada",
                "pwd": "secret",
                "db": "admin",
            },
            connection=connection,
        )

        self.assertEqual(response, {"ok": 1.0})
        self.assertEqual(
            connection.authenticated_users,
            [{"user": "ada", "db": "admin", "mechanism": "SCRAM-SHA-256"}],
        )
        self.assertEqual(connection.authenticated_roles, [{"role": "root", "db": "admin"}])
        service.require_authenticated(connection, "ping")
        self.assertEqual(service.logout(connection), {"ok": 1.0})
        self.assertEqual(connection.authenticated_users, [])
        with self.assertRaisesRegex(OperationFailure, "Authentication required"):
            service.require_authenticated(connection, "ping")

    def test_authentication_service_supports_scram_sasl_conversation(self):
        service = WireAuthenticationService(
            (
                WireAuthUser(
                    username="ada",
                    password="secret",
                    source="admin",
                    mechanisms=("SCRAM-SHA-256",),
                    roles=({"role": "root", "db": "admin"},),
                ),
            )
        )
        connection = WireConnectionContext(connection_id=9)

        start = service.sasl_start(
            {
                "saslStart": 1,
                "mechanism": "SCRAM-SHA-256",
                "payload": Binary(b"n,,n=ada,r=clientnonce"),
                "db": "admin",
            },
            connection=connection,
        )

        self.assertEqual(start["ok"], 1.0)
        self.assertFalse(start["done"])
        conversation_id = start["conversationId"]
        server_first = bytes(start["payload"]).decode("utf-8")
        self.assertIn("r=clientnonce", server_first)
        client_final = build_scram_client_final(
            password="secret",
            mechanism="SCRAM-SHA-256",
            client_first_bare="n=ada,r=clientnonce",
            server_first_message=server_first,
            combined_nonce=next(
                part[2:]
                for part in server_first.split(",")
                if part.startswith("r=")
            ),
        )

        continue_response = service.sasl_continue(
            {
                "saslContinue": 1,
                "conversationId": conversation_id,
                "payload": Binary(client_final.payload),
            },
            connection=connection,
        )

        self.assertEqual(continue_response["ok"], 1.0)
        self.assertTrue(continue_response["done"])
        self.assertEqual(
            connection.authenticated_users,
            [{"user": "ada", "db": "admin", "mechanism": "SCRAM-SHA-256"}],
        )
        self.assertEqual(connection.authenticated_roles, [{"role": "root", "db": "admin"}])
        self.assertEqual(connection.auth_conversations, {})

    def test_authentication_service_validates_input_and_x509(self):
        service = WireAuthenticationService(
            (
                WireAuthUser(
                    username="client",
                    password=None,
                    source="$external",
                    mechanisms=("MONGODB-X509",),
                ),
            )
        )
        connection = WireConnectionContext(connection_id=2)

        with self.assertRaisesRegex(OperationFailure, "requires mechanism"):
            service.authenticate({"authenticate": 1, "user": "client", "db": "$external"}, connection=connection)
        with self.assertRaisesRegex(OperationFailure, "requires user"):
            service.authenticate({"authenticate": 1, "mechanism": "SCRAM-SHA-256", "db": "admin"}, connection=connection)
        with self.assertRaisesRegex(OperationFailure, "requires db"):
            service.authenticate({"authenticate": 1, "mechanism": "SCRAM-SHA-256", "user": "client", "db": ""}, connection=connection)
        with self.assertRaisesRegex(OperationFailure, "Authentication failed"):
            service.authenticate(
                {
                    "authenticate": 1,
                    "mechanism": "SCRAM-SHA-256",
                    "user": "client",
                    "pwd": "wrong",
                    "db": "$external",
                },
                connection=connection,
            )

        with self.assertRaisesRegex(OperationFailure, "verified client certificate"):
            service.authenticate(
                {
                    "authenticate": 1,
                    "mechanism": "MONGODB-X509",
                    "user": "client",
                    "db": "$external",
                },
                connection=connection,
            )
        self.assertEqual(connection.authenticated_users, [])

    def test_authentication_service_accepts_dollar_db_and_default_admin_database(self):
        service = WireAuthenticationService(
            (
                WireAuthUser(
                    username="ada",
                    password="secret",
                    source="admin",
                    mechanisms=("SCRAM-SHA-256",),
                ),
            )
        )
        connection = WireConnectionContext(connection_id=3)

        with self.assertRaisesRegex(OperationFailure, "Authentication failed"):
            service.authenticate(
                {
                    "authenticate": 1,
                    "mechanism": "SCRAM-SHA-256",
                    "user": "ada",
                    "pwd": "secret",
                    "$db": "$external",
                },
                connection=connection,
            )

        with self.assertRaisesRegex(OperationFailure, "Authentication failed"):
            service.authenticate(
                {
                    "authenticate": 1,
                    "mechanism": "SCRAM-SHA-256",
                    "user": "ada",
                    "pwd": "wrong",
                    "$db": "admin",
                },
                connection=connection,
            )

        response = service.authenticate(
            {
                "authenticate": 1,
                "mechanism": "SCRAM-SHA-256",
                "user": "ada",
                "pwd": "secret",
                "$db": "admin",
            },
            connection=connection,
        )
        self.assertEqual(response, {"ok": 1.0})
        self.assertEqual(connection.authenticated_users[0]["db"], "admin")

        service.logout(connection)
        response = service.authenticate(
            {
                "authenticate": 1,
                "mechanism": "SCRAM-SHA-256",
                "user": "ada",
                "pwd": "secret",
            },
            connection=connection,
        )
        self.assertEqual(response, {"ok": 1.0})
        self.assertEqual(connection.authenticated_users[0]["db"], "admin")


class WireProxyAsyncUnitTests(unittest.IsolatedAsyncioTestCase):
    async def test_wire_list_commands_reports_all_routed_commands(self):
        proxy = AsyncMongoEcoProxyServer()
        connection = proxy._connections.create(("127.0.0.1", 27017))

        result = await proxy._executor.execute_command(
            {"listCommands": 1, "$db": "admin"}, connection=connection
        )
        commands = result["commands"]
        wire_only = {
            "abortTransaction": "transactions",
            "authenticate": "auth",
            "commitTransaction": "transactions",
            "endSessions": "sessions",
            "getMore": "cursor",
            "killCursors": "cursor",
            "logout": "auth",
            "saslContinue": "auth",
            "saslStart": "auth",
        }
        self.assertEqual(set(commands), set(WireSurface().supported_commands))
        self.assertEqual(len(commands), 47)
        for name, family in wire_only.items():
            with self.subTest(command=name):
                self.assertEqual(commands[name]["adminFamily"], family)
                self.assertTrue(commands[name]["supportsWire"])
                self.assertFalse(commands[name]["supportsExplain"])
                self.assertFalse(commands[name]["supportsComment"])
                self.assertNotIn("supportedOptions", commands[name])
        self.assertEqual(commands["find"]["adminFamily"], "admin_read")

    async def test_wire_list_commands_respects_configured_surface(self):
        proxy = AsyncMongoEcoProxyServer()
        connection = proxy._connections.create(("127.0.0.1", 27017))
        surface = WireSurface(
            supported_commands=("listCommands", "getMore", "ping", "unknown", "getMore")
        )
        executor = WireCommandExecutor(
            proxy._client, proxy._cursor_store, proxy._session_store, surface=surface
        )

        result = await executor.execute_command(
            {"listCommands": 1, "$db": "admin"}, connection=connection
        )
        self.assertEqual(set(result["commands"]), {"listCommands", "getMore", "ping"})
        with self.assertRaisesRegex(OperationFailure, "unsupported wire command"):
            await executor.execute_command(
                {"find": "events", "$db": "admin"}, connection=connection
            )

    async def test_wire_update_command_reuses_one_now_for_all_statements(self):
        async with AsyncMongoEcoProxyServer() as proxy:
            connection = proxy._connections.create(("127.0.0.1", 27017))
            collection = proxy._client.alpha.events
            await collection.insert_many([{"_id": "a"}, {"_id": "b"}])

            result = await proxy._executor.execute_command(
                {
                    "update": "events",
                    "updates": [
                        {"q": {"_id": "a"}, "u": [{"$set": {"at": "$$NOW"}}]},
                        {"q": {"_id": "b"}, "u": [{"$set": {"at": "$$NOW"}}]},
                    ],
                    "$db": "alpha",
                },
                connection=connection,
            )

            documents = await collection.find({}, sort=[("_id", 1)]).to_list()
            self.assertEqual(result["n"], 2)
            self.assertEqual(documents[0]["at"], documents[1]["at"])

    async def test_executor_routes_hello_through_handshake_service_and_connection_context(self):
        proxy = AsyncMongoEcoProxyServer()
        connection = proxy._connections.create(("127.0.0.1", 27017))

        result = await proxy._executor.execute_command(
            {
                "hello": 1,
                "$db": "admin",
                "client": {"application": {"name": "wire-tests"}},
                "compression": ["noop"],
            },
            connection=connection,
        )

        self.assertEqual(result["ok"], 1.0)
        self.assertEqual(result["connectionId"], connection.connection_id)
        self.assertEqual(connection.hello_count, 1)
        self.assertEqual(connection.last_hello_command, "hello")
        self.assertEqual(connection.client_metadata, {"application": {"name": "wire-tests"}})
        self.assertEqual(connection.compression, ("noop",))
        self.assertNotIn("compression", result)

    async def test_executor_hello_does_not_promote_malformed_optional_metadata(self):
        proxy = AsyncMongoEcoProxyServer()
        connection = proxy._connections.create(("127.0.0.1", 27017))

        accepted = await proxy._executor.execute_command(
            {
                "hello": 1,
                "$db": "admin",
                "client": {"application": {"name": "valid"}},
                "compression": ["noop"],
            },
            connection=connection,
        )
        self.assertEqual(accepted["ok"], 1.0)
        self.assertNotIn("compression", accepted)

        malformed = await proxy._executor.execute_command(
            {
                "hello": 1,
                "$db": "admin",
                "client": "wrong shape",
                "compression": ["noop", 7],
            },
            connection=connection,
        )
        self.assertEqual(malformed["ok"], 1.0)
        self.assertEqual(connection.hello_count, 2)
        self.assertEqual(connection.client_metadata, {"application": {"name": "valid"}})
        self.assertEqual(connection.compression, ("noop",))
        self.assertNotIn("compression", malformed)

    async def test_executor_preserves_both_legacy_handshake_aliases(self):
        proxy = AsyncMongoEcoProxyServer()
        connection = proxy._connections.create(("127.0.0.1", 27017))

        for alias in ("isMaster", "ismaster"):
            with self.subTest(alias=alias):
                result = await proxy._executor.execute_command(
                    {alias: 1, "$db": "admin", "compression": ["zlib"]},
                    connection=connection,
                )
                self.assertEqual(result["ok"], 1.0)
                self.assertTrue(result["ismaster"])
                self.assertNotIn("compression", result)
                self.assertEqual(connection.last_hello_command, alias)

        self.assertEqual(connection.hello_count, 2)
        with self.assertRaisesRegex(OperationFailure, "no such command"):
            await proxy._executor.execute_command(
                {"isMASTER": 1, "$db": "admin"},
                connection=connection,
            )

    async def test_executor_hello_rejects_invalid_command_values_and_database(self):
        proxy = AsyncMongoEcoProxyServer()
        connection = proxy._connections.create(("127.0.0.1", 27017))

        for command_name in ("hello", "isMaster", "ismaster"):
            for command_value in (0, "1", None):
                with (
                    self.subTest(command_name=command_name, value=command_value),
                    self.assertRaisesRegex(
                        OperationFailure, "requires the command value 1"
                    ),
                ):
                    await proxy._executor.execute_command(
                        {command_name: command_value, "$db": "admin"},
                        connection=connection,
                    )

        for invalid_database in ("", 7):
            with (
                self.subTest(database=invalid_database),
                self.assertRaisesRegex(OperationFailure, "non-empty string"),
            ):
                await proxy._executor.execute_command(
                    {"hello": 1, "$db": invalid_database},
                    connection=connection,
                )

        self.assertEqual(connection.hello_count, 0)
        self.assertIsNone(connection.client_metadata)
        self.assertEqual(connection.compression, ())

    async def test_executor_hello_accepts_equivalent_one_values(self):
        proxy = AsyncMongoEcoProxyServer()
        connection = proxy._connections.create(("127.0.0.1", 27017))

        for command_name in ("hello", "isMaster", "ismaster"):
            for command_value in (True, 1.0):
                with self.subTest(command_name=command_name, value=command_value):
                    result = await proxy._executor.execute_command(
                        {command_name: command_value, "$db": "admin"},
                        connection=connection,
                    )
                    self.assertEqual(result["ok"], 1.0)

        self.assertEqual(connection.hello_count, 6)

    async def test_static_admin_wire_response_fields_are_exact(self):
        proxy = AsyncMongoEcoProxyServer(mongodb_dialect="8.0")
        connection = proxy._connections.create(("127.0.0.1", 27017))

        async def execute(name: str) -> dict:
            return await proxy._executor.execute_command(
                {name: 1, "$db": "admin"}, connection=connection
            )

        self.assertEqual(await execute("ping"), {"ok": 1.0})
        self.assertEqual(
            await execute("buildInfo"),
            {
                "version": "8.0.0",
                "versionArray": [8, 0, 0, 0],
                "gitVersion": "mongoeco",
                "ok": 1.0,
            },
        )
        host_info = await execute("hostInfo")
        self.assertEqual(set(host_info), {"system", "os", "extra", "ok"})
        self.assertEqual(
            set(host_info["system"]),
            {"hostname", "cpuArch", "numCores", "memSizeMB"},
        )
        self.assertEqual(set(host_info["os"]), {"type", "name", "version"})
        self.assertEqual(set(host_info["extra"]), {"pythonVersion"})
        self.assertIsInstance(host_info["system"]["hostname"], str)
        self.assertIsInstance(host_info["system"]["cpuArch"], str)
        self.assertGreater(host_info["system"]["numCores"], 0)
        self.assertEqual(host_info["system"]["memSizeMB"], 0)
        for field_name in ("type", "name", "version"):
            self.assertIsInstance(host_info["os"][field_name], str)
        self.assertIsInstance(host_info["extra"]["pythonVersion"], str)
        self.assertEqual(host_info["ok"], 1.0)

        cmd_line = await execute("getCmdLineOpts")
        self.assertEqual(set(cmd_line), {"argv", "parsed", "ok"})
        self.assertIsInstance(cmd_line["argv"], list)
        self.assertTrue(all(isinstance(item, str) for item in cmd_line["argv"]))
        self.assertEqual(set(cmd_line["parsed"]), {"net", "storage"})
        self.assertEqual(
            cmd_line["parsed"],
            {"net": {"bindIp": "127.0.0.1", "port": 0}, "storage": {}},
        )
        self.assertEqual(cmd_line["ok"], 1.0)
        self.assertEqual(
            await execute("whatsmyuri"),
            {"you": "127.0.0.1:27017", "ok": 1.0},
        )
        other_connection = proxy._connections.create(("127.0.0.1", 27018))
        self.assertEqual(
            await proxy._executor.execute_command(
                {"whatsmyuri": 1, "$db": "admin"},
                connection=other_connection,
            ),
            {"you": "127.0.0.1:27018", "ok": 1.0},
        )

    async def test_static_admin_wire_requests_reject_invalid_flags_and_database(self):
        proxy = AsyncMongoEcoProxyServer()
        connection = proxy._connections.create(("127.0.0.1", 27017))
        for command_name in (
            "ping", "buildInfo", "hostInfo", "getCmdLineOpts", "whatsmyuri"
        ):
            for command_value in (0, "1", None):
                with (
                    self.subTest(command=command_name, value=command_value),
                    self.assertRaisesRegex(
                        OperationFailure, "requires the command value 1"
                    ),
                ):
                    await proxy._executor.execute_command(
                        {command_name: command_value, "$db": "admin"},
                        connection=connection,
                    )
            with (
                self.subTest(command=command_name, database=""),
                self.assertRaisesRegex(OperationFailure, "non-empty string"),
            ):
                await proxy._executor.execute_command(
                    {command_name: 1, "$db": ""}, connection=connection
                )

    async def test_executor_wire_failpoint_is_local_fail_command_only(self):
        proxy = AsyncMongoEcoProxyServer()
        connection = proxy._connections.create(("127.0.0.1", 27017))

        configured = await proxy._executor.execute_command(
            {
                "configureFailPoint": "failCommand",
                "mode": {"times": 1},
                "data": {"failCommands": ["ping"], "errorCode": 123},
                "$db": "admin",
            },
            connection=connection,
        )
        self.assertEqual(configured["failPoint"], "failCommand")
        self.assertTrue(configured["enabled"])
        with self.assertRaisesRegex(
            OperationFailure, "failCommand failpoint triggered"
        ):
            await proxy._executor.execute_command(
                {"ping": 1, "$db": "admin"},
                connection=connection,
            )
        self.assertEqual(
            await proxy._executor.execute_command(
                {"ping": 1, "$db": "admin"},
                connection=connection,
            ),
            {"ok": 1.0},
        )

        with self.assertRaisesRegex(OperationFailure, "only supports failCommand"):
            await proxy._executor.execute_command(
                {"configureFailPoint": "other", "mode": "off", "$db": "admin"},
                connection=connection,
            )

    async def test_wire_rename_and_drop_database_preserve_invalid_input(self):
        proxy = AsyncMongoEcoProxyServer()
        connection = proxy._connections.create(("127.0.0.1", 27017))
        await proxy._executor.execute_command(
            {"create": "source", "$db": "db"}, connection=connection
        )
        await proxy._executor.execute_command(
            {"insert": "source", "documents": [{"_id": 1}], "$db": "db"},
            connection=connection,
        )

        with self.assertRaisesRegex(OperationFailure, "admin database"):
            await proxy._executor.execute_command(
                {"renameCollection": "other.source", "to": "db.target", "$db": "db"},
                connection=connection,
            )
        for invalid in (0, "drop", 1.0):
            with self.subTest(invalid=invalid), self.assertRaisesRegex(
                OperationFailure, "wire dropDatabase requires the command value 1"
            ):
                await proxy._executor.execute_command(
                    {"dropDatabase": invalid, "$db": "db"},
                    connection=connection,
                )

        names_before = await proxy._executor.execute_command(
            {"listCollections": 1, "$db": "db"}, connection=connection
        )
        self.assertEqual(
            [item["name"] for item in names_before["cursor"]["firstBatch"]],
            ["source"],
        )
        renamed = await proxy._executor.execute_command(
            {"renameCollection": "db.source", "to": "db.target", "$db": "admin"},
            connection=connection,
        )
        self.assertEqual(renamed, {"ok": 1.0})
        dropped = await proxy._executor.execute_command(
            {"dropDatabase": 1, "$db": "db"}, connection=connection
        )
        self.assertEqual(dropped, {"dropped": "db", "ok": 1.0})
        names_after = await proxy._executor.execute_command(
            {"listCollections": 1, "$db": "db"}, connection=connection
        )
        self.assertEqual(names_after["cursor"]["firstBatch"], [])

    async def test_executor_rejects_commands_outside_wire_surface(self):
        proxy = AsyncMongoEcoProxyServer()
        connection = proxy._connections.create(("127.0.0.1", 27017))

        with self.assertRaisesRegex(OperationFailure, "no such command"):
            await proxy._executor.execute_command(
                {"__unsupported__": 1, "$db": "admin"},
                connection=connection,
            )

    async def test_executor_validates_db_and_legacy_namespace(self):
        proxy = AsyncMongoEcoProxyServer()
        connection = proxy._connections.create(("127.0.0.1", 27017))

        with self.assertRaisesRegex(OperationFailure, "non-empty string"):
            await proxy._executor.execute_command({"ping": 1}, connection=connection)

        with self.assertRaisesRegex(OperationFailure, "wire command name must be a non-empty string"):
            await proxy._executor.execute_command({1: "ping", "$db": "admin"}, connection=connection)  # type: ignore[dict-item]

        with self.assertRaisesRegex(OperationFailure, "legacy OP_QUERY only supports command namespaces"):
            await proxy._executor.execute_legacy_query(
                "alpha.events",
                {"ping": 1},
                connection=connection,
            )

    async def test_executor_normalizes_legacy_query_wrappers_and_batch_size(self):
        proxy = AsyncMongoEcoProxyServer()
        connection = proxy._connections.create(("127.0.0.1", 27017))
        captured: dict[str, object] = {}

        class _Database:
            async def command(self, command_document, session=None):
                captured.update(command_document)
                return {
                    "cursor": {
                        "id": 0,
                        "ns": "alpha.events",
                        "firstBatch": [{"seq": 1}, {"seq": 2}, {"seq": 3}],
                    },
                    "ok": 1.0,
                }

        with patch.object(proxy._client, "get_database", return_value=_Database()):
            result = await proxy._executor.execute_legacy_query(
                "alpha.$cmd",
                {
                    "$query": {"find": "events", "filter": {"kind": "view"}},
                    "$orderby": {"seq": 1},
                    "$readPreference": {"mode": "primaryPreferred"},
                },
                connection=connection,
                number_to_return=2,
            )

        self.assertEqual(captured["find"], "events")
        self.assertEqual(captured["sort"], {"seq": 1})
        self.assertEqual(captured["batchSize"], 2)
        self.assertEqual(result["cursor"]["firstBatch"], [{"seq": 1}, {"seq": 2}])

    async def test_executor_applies_legacy_number_to_return_to_cursor_commands(self):
        proxy = AsyncMongoEcoProxyServer()
        connection = proxy._connections.create(("127.0.0.1", 27017))
        captured: dict[str, object] = {}

        class _Database:
            async def command(self, command_document, session=None):
                captured.update(command_document)
                return {
                    "cursor": {
                        "id": 0,
                        "ns": "alpha.$cmd.listCollections",
                        "firstBatch": [{"name": "events"}],
                    },
                    "ok": 1.0,
                }

        with patch.object(proxy._client, "get_database", return_value=_Database()):
            await proxy._executor.execute_legacy_query(
                "alpha.$cmd",
                {"listCollections": 1},
                connection=connection,
                number_to_return=7,
            )

        self.assertEqual(captured["cursor"], {"batchSize": 7})

    async def test_executor_rejects_empty_command_document(self):
        proxy = AsyncMongoEcoProxyServer()
        connection = proxy._connections.create(("127.0.0.1", 27017))

        with self.assertRaisesRegex(OperationFailure, "executable command"):
            await proxy._executor.execute_command(
                {"$db": "admin", "$audit": {}},
                connection=connection,
            )

    async def test_executor_validates_passthrough_command_payload_shapes_early(self):
        proxy = AsyncMongoEcoProxyServer()
        connection = proxy._connections.create(("127.0.0.1", 27017))

        with self.assertRaisesRegex(OperationFailure, "wire find requires a non-empty collection name"):
            await proxy._executor.execute_command(
                {"find": "", "$db": "alpha"},
                connection=connection,
            )

        with self.assertRaisesRegex(OperationFailure, "wire listDatabases requires the command value 1"):
            await proxy._executor.execute_command(
                {"listDatabases": 0, "$db": "admin"},
                connection=connection,
            )

        with self.assertRaisesRegex(OperationFailure, "explain.explain.*wrong type"):
            await proxy._executor.execute_command(
                {"explain": 1, "$db": "alpha"},
                connection=connection,
            )

        with self.assertRaisesRegex(OperationFailure, "explain.verbosity.*wrong type"):
            await proxy._executor.execute_command(
                {"explain": {"find": "events"}, "verbosity": 1, "$db": "alpha"},
                connection=connection,
            )

        with self.assertRaisesRegex(OperationFailure, "wire aggregate requires a pipeline list"):
            await proxy._executor.execute_command(
                {"aggregate": "events", "pipeline": {}, "$db": "alpha"},
                connection=connection,
            )

        with self.assertRaisesRegex(OperationFailure, "cursor field must be missing or an object"):
            await proxy._executor.execute_command(
                {"aggregate": "events", "pipeline": [], "cursor": 1, "$db": "alpha"},
                connection=connection,
            )

        with self.assertRaisesRegex(OperationFailure, "Field 'allowDiskUse' should be a boolean"):
            await proxy._executor.execute_command(
                {"aggregate": "events", "pipeline": [], "allowDiskUse": 1, "$db": "alpha"},
                connection=connection,
            )

        with self.assertRaisesRegex(OperationFailure, "aggregate.let.*wrong type"):
            await proxy._executor.execute_command(
                {"aggregate": "events", "pipeline": [], "let": 1, "$db": "alpha"},
                connection=connection,
            )

        with self.assertRaisesRegex(OperationFailure, "Write batch sizes must be between"):
            await proxy._executor.execute_command(
                {"insert": "events", "documents": [], "$db": "alpha"},
                connection=connection,
            )

        with self.assertRaisesRegex(OperationFailure, "Write batch sizes must be between"):
            await proxy._executor.execute_command(
                {"update": "events", "updates": {}, "$db": "alpha"},
                connection=connection,
            )

        with self.assertRaisesRegex(OperationFailure, "Write batch sizes must be between"):
            await proxy._executor.execute_command(
                {"delete": "events", "deletes": [], "$db": "alpha"},
                connection=connection,
            )

        with self.assertRaisesRegex(OperationFailure, "BSON field 'skip' value must be >= 0"):
            await proxy._executor.execute_command(
                {"count": "events", "skip": -1, "$db": "alpha"},
                connection=connection,
            )

        with self.assertRaisesRegex(OperationFailure, "count.query.*wrong type"):
            await proxy._executor.execute_command(
                {"count": "events", "query": 1, "$db": "alpha"},
                connection=connection,
            )

        with self.assertRaisesRegex(OperationFailure, "FieldPath cannot be constructed with empty string"):
            await proxy._executor.execute_command(
                {"distinct": "events", "key": "", "$db": "alpha"},
                connection=connection,
            )

        with self.assertRaisesRegex(OperationFailure, "Expected field projection.*to be of type object"):
            await proxy._executor.execute_command(
                {"find": "events", "projection": 1, "$db": "alpha"},
                connection=connection,
            )

        with self.assertRaisesRegex(OperationFailure, "Expected field sort.*to be of type object"):
            await proxy._executor.execute_command(
                {"find": "events", "sort": 1, "$db": "alpha"},
                connection=connection,
            )

        with self.assertRaisesRegex(OperationFailure, "BSON field 'batchSize' value must be >= 0"):
            await proxy._executor.execute_command(
                {"find": "events", "batchSize": -1, "$db": "alpha"},
                connection=connection,
            )

        with self.assertRaises(OperationFailure) as missing:
            await proxy._executor.execute_command(
                {"validate": "events", "comment": 1, "$db": "alpha"},
                connection=connection,
            )
        self.assertEqual(missing.exception.code, 26)

        reply = await proxy._executor.execute_command(
                {"connectionStatus": 1, "showPrivileges": 1, "$db": "admin"},
                connection=connection,
            )
        self.assertEqual(reply["ok"], 1.0)

        with self.assertRaisesRegex(OperationFailure, "Scale factor must be greater than zero"):
            await proxy._executor.execute_command(
                {"dbStats": 1, "scale": 0, "$db": "alpha"},
                connection=connection,
            )

        with self.assertRaisesRegex(OperationFailure, "wire dbHash collections must be a list of non-empty strings"):
            await proxy._executor.execute_command(
                {"dbHash": 1, "collections": ["events", ""], "$db": "alpha"},
                connection=connection,
            )

        with self.assertRaisesRegex(OperationFailure, "wire dbHash comment must be a string"):
            await proxy._executor.execute_command(
                {"dbHash": 1, "comment": 1, "$db": "alpha"},
                connection=connection,
            )

        with self.assertRaisesRegex(OperationFailure, "BSON field 'scale' value must be >= 1"):
            await proxy._executor.execute_command(
                {"collStats": "events", "scale": 0, "$db": "alpha"},
                connection=connection,
            )

        with self.assertRaisesRegex(OperationFailure, "wire profile level must be an integer"):
            await proxy._executor.execute_command(
                {"profile": "bad", "$db": "alpha"},
                connection=connection,
            )

        with self.assertRaisesRegex(OperationFailure, "wire profile slowms must be an integer"):
            await proxy._executor.execute_command(
                {"profile": 2, "slowms": "bad", "$db": "alpha"},
                connection=connection,
            )

        listed_collections = await proxy._executor.execute_command(
            {"listCollections": 1, "comment": 1, "$db": "alpha"},
            connection=connection,
        )
        self.assertEqual(listed_collections["ok"], 1.0)

        with self.assertRaises(OperationFailure) as missing_index_namespace:
            await proxy._executor.execute_command(
                {"listIndexes": "events", "comment": 1, "$db": "alpha"},
                connection=connection,
            )
        self.assertEqual(missing_index_namespace.exception.code, 26)

        with self.assertRaisesRegex(OperationFailure, "wire createIndexes each index specification must be a dict"):
            await proxy._executor.execute_command(
                {"createIndexes": "events", "indexes": [1], "$db": "alpha"},
                connection=connection,
            )

        with self.assertRaisesRegex(OperationFailure, "dropIndexes.index.*wrong type"):
            await proxy._executor.execute_command(
                {"dropIndexes": "events", "index": 1.5, "$db": "alpha"},
                connection=connection,
            )

        with self.assertRaisesRegex(OperationFailure, "findAndModify.let.*wrong type"):
            await proxy._executor.execute_command(
                {"findAndModify": "events", "query": {}, "update": {"$set": {"a": 1}}, "let": 1, "$db": "alpha"},
                connection=connection,
            )

    async def test_executor_passthrough_requires_document_response(self):
        proxy = AsyncMongoEcoProxyServer()
        connection = proxy._connections.create(("127.0.0.1", 27017))

        class _BadDatabase:
            async def command(self, command_document, session=None):
                return ["not-a-document"]

        with patch.object(proxy._client, "get_database", return_value=_BadDatabase()):
            with self.assertRaisesRegex(OperationFailure, "document response"):
                await proxy._executor.execute_command(
                    {"ping": 1, "$db": "admin"},
                    connection=connection,
                )

    async def test_executor_passthrough_admin_commands_materialize_cursor_and_document_shapes(self):
        proxy = AsyncMongoEcoProxyServer()
        connection = proxy._connections.create(("127.0.0.1", 27017))

        class _Database:
            async def command(self, command_document, session=None):
                command_name = next(iter(command_document))
                if command_name == "listCollections":
                    return {
                        "cursor": {
                            "id": 0,
                            "ns": "alpha.$cmd.listCollections",
                            "firstBatch": [{"name": "events", "type": "collection"}],
                        },
                        "ok": 1.0,
                    }
                if command_name == "listIndexes":
                    return {
                        "cursor": {
                            "id": 0,
                            "ns": "alpha.$cmd.listIndexes.events",
                            "firstBatch": [{"name": "_id_", "key": {"_id": 1}}],
                        },
                        "ok": 1.0,
                    }
                if command_name == "dbStats":
                    return {"db": "alpha", "collections": 1, "ok": 1.0}
                if command_name == "findAndModify":
                    return {"value": {"_id": 1, "kind": "view"}, "ok": 1.0}
                raise AssertionError(command_name)

        with patch.object(proxy._client, "get_database", return_value=_Database()):
            collections = await proxy._executor.execute_command(
                {"listCollections": 1, "$db": "alpha"},
                connection=connection,
            )
            indexes = await proxy._executor.execute_command(
                {"listIndexes": "events", "$db": "alpha"},
                connection=connection,
            )
            db_stats = await proxy._executor.execute_command(
                {"dbStats": 1, "$db": "alpha"},
                connection=connection,
            )
            find_and_modify = await proxy._executor.execute_command(
                {"findAndModify": "events", "query": {}, "remove": True, "$db": "alpha"},
                connection=connection,
            )

        self.assertEqual(collections["cursor"]["firstBatch"], [{"name": "events", "type": "collection"}])
        self.assertEqual(indexes["cursor"]["firstBatch"], [{"name": "_id_", "key": {"_id": 1}}])
        self.assertEqual(db_stats, {"db": "alpha", "collections": 1, "ok": 1.0})
        self.assertEqual(find_and_modify, {"value": {"_id": 1, "kind": "view"}, "ok": 1.0})

    async def test_executor_passthrough_requires_auth_when_wire_auth_is_enabled(self):
        proxy = AsyncMongoEcoProxyServer(
            auth_users=(
                WireAuthUser(
                    username="ada",
                    password="secret",
                    source="admin",
                    mechanisms=("SCRAM-SHA-256",),
                ),
            )
        )
        connection = proxy._connections.create(("127.0.0.1", 27017))

        class _Database:
            async def command(self, command_document, session=None):
                return {"ok": 1.0}

        with patch.object(proxy._client, "get_database", return_value=_Database()):
            with self.assertRaisesRegex(OperationFailure, "Authentication required for listDatabases"):
                await proxy._executor.execute_command(
                    {"listDatabases": 1, "$db": "admin"},
                    connection=connection,
                )

            result = await proxy._executor.execute_command(
                {"connectionStatus": 1, "$db": "admin"},
                connection=connection,
            )

        self.assertEqual(result["ok"], 1.0)

    async def test_executor_connection_status_rewrites_auth_info_from_connection(self):
        proxy = AsyncMongoEcoProxyServer()
        connection = proxy._connections.create(("127.0.0.1", 27017))
        connection.authenticate(
            username="ada",
            db="admin",
            mechanism="SCRAM-SHA-256",
            roles=({"role": "root", "db": "admin"},),
        )

        class _Database:
            async def command(self, command_document, session=None):
                return {
                    "authInfo": {
                        "authenticatedUsers": [{"user": "ignored"}],
                        "authenticatedUserRoles": [{"role": "ignored"}],
                        "authenticatedUserPrivileges": [{"resource": {"db": "admin"}}],
                    },
                    "ok": 1.0,
                }

        with patch.object(proxy._client, "get_database", return_value=_Database()):
            result = await proxy._executor.execute_command(
                {"connectionStatus": 1, "$db": "admin"},
                connection=connection,
            )

        self.assertEqual(
            result["authInfo"]["authenticatedUsers"],
            [{"user": "ada", "db": "admin", "mechanism": "SCRAM-SHA-256"}],
        )
        self.assertEqual(
            result["authInfo"]["authenticatedUserRoles"],
            [{"role": "root", "db": "admin"}],
        )
        self.assertEqual(result["authInfo"]["authenticatedUserPrivileges"], [])

    async def test_executor_handles_kill_logout_and_transaction_commands(self):
        proxy = AsyncMongoEcoProxyServer()
        connection = proxy._connections.create(("127.0.0.1", 27017))
        connection.authenticate(
            username="ada",
            db="admin",
            mechanism="SCRAM-SHA-256",
        )
        cursor_result = proxy._cursor_store.materialize_command_result(
            {"find": "events", "batchSize": 1},
            {
                "cursor": {
                    "id": 0,
                    "ns": "alpha.events",
                    "firstBatch": [{"seq": 1}, {"seq": 2}],
                },
                "ok": 1.0,
            },
            connection=connection,
        )
        cursor_id = cursor_result["cursor"]["id"]
        lsid = {"id": "wire-txn"}
        session = proxy._session_store.resolve_for_command(
            proxy._client,
            {
                "lsid": lsid,
                "find": "events",
                "txnNumber": BsonInt64(1),
                "startTransaction": True,
                "autocommit": False,
            },
            capability=resolve_wire_command_capability("find"),
            connection=connection,
        )
        assert session is not None

        killed = await proxy._executor.execute_command(
            {"killCursors": "events", "cursors": [cursor_id], "$db": "alpha"},
            connection=connection,
        )
        self.assertEqual(killed["cursorsKilled"], [cursor_id])

        committed = await proxy._executor.execute_command(
            {
                "commitTransaction": 1,
                "$db": "admin",
                "lsid": lsid,
                "txnNumber": BsonInt64(1),
                "autocommit": False,
            },
            connection=connection,
        )
        self.assertEqual(committed, {"ok": 1.0})
        self.assertFalse(session.transaction_active)

        proxy._session_store.resolve_for_command(
            proxy._client,
            {
                "lsid": lsid,
                "find": "events",
                "txnNumber": BsonInt64(2),
                "startTransaction": True,
                "autocommit": False,
            },
            capability=resolve_wire_command_capability("find"),
            connection=connection,
        )
        aborted = await proxy._executor.execute_command(
            {
                "abortTransaction": 1,
                "$db": "admin",
                "lsid": lsid,
                "txnNumber": BsonInt64(2),
                "autocommit": False,
            },
            connection=connection,
        )
        self.assertEqual(aborted, {"ok": 1.0})
        self.assertFalse(session.transaction_active)

        logged_out = await proxy._executor.execute_command(
            {"logout": 1, "$db": "admin"},
            connection=connection,
        )
        self.assertEqual(logged_out, {"ok": 1.0})
        self.assertEqual(connection.authenticated_users, [])

    async def test_executor_rejects_cross_namespace_cursor_use(self):
        proxy = AsyncMongoEcoProxyServer()
        connection = proxy._connections.create(("127.0.0.1", 27017))
        connection.authenticate(
            username="ada",
            db="admin",
            mechanism="SCRAM-SHA-256",
        )
        result = proxy._cursor_store.materialize_command_result(
            {"find": "events", "batchSize": 1},
            {
                "cursor": {
                    "id": 0,
                    "ns": "alpha.events",
                    "firstBatch": [{"seq": 1}, {"seq": 2}],
                },
                "ok": 1.0,
            },
            connection=connection,
        )
        cursor_id = result["cursor"]["id"]

        with self.assertRaisesRegex(OperationFailure, "namespace"):
            await proxy._executor.execute_command(
                {"getMore": cursor_id, "collection": "events", "$db": "beta"},
                connection=connection,
            )
        rejected = await proxy._executor.execute_command(
            {"killCursors": "events", "cursors": [cursor_id], "$db": "beta"},
            connection=connection,
        )
        self.assertEqual(rejected["cursorsKilled"], [])
        self.assertEqual(rejected["cursorsUnknown"], [])
        correct = await proxy._executor.execute_command(
            {"getMore": cursor_id, "collection": "events", "$db": "alpha"},
            connection=connection,
        )
        self.assertEqual(correct["cursor"]["nextBatch"], [{"seq": 2}])

    async def test_executor_get_more_in_same_namespace(self):
        proxy = AsyncMongoEcoProxyServer()
        connection = proxy._connections.create(("127.0.0.1", 27017))
        connection.authenticate(
            username="ada",
            db="admin",
            mechanism="SCRAM-SHA-256",
        )
        first = proxy._cursor_store.materialize_command_result(
            {"find": "events", "batchSize": 1},
            {
                "cursor": {
                    "id": 0,
                    "ns": "alpha.events",
                    "firstBatch": [{"seq": 1}, {"seq": 2}],
                },
                "ok": 1.0,
            },
            connection=connection,
        )
        cursor_id = first["cursor"]["id"]
        result = await proxy._executor.execute_command(
            {"getMore": cursor_id, "collection": "events", "$db": "alpha"},
            connection=connection,
        )
        self.assertEqual(
            result,
            {
                "cursor": {
                    "id": 0,
                    "ns": "alpha.events",
                    "nextBatch": [{"seq": 2}],
                },
                "ok": 1.0,
            },
        )

    async def test_executor_get_more_preserves_creating_session(self):
        proxy = AsyncMongoEcoProxyServer()
        connection = proxy._connections.create(("127.0.0.1", 27017))
        collection = proxy._client.get_database("alpha").get_collection("events")
        await collection.insert_many([{"seq": 1}, {"seq": 2}])
        lsid = {"tenant": "one", "id": "session-1"}
        first = await proxy._executor.execute_command(
            {
                "find": "events",
                "filter": {},
                "batchSize": 1,
                "$db": "alpha",
                "lsid": lsid,
            },
            connection=connection,
        )
        cursor_id = first["cursor"]["id"]
        self.assertGreater(cursor_id, 0)

        for wrong_lsid in (None, {"id": "other", "tenant": "one"}):
            with self.subTest(wrong_lsid=wrong_lsid):
                body = {"getMore": cursor_id, "collection": "events", "$db": "alpha"}
                if wrong_lsid is not None:
                    body["lsid"] = wrong_lsid
                with self.assertRaisesRegex(OperationFailure, "session"):
                    await proxy._executor.execute_command(body, connection=connection)

        correct = await proxy._executor.execute_command(
            {
                "getMore": cursor_id,
                "collection": "events",
                "$db": "alpha",
                "lsid": {"id": "session-1", "tenant": "one"},
            },
            connection=connection,
        )
        self.assertEqual(correct["cursor"]["id"], 0)
        self.assertEqual([item["seq"] for item in correct["cursor"]["nextBatch"]], [2])

        another = await proxy._executor.execute_command(
            {
                "find": "events",
                "filter": {},
                "batchSize": 1,
                "$db": "alpha",
                "lsid": lsid,
            },
            connection=connection,
        )
        rejected_kill = await proxy._executor.execute_command(
            {
                "killCursors": "events",
                "cursors": [another["cursor"]["id"]],
                "$db": "alpha",
                "lsid": {"id": "other", "tenant": "one"},
            },
            connection=connection,
        )
        self.assertEqual(rejected_kill["cursorsKilled"], [])
        self.assertEqual(rejected_kill["cursorsUnknown"], [])
        killed = await proxy._executor.execute_command(
            {
                "killCursors": "events",
                "cursors": [another["cursor"]["id"]],
                "$db": "alpha",
            },
            connection=connection,
        )
        self.assertEqual(killed["cursorsKilled"], [another["cursor"]["id"]])

    async def test_executor_get_more_with_creating_session(self):
        proxy = AsyncMongoEcoProxyServer()
        connection = proxy._connections.create(("127.0.0.1", 27017))
        collection = proxy._client.get_database("alpha").get_collection("events")
        await collection.insert_many([{"seq": 1}, {"seq": 2}])
        lsid = {"tenant": "one", "id": "session-positive"}
        first = await proxy._executor.execute_command(
            {"find": "events", "batchSize": 1, "$db": "alpha", "lsid": lsid},
            connection=connection,
        )
        cursor_id = first["cursor"]["id"]
        self.assertGreater(cursor_id, 0)
        page = await proxy._executor.execute_command(
            {
                "getMore": cursor_id,
                "collection": "events",
                "$db": "alpha",
                "lsid": {"id": "session-positive", "tenant": "one"},
            },
            connection=connection,
        )
        self.assertEqual(page["cursor"]["id"], 0)
        self.assertEqual([item["seq"] for item in page["cursor"]["nextBatch"]], [2])

        second = await proxy._executor.execute_command(
            {"find": "events", "batchSize": 1, "$db": "alpha", "lsid": lsid},
            connection=connection,
        )
        killed = await proxy._executor.execute_command(
            {
                "killCursors": "events",
                "cursors": [second["cursor"]["id"]],
                "$db": "alpha",
                "lsid": {"id": "session-positive", "tenant": "one"},
            },
            connection=connection,
        )
        self.assertEqual(killed["cursorsKilled"], [second["cursor"]["id"]])

        third = await proxy._executor.execute_command(
            {"find": "events", "batchSize": 1, "$db": "alpha", "lsid": lsid},
            connection=connection,
        )
        killed_without_lsid = await proxy._executor.execute_command(
            {
                "killCursors": "events",
                "cursors": [third["cursor"]["id"]],
                "$db": "alpha",
            },
            connection=connection,
        )
        self.assertEqual(
            killed_without_lsid["cursorsKilled"], [third["cursor"]["id"]]
        )

    async def test_executor_cursor_rejects_another_authenticated_user(self):
        proxy = AsyncMongoEcoProxyServer(
            auth_users=(WireAuthUser("ada", "secret"), WireAuthUser("bob", "secret")),
        )
        ada = proxy._connections.create(("127.0.0.1", 27017))
        ada.authenticate(username="ada", db="admin", mechanism="SCRAM-SHA-256")
        bob = proxy._connections.create(("127.0.0.1", 27018))
        bob.authenticate(username="bob", db="admin", mechanism="SCRAM-SHA-256")
        collection = proxy._client.get_database("alpha").get_collection("events")
        await collection.insert_many([{"seq": 1}, {"seq": 2}])
        first = await proxy._executor.execute_command(
            {"find": "events", "batchSize": 1, "$db": "alpha"},
            connection=ada,
        )
        cursor_id = first["cursor"]["id"]

        with self.assertRaisesRegex(OperationFailure, "user"):
            await proxy._executor.execute_command(
                {"getMore": cursor_id, "collection": "events", "$db": "alpha"},
                connection=bob,
            )
        rejected = await proxy._executor.execute_command(
            {"killCursors": "events", "cursors": [cursor_id], "$db": "alpha"},
            connection=bob,
        )
        self.assertEqual(rejected["cursorsKilled"], [])
        self.assertEqual(rejected["cursorsUnknown"], [])

        another_ada = proxy._connections.create(("127.0.0.1", 27019))
        another_ada.authenticate(
            username="ada", db="admin", mechanism="SCRAM-SHA-256"
        )
        correct = await proxy._executor.execute_command(
            {"getMore": cursor_id, "collection": "events", "$db": "alpha"},
            connection=another_ada,
        )
        self.assertEqual([item["seq"] for item in correct["cursor"]["nextBatch"]], [2])

    async def test_executor_cursor_accepts_same_user_on_another_connection(self):
        proxy = AsyncMongoEcoProxyServer(
            auth_users=(WireAuthUser("ada", "secret"),),
        )
        first_connection = proxy._connections.create(("127.0.0.1", 27017))
        first_connection.authenticate(
            username="ada", db="admin", mechanism="SCRAM-SHA-256"
        )
        second_connection = proxy._connections.create(("127.0.0.1", 27018))
        second_connection.authenticate(
            username="ada", db="admin", mechanism="SCRAM-SHA-1"
        )
        collection = proxy._client.get_database("alpha").get_collection("events")
        await collection.insert_many([{"seq": 1}, {"seq": 2}])
        first = await proxy._executor.execute_command(
            {"find": "events", "batchSize": 1, "$db": "alpha"},
            connection=first_connection,
        )
        cursor_id = first["cursor"]["id"]
        page = await proxy._executor.execute_command(
            {"getMore": cursor_id, "collection": "events", "$db": "alpha"},
            connection=second_connection,
        )
        self.assertEqual([item["seq"] for item in page["cursor"]["nextBatch"]], [2])

        another = await proxy._executor.execute_command(
            {"find": "events", "batchSize": 1, "$db": "alpha"},
            connection=first_connection,
        )
        killed = await proxy._executor.execute_command(
            {
                "killCursors": "events",
                "cursors": [another["cursor"]["id"]],
                "$db": "alpha",
            },
            connection=second_connection,
        )
        self.assertEqual(killed["cursorsKilled"], [another["cursor"]["id"]])

    async def test_executor_validates_auth_session_and_cursor_shapes_early(self):
        proxy = AsyncMongoEcoProxyServer(
            auth_users=(
                WireAuthUser(
                    username="ada",
                    password="secret",
                    source="admin",
                    mechanisms=("SCRAM-SHA-256",),
                ),
            )
        )
        connection = proxy._connections.create(("127.0.0.1", 27017))

        with self.assertRaisesRegex(OperationFailure, "wire authenticate requires the command value 1"):
            await proxy._executor.execute_command(
                {"authenticate": 0, "mechanism": "SCRAM-SHA-256", "user": "ada", "pwd": "secret", "$db": "admin"},
                connection=connection,
            )

        with self.assertRaisesRegex(OperationFailure, "authenticate requires mechanism"):
            await proxy._executor.execute_command(
                {"authenticate": 1, "user": "ada", "pwd": "secret", "$db": "admin"},
                connection=connection,
            )

        with self.assertRaisesRegex(OperationFailure, "wire saslContinue requires the command value 1"):
            await proxy._executor.execute_command(
                {"saslContinue": 0, "conversationId": 1, "payload": Binary(b"abc"), "$db": "admin"},
                connection=connection,
            )

        with self.assertRaisesRegex(OperationFailure, "saslContinue requires conversationId"):
            await proxy._executor.execute_command(
                {"saslContinue": 1, "conversationId": "bad", "payload": Binary(b"abc"), "$db": "admin"},
                connection=connection,
            )

        with self.assertRaisesRegex(OperationFailure, "wire endSessions requires a list"):
            await proxy._executor.execute_command(
                {"endSessions": "bad", "$db": "admin"},
                connection=connection,
            )

        with self.assertRaisesRegex(OperationFailure, "wire getMore cursor id must be an integer"):
            await proxy._executor.execute_command(
                {"getMore": "bad", "collection": "events", "$db": "alpha"},
                connection=connection,
            )

        with self.assertRaisesRegex(OperationFailure, "wire getMore cursor id must be an integer"):
            await proxy._executor.execute_command(
                {"getMore": True, "collection": "events", "$db": "alpha"},
                connection=connection,
            )

        with self.assertRaisesRegex(OperationFailure, "wire getMore requires a non-empty collection name"):
            await proxy._executor.execute_command(
                {"getMore": 1, "collection": "", "$db": "alpha"},
                connection=connection,
            )

        with self.assertRaisesRegex(OperationFailure, "wire getMore batchSize must be a non-negative integer"):
            await proxy._executor.execute_command(
                {"getMore": 1, "collection": "events", "batchSize": -1, "$db": "alpha"},
                connection=connection,
            )

        with self.assertRaisesRegex(OperationFailure, "wire killCursors requires a cursors list"):
            await proxy._executor.execute_command(
                {"killCursors": "events", "cursors": "bad", "$db": "alpha"},
                connection=connection,
            )

        with self.assertRaisesRegex(OperationFailure, "non-empty collection name"):
            await proxy._executor.execute_command(
                {"killCursors": "", "cursors": [], "$db": "alpha"},
                connection=connection,
            )

        with self.assertRaisesRegex(OperationFailure, "cursor ids must be integers"):
            await proxy._executor.execute_command(
                {"killCursors": "events", "cursors": ["bad"], "$db": "alpha"},
                connection=connection,
            )

        with self.assertRaisesRegex(OperationFailure, "cursor ids must be integers"):
            await proxy._executor.execute_command(
                {"killCursors": "events", "cursors": [True], "$db": "alpha"},
                connection=connection,
            )

        with self.assertRaisesRegex(OperationFailure, "wire transaction command requires lsid"):
            await proxy._executor.execute_command(
                {"commitTransaction": 1, "$db": "admin"},
                connection=connection,
            )

    async def test_proxy_start_returns_existing_address_when_already_running(self):
        async with AsyncMongoEcoProxyServer() as proxy:
            first = proxy.address
            second = await proxy.start()
            self.assertEqual(first, second)

    async def test_dispatch_wire_request_returns_error_reply_for_unsupported_opcode_and_query_errors(self):
        proxy = AsyncMongoEcoProxyServer()
        connection = proxy._connections.create(("127.0.0.1", 27017))

        bad_header = parse_message_header(struct.pack("<iiii", 16, 7, 0, 9999))
        response = await proxy._dispatch_wire_request(bad_header, b"", connection=connection)
        decoded = proxy._executor.error_document(OperationFailure("unsupported"))
        self.assertEqual(response[12:16], struct.pack("<i", OP_MSG))
        self.assertTrue(response)

        query_header = parse_message_header(struct.pack("<iiii", 16, 9, 0, OP_QUERY))
        query_payload = b"\x00" * 12
        query_response = await proxy._dispatch_wire_request(query_header, query_payload, connection=connection)
        self.assertEqual(query_response[12:16], struct.pack("<i", 1))

        weird_header = parse_message_header(struct.pack("<iiii", 16, 11, 0, 9999))
        with patch("mongoeco.wire.proxy.WireSurface.supports_opcode", return_value=True):
            weird_response = await proxy._dispatch_wire_request(weird_header, b"", connection=connection)
        self.assertEqual(weird_response[12:16], struct.pack("<i", OP_MSG))

    async def test_executor_normalizes_legacy_queries_rejects_invalid_shapes_and_updates_cursor_specs(self):
        with self.assertRaisesRegex(OperationFailure, "must be a document"):
            WireCommandExecutor._normalize_legacy_query_body([], number_to_return=None)  # type: ignore[arg-type]

        with self.assertRaisesRegex(OperationFailure, "wrapper must contain a document"):
            WireCommandExecutor._normalize_legacy_query_body(
                {"$query": []},
                number_to_return=None,
            )

        with self.assertRaisesRegex(OperationFailure, "must contain a document"):
            WireCommandExecutor._normalize_legacy_query_body(
                {},
                number_to_return=None,
            )

        normalized = WireCommandExecutor._normalize_legacy_query_body(
            {"aggregate": "events", "pipeline": [], "cursor": {}},
            number_to_return=5,
        )
        self.assertEqual(normalized["cursor"], {"batchSize": 5})

    async def test_build_request_context_rejects_invalid_db_and_unsupported_command(self):
        proxy = AsyncMongoEcoProxyServer()
        connection = proxy._connections.create(("127.0.0.1", 27017))

        with self.assertRaisesRegex(OperationFailure, r"\$db must be a non-empty string"):
            proxy._executor._build_request_context({}, connection=connection)

        with self.assertRaisesRegex(OperationFailure, "no such command: 'madeUp'"):
            proxy._executor._build_request_context(
                {"madeUp": 1, "$db": "alpha"},
                connection=connection,
            )

    async def test_executor_rejects_additional_auth_and_admin_shape_errors(self):
        proxy = AsyncMongoEcoProxyServer()
        connection = proxy._connections.create(("127.0.0.1", 27017))

        cases = [
            (
                {
                    "authenticate": 0,
                    "mechanism": "SCRAM-SHA-256",
                    "user": "ada",
                    "db": "admin",
                    "$db": "admin",
                },
                "wire authenticate requires the command value 1",
            ),
            (
                {"authenticate": 1, "mechanism": "SCRAM-SHA-256", "$db": "admin"},
                "authenticate requires user",
            ),
            ({"saslStart": 1, "$db": "admin"}, "saslStart requires mechanism"),
            (
                {"saslContinue": 1, "conversationId": "1", "$db": "admin"},
                "saslContinue requires conversationId",
            ),
            ({"logout": 0, "$db": "admin"}, "wire logout requires the command value 1"),
            (
                {"currentOp": 0, "$db": "admin"},
                "wire currentOp requires the command value 1",
            ),
            (
                {"collStats": "events", "scale": 0, "$db": "alpha"},
                "BSON field 'scale' value must be >= 1",
            ),
            (
                {"dbHash": 1, "collections": [""], "$db": "alpha"},
                "wire dbHash collections must be a list of non-empty strings",
            ),
            (
                {"dbHash": 1, "comment": 1, "$db": "alpha"},
                "wire dbHash comment must be a string",
            ),
            (
                {"listCollections": 1, "nameOnly": "yes", "$db": "alpha"},
                "listCollections.nameOnly.*wrong type",
            ),
            (
                {"listDatabases": 1, "filter": [], "$db": "admin"},
                "wire listDatabases filter must be a document",
            ),
            (
                {"profile": 1, "slowms": "10", "$db": "alpha"},
                "wire profile slowms must be an integer",
            ),
            (
                {
                    "aggregate": "events",
                    "pipeline": [],
                    "allowDiskUse": "yes",
                    "$db": "alpha",
                },
                "Field 'allowDiskUse' should be a boolean",
            ),
            (
                {"aggregate": "events", "pipeline": [], "let": [], "$db": "alpha"},
                "aggregate.let.*wrong type",
            ),
            (
                {
                    "aggregate": "events",
                    "pipeline": [],
                    "cursor": {"batchSize": -1},
                    "$db": "alpha",
                },
                r"BSON field 'batchSize' value must be >= 0",
            ),
            (
                {
                    "createIndexes": "events",
                    "indexes": [{"key": {"title": 1}, "name": "x"}],
                    "maxTimeMS": -1,
                    "$db": "alpha",
                },
                r"wire createIndexes max_time_ms must be >= 0",
            ),
            (
                {"findAndModify": "events", "query": {}, "let": [], "$db": "alpha"},
                "findAndModify.let.*wrong type",
            ),
        ]

        for body, message in cases:
            with self.subTest(body=body):
                with self.assertRaisesRegex(OperationFailure, message):
                    await proxy._executor.execute_command(body, connection=connection)

    async def test_proxy_handle_connection_closes_writer_on_incomplete_read(self):
        proxy = AsyncMongoEcoProxyServer()

        class _Reader:
            def at_eof(self):
                return False

            async def readexactly(self, n):
                raise __import__("asyncio").IncompleteReadError(partial=b"", expected=n)

        class _Writer:
            def __init__(self):
                self.closed = False

            def get_extra_info(self, name):
                return ("127.0.0.1", 27017)

            def write(self, data):
                raise AssertionError("write should not be called")

            async def drain(self):
                return None

            def close(self):
                self.closed = True

            async def wait_closed(self):
                return None

        writer = _Writer()
        await proxy._handle_connection(_Reader(), writer)
        self.assertTrue(writer.closed)

    def test_connection_context_and_registry_support_peer_and_hello_tracking(self):
        registry = WireConnectionRegistry()
        context = registry.create(("10.0.0.1", 27018))
        self.assertEqual(context.peer_address, "10.0.0.1:27018")

        registry.register_hello(
            context,
            "hello",
            {"client": {"driver": {"name": "pymongo"}}, "compression": ["zstd"]},
        )
        self.assertEqual(context.hello_count, 1)
        self.assertEqual(context.client_metadata, {"driver": {"name": "pymongo"}})
        self.assertEqual(context.compression, ("zstd",))

    def test_cursor_store_validates_batch_and_cursor_shapes(self):
        proxy = AsyncMongoEcoProxyServer()
        store = proxy._cursor_store

        result = store.materialize_command_result({"find": "events"}, {"ok": 1.0})
        self.assertEqual(result, {"ok": 1.0})

        result = store.materialize_command_result(
            {"find": "events"},
            {"cursor": {"id": 0, "ns": "alpha.events", "firstBatch": "bad"}, "ok": 1.0},
        )
        self.assertEqual(result["cursor"]["firstBatch"], "bad")

        with self.assertRaisesRegex(TypeError, "batchSize"):
            store.materialize_command_result(
                {"find": "events", "batchSize": -1},
                {"cursor": {"id": 0, "ns": "alpha.events", "firstBatch": []}, "ok": 1.0},
            )

        with self.assertRaisesRegex(OperationFailure, "namespace"):
            store.materialize_command_result(
                {"find": "events", "batchSize": 1},
                {"cursor": {"id": 0, "firstBatch": [1, 2]}, "ok": 1.0},
            )

        with self.assertRaisesRegex(TypeError, "collection must be a string"):
            store.get_more({"getMore": 1, "collection": 1}, db_name="alpha")

        with self.assertRaisesRegex(TypeError, "cursor id must be an integer"):
            store.get_more({"getMore": True, "collection": "events"}, db_name="alpha")

        with self.assertRaisesRegex(TypeError, "batchSize"):
            store.get_more({"getMore": 1, "collection": "events", "batchSize": -1}, db_name="alpha")

        with self.assertRaisesRegex(TypeError, "killCursors must name a collection"):
            store.kill_cursors({"killCursors": "", "cursors": []}, db_name="alpha")

        with self.assertRaisesRegex(TypeError, "cursors must be a list"):
            store.kill_cursors(
                {"killCursors": "events", "cursors": "bad"},
                db_name="alpha",
            )

        with self.assertRaisesRegex(TypeError, "cursor ids must be integers"):
            store.kill_cursors(
                {"killCursors": "events", "cursors": ["bad"]},
                db_name="alpha",
            )
