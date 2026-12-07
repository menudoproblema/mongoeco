"""Transactional SQLite identity lookup and migration from earlier files."""

import asyncio
import json
import sqlite3

from contextlib import closing

import pytest

from mongoeco import MongoClient
from mongoeco.core import codec
from mongoeco.engines import SQLiteEngine, _sqlite_identity
from mongoeco.errors import DuplicateKeyError, OperationFailure


@pytest.mark.parametrize("size", [200, 400, 800])
def test_sqlite_identity_work_depends_on_selected_keys(size, monkeypatch):
    visits = []
    statements = []
    engine = SQLiteEngine()
    original = engine._deserialize_document

    def counted(raw, **kwargs):
        visits.append(raw)
        return original(raw, **kwargs)

    with MongoClient(engine) as client:
        coll = client.identity.cost
        coll.insert_many([{"_id": i} for i in range(size)])
        monkeypatch.setattr(engine, "_deserialize_document", counted)
        coll.insert_one({"_id": size})
        assert not visits
        ids = [0, 2, size // 2, size - 1, size]
        conn = engine._connection
        conn.set_trace_callback(statements.append)
        try:
            assert [row["_id"] for row in coll.find({"_id": {"$in": ids}})] == ids
        finally:
            conn.set_trace_callback(None)
        assert len(visits) == len(ids)
        (query,) = [s for s in statements if s.startswith("SELECT document FROM (")]
        steps = [r[3] for r in conn.execute("EXPLAIN QUERY PLAN " + query)]
        assert any(
            "document_identity_simple" in step and "simple_key=?" in step
            for step in steps
        )
        assert any(
            "SEARCH documents" in step and "storage_key=?" in step for step in steps
        )
        assert not any("SCAN documents" in step for step in steps)


def test_sqlite_checks_bson_after_digest_collisions(monkeypatch):
    monkeypatch.setattr(_sqlite_identity, "_digest", lambda *_: b"same")
    with MongoClient(SQLiteEngine()) as client:
        coll = client.identity.collisions
        coll.insert_many([{"_id": i} for i in range(10)])
        coll.insert_one({"_id": 25})
        with pytest.raises(DuplicateKeyError):
            coll.insert_one({"_id": 9.0})
        query = {"_id": {"$in": [3.0, 7.0]}}
        assert list(coll.find(query).sort("_id", -1).skip(1).limit(1)) == [{"_id": 3}]
        assert list(coll.find(query).skip(1).limit(1)) == [{"_id": 7}]
        assert coll.count_documents(query) == len(query["_id"]["$in"])
        assert coll.count_documents(query, skip=1, limit=1) == 1
        plan = (
            coll.find(query).sort("_id", -1).limit(1).explain()["details"]["pushdown"]
        )
        assert plan["contractMode"] == "sql-prefilter"
        assert not plan["sqlPredicateExact"]
        assert plan["residualRequired"]
        assert plan["windowOwner"] == "python"


def _legacy_file(path):
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute(
            "CREATE TABLE documents (db_name TEXT, coll_name TEXT, storage_key TEXT, "
            "document TEXT, PRIMARY KEY (db_name,coll_name,storage_key))"
        )
        code = {"$mongoeco": {"type": "code", "value": {"code": "0", "scope": None}}}
        rows = [
            ("code", "first", {"_id": 1, "other": code}),
            ("code_id", "second", {"_id": code}),
            ("plain", "misaligned", {"_id": 42, "hello": True}),
            ("plain", "missing", {"v": "no _id"}),
        ]
        conn.executemany(
            "INSERT INTO documents VALUES ('db',?,?,?)",
            [(coll, locator, json.dumps(doc)) for coll, locator, doc in rows],
        )


def _physical_rows(path):
    with closing(sqlite3.connect(path)) as conn:
        return conn.execute(
            "SELECT coll_name,storage_key,document FROM documents ORDER BY rowid"
        ).fetchall()


def test_migration_preserves_bytes_and_decodes_only_identity(tmp_path, monkeypatch):
    path = tmp_path / "legacy.sqlite"
    _legacy_file(path)
    original = _physical_rows(path)
    monkeypatch.setattr(codec, "BsonCode", None)
    for _ in range(2):
        with MongoClient(SQLiteEngine(str(path))) as client:
            assert list(client.db.plain.find({"_id": {"$in": [42.0]}})) == [
                {"_id": 42, "hello": True}
            ]
        assert _physical_rows(path) == original
        with closing(sqlite3.connect(path)) as conn:
            keys = dict(
                conn.execute(
                    "SELECT storage_key,simple_key IS NOT NULL FROM document_identities"
                )
            )
            assert keys == {"first": 1, "second": 0, "misaligned": 1, "missing": 0}


def test_interrupted_migration_can_be_retried(tmp_path, monkeypatch):
    path = tmp_path / "earlier.sqlite"
    _legacy_file(path)
    original = _physical_rows(path)
    store = _sqlite_identity.store_identity
    writes_before_error = 2
    calls = []

    def interrupted(*args):
        store(*args)
        calls.append(None)
        if len(calls) == writes_before_error:
            message = "interrupted backfill"
            raise OSError(message)

    with monkeypatch.context() as patch:
        patch.setattr(_sqlite_identity, "store_identity", interrupted)
        with (
            pytest.raises(OSError, match="interrupted backfill"),
            MongoClient(SQLiteEngine(str(path))),
        ):
            pass
    assert _physical_rows(path) == original
    with closing(sqlite3.connect(path)) as conn:
        assert not conn.execute(
            "SELECT name FROM sqlite_schema WHERE name LIKE 'document_identit%'"
        ).fetchall()
    with MongoClient(SQLiteEngine(str(path))) as client:
        assert list(client.db.plain.find({"_id": {"$in": [42]}})) == [
            {"_id": 42, "hello": True}
        ]
    assert _physical_rows(path) == original


@pytest.mark.parametrize("from_async_loop", [False, True])
def test_failed_client_open_closes_its_loop_and_the_same_client_can_retry(
    tmp_path, monkeypatch, from_async_loop
):
    path = tmp_path / "retry.sqlite"
    _legacy_file(path)
    engine = SQLiteEngine(str(path))
    connect = engine.connect
    attempts = []

    async def fail_once():
        attempts.append(asyncio.get_running_loop())
        if len(attempts) == 1:
            message = "initial open interrupted"
            raise OSError(message)
        await connect()

    monkeypatch.setattr(engine, "connect", fail_once)

    def exercise():
        client = MongoClient(engine)
        try:
            with pytest.raises(OSError, match="initial open interrupted"), client:
                pass
            assert attempts[0].is_closed()
            with client:
                assert client.db.plain.count_documents({"_id": 42}) == 1
            first_loop, retry_loop = attempts
            assert retry_loop is not first_loop
            assert retry_loop.is_closed()
        finally:
            client.close()

    if from_async_loop:
        async def caller():
            exercise()

        asyncio.run(caller())
    else:
        exercise()


def test_external_writer_and_live_clients_see_same_identities(tmp_path):
    path = tmp_path / "shared.sqlite"
    with (
        MongoClient(SQLiteEngine(str(path))) as a,
        MongoClient(SQLiteEngine(str(path))) as b,
    ):
        a.db.items.insert_one({"_id": 1})
        query = {"_id": {"$in": [2.0]}}
        assert list(b.db.items.find(query)) == []
        with closing(sqlite3.connect(path)) as old, old:
            old.execute("UPDATE documents SET document=?", ('{"_id":2}',))
        assert list(b.db.items.find(query)) == [{"_id": 2}]
        with pytest.raises(DuplicateKeyError):
            b.db.items.insert_one({"_id": 2.0})
        with closing(sqlite3.connect(path)) as old, old:
            old.execute("DELETE FROM documents")
        b.db.items.insert_one({"_id": 2.0})
        assert list(a.db.items.find(query)) == [{"_id": 2.0}]


def test_raw_delete_reserves_writer_before_selecting_numeric_alias(
    tmp_path, monkeypatch
):
    async def exercise():
        path = tmp_path / "concurrent.sqlite"
        engine = SQLiteEngine(str(path))
        await engine.connect()
        try:
            await engine.insert_document("db", "items", {"_id": 1})
            decode = engine._deserialize_document
            attempts = []

            def competing_writer(payload):
                with closing(sqlite3.connect(path, timeout=0)) as competing:
                    with pytest.raises(sqlite3.OperationalError) as error:
                        competing.execute("BEGIN IMMEDIATE")
                    attempts.append(error.value.sqlite_errorcode)
                return decode(payload)

            with monkeypatch.context() as patch:
                patch.setattr(engine, "_deserialize_document", competing_writer)
                assert await engine.delete_document("db", "items", 1.0)
            assert attempts == [sqlite3.SQLITE_BUSY]
            assert await engine.get_document("db", "items", 1) is None
            assert await engine.insert_document("db", "items", {"_id": 1.0})
        finally:
            await engine.disconnect()

    asyncio.run(exercise())


@pytest.mark.parametrize("component", ["document_identities", "ttl_index_entries"])
def test_future_index_versions_refuse_reopen_without_changing_rows(tmp_path, component):
    path = tmp_path / "future.sqlite"
    with MongoClient(SQLiteEngine(str(path))) as client:
        client.db.tags.insert_one({"_id": 1, "tags": ["historic"]})
    before = _physical_rows(path)
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute(
            "UPDATE mongoeco_schema_migrations SET version=99 WHERE component=?",
            (component,),
        )
    with (
        pytest.raises(OperationFailure, match="schema version 99"),
        MongoClient(SQLiteEngine(str(path))),
    ):
        pass
    assert _physical_rows(path) == before
    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute(
            "SELECT version FROM mongoeco_schema_migrations WHERE component=?",
            (component,),
        ).fetchone() == (99,)


def test_historical_root_son_keeps_field_order_and_identity_on_reopen(tmp_path):
    path = tmp_path / "root-son.db"
    _legacy_file(path)
    raw = json.dumps(
        codec.DocumentCodec._tagged_value("son", [["v", "first"], ["_id", 98]])
    )
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute(
            "INSERT INTO documents VALUES ('db','ordered','old-key',?)", (raw,)
        )
    before = _physical_rows(path)
    with MongoClient(SQLiteEngine(str(path))) as client:
        (found,) = client.db.ordered.find({"_id": {"$in": [98.0]}})
        assert list(found.items()) == [("v", "first"), ("_id", 98)]
    assert _physical_rows(path) == before
    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute(
            "SELECT simple_key IS NOT NULL FROM document_identities "
            "WHERE storage_key='old-key'"
        ).fetchone() == (1,)


def test_first_id_count_after_a_cursor_uses_identity_candidates(tmp_path, monkeypatch):
    path = str(tmp_path / "count.sqlite")
    size = 400
    with MongoClient(SQLiteEngine(path)) as writer:
        writer.db.items.insert_many([{"_id": i} for i in range(size)])

    engine = SQLiteEngine(path)
    with MongoClient(engine) as client:
        coll = client.db.items
        assert list(coll.find({"_id": 7})) == [{"_id": 7}]
        statements = []
        visits = []
        deserialize = engine._deserialize_document

        def counted(raw, **kwargs):
            visits.append(raw)
            return deserialize(raw, **kwargs)

        monkeypatch.setattr(engine, "_deserialize_document", counted)
        engine._connection.set_trace_callback(statements.append)
        try:
            assert coll.count_documents({"_id": 7.0}) == 1
            assert coll.count_documents({"_id": 7}, skip=1, limit=1) == 0
            assert coll.count_documents({"_id": size}) == 0
        finally:
            engine._connection.set_trace_callback(None)
        assert len(visits) == len([7.0, 7])
        assert all("json_tree(" not in sql for sql in statements)
        assert any("FROM document_identities" in sql for sql in statements)


def test_identity_count_rechecks_candidates_in_its_snapshot(tmp_path, monkeypatch):
    path = str(tmp_path / "count-collation.sqlite")
    monkeypatch.setattr(_sqlite_identity, "_digest", lambda *_: b"same")
    with MongoClient(SQLiteEngine(path)) as client:
        coll = client.db.names
        coll.insert_many([{"_id": "Ada"}, {"_id": "other"}])
        assert coll.count_documents({"_id": "ada"}) == 0
        assert coll.count_documents(
            {"_id": "ada"}, collation={"locale": "en", "strength": 2}
        ) == 1
        with client.start_session() as session:
            session.start_transaction()
            assert coll.count_documents({"_id": "Ada"}, session=session) == 1
            coll.delete_one({"_id": "Ada"}, session=session)
            assert coll.count_documents({"_id": "Ada"}, session=session) == 0
            assert coll.count_documents({"_id": "Ada"}) == 1
            session.abort_transaction()
        assert coll.count_documents({"_id": "Ada"}) == 1


def test_standard_codec_counts_unindexed_rows_after_custom_codec_reopen(tmp_path):
    class CompatibleCodec(codec.DocumentCodec):
        """Keep the storage format while disabling the built-in identity index."""

    path = str(tmp_path / "codec.sqlite")
    with MongoClient(SQLiteEngine(path, codec=CompatibleCodec)) as writer:
        writer.db.items.insert_one({"_id": 3})
    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute(
            "SELECT simple_key FROM document_identities"
        ).fetchall() == [(None,)]
    for _ in range(2):
        with MongoClient(SQLiteEngine(path)) as client:
            coll = client.db.items
            assert coll.count_documents({"_id": 3.0}) == 1
            assert list(coll.find({"_id": {"$in": [3.0]}})) == [{"_id": 3}]
            with pytest.raises(DuplicateKeyError):
                coll.insert_one({"_id": 3.0})
