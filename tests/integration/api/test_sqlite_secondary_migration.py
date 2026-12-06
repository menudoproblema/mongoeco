"""One-time rebuild of scalar keys and historical partial multikey rows."""

import sqlite3

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from threading import Barrier

import pytest

from mongoeco import MongoClient
from mongoeco.engines import SQLiteEngine, sqlite
from mongoeco.errors import OperationFailure


def legacy_entries(path):
    with MongoClient(SQLiteEngine(str(path))) as client:
        coll = client.db.items
        coll.insert_many(
            [
                {"_id": 1, "active": True, "tags": ["x", "y"], "n": 10},
                {"_id": 2, "active": False, "tags": ["y"], "n": 20},
            ]
        )
        coll.create_index(
            "tags", name="eligible", partialFilterExpression={"active": True}
        )
        coll.create_index("tags", name="all_tags")
        coll.create_index("n")
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute(
            "DELETE FROM mongoeco_schema_migrations "
            "WHERE component='secondary_index_entries'"
        )
        conn.execute(
            "UPDATE multikey_entries SET type_score=100 WHERE index_name='all_tags'"
        )
        conn.execute("DELETE FROM scalar_index_entries WHERE index_name='n_1'")
        conn.execute(
            "INSERT INTO multikey_entries SELECT * FROM multikey_entries "
            "WHERE element_key='y'"
        )


def state(path):
    with closing(sqlite3.connect(path)) as conn:
        return tuple(
            conn.execute(statement).fetchall()
            for statement in (
                "SELECT storage_key,document FROM documents ORDER BY storage_key",
                "SELECT * FROM scalar_index_entries ORDER BY rowid",
                "SELECT * FROM multikey_entries ORDER BY rowid",
                "SELECT * FROM mongoeco_schema_migrations ORDER BY component",
            )
        )


def test_rebuild_is_atomic_and_retryable_then_opening_is_read_only_for_entries(
    tmp_path, monkeypatch
):
    path = tmp_path / "legacy.sqlite"
    legacy_entries(path)
    original = state(path)
    broken = SQLiteEngine(str(path))
    build = broken._build_scalar_rows_for_document
    calls = []

    def interrupted(*args):
        if calls:
            message = "injected backfill interruption"
            raise OSError(message)
        calls.append(True)
        return build(*args)

    with monkeypatch.context() as patch:
        patch.setattr(broken, "_build_scalar_rows_for_document", interrupted)
        with (
            pytest.raises(OSError, match="backfill interruption"),
            MongoClient(broken) as client,
        ):
            client.db.list_collection_names()
    assert state(path) == original

    with MongoClient(SQLiteEngine(str(path))) as client:
        assert client.db.validate_collection("items")["keysPerIndex"] == {
            "_id_": 2,
            "eligible": 2,
            "all_tags": 3,
            "n_1": 2,
        }
    migrated = state(path)
    assert migrated[0] == original[0]
    statements = []

    class Traced(SQLiteEngine):
        def _create_sqlite_connection(self):
            conn = super()._create_sqlite_connection()
            conn.set_trace_callback(statements.append)
            return conn

    with MongoClient(Traced(str(path))) as client:
        assert client.db.validate_collection("items")["valid"]
    assert state(path) == migrated
    assert not [
        sql
        for sql in statements
        if sql.lstrip().upper().startswith(("INSERT", "DELETE", "UPDATE", "REPLACE"))
        and any(table in sql for table in ("scalar_index_entries", "multikey_entries"))
    ]


def test_two_simultaneous_openers_rebuild_once(tmp_path, monkeypatch):
    path = tmp_path / "shared.sqlite"
    legacy_entries(path)
    barrier = Barrier(2)
    owners = []

    build = sqlite.backfill_secondary_indexes

    def counted(engine, conn):
        owners.append(engine)
        return build(engine, conn)

    monkeypatch.setattr(sqlite, "backfill_secondary_indexes", counted)

    def verify():
        barrier.wait(timeout=10)
        with MongoClient(SQLiteEngine(str(path))) as client:
            return client.db.validate_collection("items")["valid"]

    with ThreadPoolExecutor(2) as pool:
        futures = [pool.submit(verify) for _ in range(2)]
        assert all(future.result(timeout=15) for future in futures)
    assert len(owners) == 1


def test_newer_index_format_fails_without_writing_entries(tmp_path):
    path = tmp_path / "newer.sqlite"
    legacy_entries(path)
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute(
            "INSERT INTO mongoeco_schema_migrations "
            "VALUES('secondary_index_entries', 99)"
        )
    original = state(path)
    with (
        pytest.raises(OperationFailure, match="version 99"),
        MongoClient(SQLiteEngine(str(path))) as client,
    ):
        client.db.list_collection_names()
    assert state(path) == original
