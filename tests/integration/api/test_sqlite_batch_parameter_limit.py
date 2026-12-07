"""Private batch chunk boundaries must be invisible to public insert operations."""

import sqlite3

import pytest

from mongoeco import MongoClient
from mongoeco.engines import SQLiteEngine
from mongoeco.errors import BulkWriteError


_BATCH_SIZE = 90
_BIND_LIMIT = 64
_LAST_CHUNK_START = _BIND_LIMIT - 2
_MAX_CATALOG_LOOKUPS = 20


@pytest.mark.parametrize("ordered", [True, False])
def test_duplicate_at_parameter_boundary_preserves_batch_order_and_events(ordered):
    engine = SQLiteEngine()
    with MongoClient(engine) as client:
        coll = client.db.items
        coll.insert_one({"_id": _LAST_CHUNK_START})
        engine._require_connection().setlimit(
            sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, _BIND_LIMIT
        )
        with coll.watch(max_await_time_ms=1) as stream:
            with pytest.raises(BulkWriteError) as error:
                coll.insert_many(
                    [{"_id": i} for i in range(_BATCH_SIZE)], ordered=ordered
                )
            assert [
                (e["index"], e["code"]) for e in error.value.details["writeErrors"]
            ] == [(_LAST_CHUNK_START, 11000)]
            expected = (
                list(range(_LAST_CHUNK_START))
                if ordered
                else [i for i in range(_BATCH_SIZE) if i != _LAST_CHUNK_START]
            )
            assert sorted(doc["_id"] for doc in coll.find()) == sorted(
                [*expected, _LAST_CHUNK_START]
            )
            events = []
            while (change := stream.try_next()) is not None:
                events.append(change["documentKey"]["_id"])
            assert events == expected


def test_limited_batch_rolls_back_whole_transaction():
    engine = SQLiteEngine()
    with MongoClient(engine) as client, client.start_session() as session:
        coll = client.db.items
        coll.insert_one({"_id": -1})
        conn = engine._require_connection()
        conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, _BIND_LIMIT)
        session.start_transaction()
        result = coll.insert_many(
            [{"_id": i} for i in range(_BATCH_SIZE)], session=session
        )
        assert result.inserted_ids == list(range(_BATCH_SIZE))
        assert coll.count_documents({}, session=session) == _BATCH_SIZE + 1
        session.abort_transaction()
        assert list(coll.find()) == [{"_id": -1}]
        assert coll.insert_many(
            [{"_id": i} for i in range(_BATCH_SIZE)]
        ).inserted_ids == list(range(_BATCH_SIZE))


def test_unindexed_file_batch_skips_per_row_secondary_index_maintenance(tmp_path):
    engine = SQLiteEngine(str(tmp_path / "batch.db"))
    with MongoClient(engine) as client:
        coll = client.test.docs
        statements = []
        engine._connection.set_trace_callback(
            lambda sql: statements.append(" ".join(sql.split()))
        )
        coll.insert_many([{"_id": i} for i in range(_BATCH_SIZE)])
        engine._connection.set_trace_callback(None)
        assert not any(
            sql.startswith(
                (
                    "DELETE FROM ttl_index_entries",
                    "DELETE FROM scalar_index_entries",
                    "DELETE FROM multikey_entries",
                )
            )
            for sql in statements
        )
        assert (
            sum("FROM collections WHERE db_name" in sql for sql in statements)
            < _MAX_CATALOG_LOOKUPS
        )
        assert coll.count_documents({}) == _BATCH_SIZE
