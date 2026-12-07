"""Private batch chunk boundaries must be invisible to public insert operations."""

import sqlite3

import pytest

from mongoeco import MongoClient
from mongoeco.engines import SQLiteEngine
from mongoeco.errors import BulkWriteError


@pytest.mark.parametrize("ordered", [True, False])
def test_duplicate_at_parameter_boundary_preserves_batch_order_and_events(ordered):
    engine = SQLiteEngine()
    with MongoClient(engine) as client:
        coll = client.db.items
        coll.insert_one({"_id": 62})
        engine._require_connection().setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 64)
        with coll.watch(max_await_time_ms=1) as stream:
            with pytest.raises(BulkWriteError) as error:
                coll.insert_many([{"_id": i} for i in range(90)], ordered=ordered)
            assert [
                (e["index"], e["code"]) for e in error.value.details["writeErrors"]
            ] == [(62, 11000)]
            expected = list(range(62)) if ordered else [i for i in range(90) if i != 62]
            assert sorted(doc["_id"] for doc in coll.find()) == sorted([*expected, 62])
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
        conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 64)
        session.start_transaction()
        result = coll.insert_many([{"_id": i} for i in range(90)], session=session)
        assert result.inserted_ids == list(range(90))
        assert coll.count_documents({}, session=session) == 91
        session.abort_transaction()
        assert list(coll.find()) == [{"_id": -1}]
        assert coll.insert_many([{"_id": i} for i in range(90)]).inserted_ids == list(
            range(90)
        )
