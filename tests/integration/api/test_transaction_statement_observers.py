"""An external reader observes only committed documents, indexes and events."""

import pytest

from mongoeco import MongoClient
from mongoeco.engines import MemoryEngine, SQLiteEngine
from mongoeco.errors import BulkWriteError, OperationFailure
from mongoeco.types import InsertOne


_NO_SUCH_TRANSACTION = 251
_TYPE_MISMATCH = 14


@pytest.mark.parametrize("backend", ["memory", "sqlite"])
@pytest.mark.parametrize("transactional", [True, False])
@pytest.mark.parametrize("ordered", [True, False])
@pytest.mark.parametrize("method", ["insert_many", "bulk_write"])
def test_failed_batch_reports_the_error_and_the_observable_prefix(
    tmp_path, backend, transactional, ordered, method
):
    path = str(tmp_path / "observer.db")
    engine = MemoryEngine() if backend == "memory" else SQLiteEngine(path)
    peer = engine if backend == "memory" else SQLiteEngine(path)
    with MongoClient(engine) as client, MongoClient(peer) as reader:
        coll = client.db.create_collection("items", validator={"valid": True})
        coll.create_index("key", unique=True)
        other = reader.db.items
        with (
            client.start_session() as session,
            coll.watch(max_await_time_ms=1) as stream,
        ):
            if transactional:
                session.start_transaction()
            coll.insert_one({"_id": 0, "valid": True, "key": 0}, session=session)
            rows = [
                {"_id": 1, "key": 1, "valid": True},
                {"_id": 2, "key": 2},
                {"_id": 3, "key": 3, "valid": True},
            ]
            batch = [InsertOne(row) for row in rows] if method == "bulk_write" else rows
            with pytest.raises(BulkWriteError) as caught:
                getattr(coll, method)(batch, ordered=ordered, session=session)
            errors = caught.value.details["writeErrors"]
            assert [(e["index"], e["code"]) for e in errors] == [(1, 121)]
            assert caught.value.details["nInserted"] == (
                1 if transactional or ordered else 2
            )
            if transactional:
                for action in (
                    lambda: coll.find_one(0, session=session),
                    session.commit_transaction,
                ):
                    with pytest.raises(OperationFailure) as aborted:
                        action()
                    assert aborted.value.code == _NO_SUCH_TRANSACTION
                    assert aborted.value.has_error_label("TransientTransactionError")
            expected = [] if transactional else [0, 1] + ([] if ordered else [3])
            assert [r["_id"] for r in other.find().sort("_id", 1)] == expected
            assert [
                r["_id"]
                for r in other.find({"key": {"$gte": 0}}).hint("key_1").sort("_id", 1)
            ] == expected
            assert [
                stream.try_next()["documentKey"]["_id"] for _ in expected
            ] == expected
            assert stream.try_next() is None


@pytest.mark.parametrize("backend", ["memory", "sqlite"])
@pytest.mark.parametrize("raw_command", [False, True])
def test_non_document_pipeline_stage_keeps_the_transaction_usable(
    tmp_path, backend, raw_command
):
    path = str(tmp_path / "observer.db")
    engine = MemoryEngine() if backend == "memory" else SQLiteEngine(path)
    peer = engine if backend == "memory" else SQLiteEngine(path)
    with (
        MongoClient(engine) as client,
        MongoClient(peer) as reader,
        client.start_session() as session,
    ):
        coll = client.db.items
        coll.insert_one({"_id": 0})
        session.start_transaction()
        coll.insert_one({"_id": 1}, session=session)

        def aggregate():
            pipeline = ["bad stage"]
            if raw_command:
                return client.db.command(
                    {"aggregate": coll.name, "pipeline": pipeline, "cursor": {}},
                    session=session,
                )
            return list(coll.aggregate(pipeline, session=session))

        with pytest.raises(OperationFailure) as invalid:
            aggregate()
        assert invalid.value.code == _TYPE_MISMATCH
        assert reader.db.items.find_one(1) is None
        coll.insert_one({"_id": 2}, session=session)
        session.commit_transaction()
        assert [row["_id"] for row in reader.db.items.find().sort("_id")] == [0, 1, 2]
