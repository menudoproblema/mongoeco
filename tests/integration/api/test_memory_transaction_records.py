"""Concurrent document changes retain indexes, event order and conflict labels."""

import pytest

from mongoeco import MongoClient
from mongoeco.engines import MemoryEngine
from mongoeco.errors import OperationFailure


_CONFLICT = 112
_ABORTED = 251


def test_stale_write_aborts_the_snapshot_before_commit():
    with MongoClient(MemoryEngine()) as client, client.start_session() as session:
        coll = client.txn.records
        coll.insert_one({"_id": 0, "v": 0})
        with coll.watch(max_await_time_ms=1) as stream:
            session.start_transaction()
            assert coll.find_one(0, session=session)["v"] == 0
            coll.insert_one({"_id": 1}, session=session)
            coll.update_one({"_id": 0}, {"$inc": {"v": 1}})
            with pytest.raises(OperationFailure) as conflict:
                coll.update_one({"_id": 0}, {"$inc": {"v": 1}}, session=session)
            assert conflict.value.code == _CONFLICT
            assert conflict.value.error_labels == ("TransientTransactionError",)
            with pytest.raises(OperationFailure) as aborted:
                session.commit_transaction()
            assert aborted.value.code == _ABORTED
            assert list(coll.find()) == [{"_id": 0, "v": 1}]
            assert stream.try_next()["documentKey"] == {"_id": 0}
            assert stream.try_next() is None


@pytest.mark.parametrize("shared_unique_key", [False, True])
def test_concurrent_commits_preserve_unique_multikey_indexes_and_events(
    shared_unique_key,
):
    with (
        MongoClient(MemoryEngine()) as client,
        client.start_session() as first,
        client.start_session() as second,
    ):
        coll = client.txn.records
        coll.create_index("tags", unique=True)
        coll.insert_many([{"_id": 1, "tags": ["a"]}, {"_id": 2, "tags": ["b"]}])
        with coll.watch(max_await_time_ms=1) as stream:
            first.start_transaction()
            second.start_transaction()
            coll.update_one({"_id": 1}, {"$set": {"tags": ["x"]}}, session=first)
            tag = "x" if shared_unique_key else "y"
            coll.insert_one({"_id": 3, "tags": ["c"]}, session=second)
            coll.update_one({"_id": 2}, {"$set": {"tags": [tag]}}, session=second)
            first.commit_transaction()
            if shared_unique_key:
                with pytest.raises(OperationFailure) as conflict:
                    second.commit_transaction()
                assert conflict.value.code == _CONFLICT
                expected = [(1, "x"), (2, "b")]
                events = [1]
            else:
                second.commit_transaction()
                expected = [(1, "x"), (2, "y"), (3, "c")]
                events = [1, 3, 2]
            assert [
                (r["_id"], r["tags"][0]) for r in coll.find().sort("_id")
            ] == expected
            for key, value in expected:
                assert coll.find_one({"tags": value}, hint="tags_1")["_id"] == key
            assert [stream.try_next()["documentKey"]["_id"] for _ in events] == events
            assert stream.try_next() is None


@pytest.mark.parametrize("size", [200, 800])
def test_merge_borrows_only_the_changed_record_images(size, monkeypatch):
    engine = MemoryEngine()
    with MongoClient(engine) as client, client.start_session() as session:
        coll = client.txn.records
        coll.insert_many([{"_id": i, "v": i} for i in range(size)])
        coll.create_index("v", unique=True)
        session.start_transaction()
        coll.replace_one({"_id": 0}, {"_id": 0.0, "v": size}, session=session)
        coll.update_one({"_id": 1}, {"$set": {"v": size + 1}})
        images = []
        borrow = engine._borrow_storage_document

        def observe(record, **kwargs):
            document = borrow(record, **kwargs)
            images.append(document["_id"])
            return document

        with monkeypatch.context() as context:
            context.setattr(engine, "_borrow_storage_document", observe)
            session.commit_transaction()
        assert images == [0, 0.0]
        changed = coll.find_one({"v": size}, hint="v_1")
        assert type(changed["_id"]) is float
        assert coll.find_one({"v": size + 1}, hint="v_1")["_id"] == 1
        assert [doc["_id"] for doc in coll.find().limit(2)] == [0.0, 1]


@pytest.mark.parametrize("overlap", [True, False])
def test_delete_commit_rechecks_concurrent_record_and_merges_other_namespace(overlap):
    with MongoClient(MemoryEngine()) as client, client.start_session() as session:
        coll, other = client.txn.records, client.txn.other
        coll.create_index("tags", unique=True)
        coll.insert_many([{"_id": 1, "tags": ["a"]}, {"_id": 2, "tags": ["b"]}])
        other.insert_one({"_id": 0})
        session.start_transaction()
        coll.delete_one({"_id": 1}, session=session)
        other.insert_one({"_id": 1}, session=session)
        changed = 1 if overlap else 2
        coll.update_one({"_id": changed}, {"$set": {"tags": ["new"]}})
        if overlap:
            with pytest.raises(OperationFailure) as conflict:
                session.commit_transaction()
            assert conflict.value.code == _CONFLICT
            assert conflict.value.has_error_label("TransientTransactionError")
            assert other.find_one(1) is None
        else:
            session.commit_transaction()
            assert coll.find_one(1) is None
            coll.insert_one({"_id": 1, "tags": ["a"]})
            assert other.find_one(1) == {"_id": 1}
        assert coll.find_one({"tags": "new"}, hint="tags_1")["_id"] == changed
