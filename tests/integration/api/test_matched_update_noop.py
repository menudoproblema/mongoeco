"""No-op writes on a matched BSON image keep its indexes and emit no event."""

import pytest

from mongoeco import MongoClient
from mongoeco.engines import MemoryEngine, SQLiteEngine
from mongoeco.errors import OperationFailure


_DOCUMENT_VALIDATION_FAILURE = 121


@pytest.mark.parametrize("engine_cls", [MemoryEngine, SQLiteEngine])
@pytest.mark.parametrize("level", ["strict", "moderate"])
@pytest.mark.parametrize("dialect", ["7.0", "8.0", "9.0"])
def test_noop_preserves_a_bypassed_document(engine_cls, level, dialect):
    with MongoClient(engine_cls(), mongodb_dialect=dialect) as client:
        coll = client.db.create_collection(
            "docs", validator={"v": {"$gt": 0}}, validationLevel=level
        )
        coll.create_index("v", unique=True)
        invalid = {"_id": 0, "v": 0}
        coll.insert_one(invalid, bypass_document_validation=True)
        with coll.watch(max_await_time_ms=1) as stream:
            for outcome in (
                coll.update_one({"_id": 0}, {"$set": {"v": 0}}),
                coll.update_one({"_id": 0}, [{"$set": {"v": 0}}]),
                coll.replace_one({"_id": 0}, invalid),
            ):
                assert (outcome.matched_count, outcome.modified_count) == (1, 0)
            assert list(coll.find({"v": 0}, hint="v_1")) == [invalid]
            assert stream.try_next() is None
            if level == "strict":
                with pytest.raises(OperationFailure) as rejected:
                    coll.update_one({"_id": 0}, {"$set": {"v": -1}})
                assert rejected.value.code == _DOCUMENT_VALIDATION_FAILURE
                assert stream.try_next() is None
            else:
                assert coll.update_one({"_id": 0}, {"$set": {"v": -1}}).modified_count
                assert stream.try_next()["documentKey"] == {"_id": 0}
            assert coll.update_one({"_id": 0}, {"$set": {"v": 1}}).modified_count
            assert stream.try_next()["documentKey"] == {"_id": 0}
            assert stream.try_next() is None


@pytest.mark.parametrize("engine_cls", [MemoryEngine, SQLiteEngine])
def test_noop_on_old_snapshot_can_commit_after_an_external_update(engine_cls, tmp_path):
    engine = (
        SQLiteEngine(str(tmp_path / "snapshot.db"))
        if engine_cls is SQLiteEngine else engine_cls()
    )
    with MongoClient(engine) as client, client.start_session() as session:
        coll = client.txn.docs
        coll.insert_one({"_id": 0, "v": 0})
        session.start_transaction()
        assert coll.find_one(0, session=session)["v"] == 0
        coll.update_one({"_id": 0}, {"$set": {"v": 1}})
        result = coll.update_one({"_id": 0}, {"$set": {"v": 0}}, session=session)
        assert (result.matched_count, result.modified_count) == (1, 0)
        session.commit_transaction()
        assert coll.find_one(0)["v"] == 1


def test_noop_on_current_file_snapshot_leaves_writer_available(tmp_path):
    engine = SQLiteEngine(str(tmp_path / "noop.db"))
    with MongoClient(engine) as client, client.start_session() as session:
        coll = client.txn.docs
        coll.insert_one({"_id": 0, "v": 0})
        engine._connection.execute("PRAGMA busy_timeout = 150")
        session.start_transaction()
        result = coll.update_one({"_id": 0}, {"$set": {"v": 0}}, session=session)
        assert (result.matched_count, result.modified_count) == (1, 0)
        coll.insert_one({"_id": 1})
        assert coll.find_one(1, session=session) is None
        session.commit_transaction()
        assert list(coll.find().sort("_id", 1)) == [{"_id": 0, "v": 0}, {"_id": 1}]


def test_matched_noop_leaves_the_memory_record_and_indexes_untouched(monkeypatch):
    engine = MemoryEngine()
    with MongoClient(engine) as client:
        coll = client.db.docs
        coll.insert_one({"_id": 0, "nested": {"v": [0]}})
        coll.create_index("nested.v")

        def unexpected(*args, **kwargs):
            pytest.fail("A no-op reached physical record or index maintenance")

        with monkeypatch.context() as patch:
            patch.setattr(engine, "_set_storage_document_locked", unexpected)
            patch.setattr(engine, "_update_indexes_locked", unexpected)
            before = coll.find_one_and_update({"_id": 0}, {"$set": {"nested.v": [0]}})
            before["nested"]["v"].append(1)
        assert list(coll.find({"nested.v": 0}, hint="nested.v_1")) == [
            {"_id": 0, "nested": {"v": [0]}}
        ]
