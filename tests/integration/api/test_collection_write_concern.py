"""Public session and local admission rules for unacknowledged writes."""

import copy

import pytest

from mongoeco import MongoClient
from mongoeco.engines import MemoryEngine, SQLiteEngine
from mongoeco.errors import ConfigurationError, InvalidOperation
from mongoeco.types import InsertOne, UpdateOne, WriteConcern


@pytest.mark.parametrize("engine", [MemoryEngine, SQLiteEngine])
def test_unacknowledged_session_admission_and_transaction_override(engine):
    with MongoClient(engine()) as client, client.start_session() as session:
        coll = client.get_database("wc", write_concern=WriteConcern(w=0)).rows
        coll.insert_one({"_id": 0, "v": 0})
        change = {"$inc": {"v": 1}}
        with pytest.raises(ConfigurationError):
            coll.update_many({}, change, session=session)
        with pytest.raises(ConfigurationError):
            coll.delete_one({}, session=session)
        with pytest.raises(ConfigurationError):
            coll.find_one_and_update({}, change, session=session)
        with pytest.raises(ConfigurationError):
            coll.bulk_write([InsertOne({"_id": 1})], session=session)
        assert list(coll.find()) == [{"_id": 0, "v": 0}]
        session.start_transaction()
        result = coll.update_one({}, change, session=session)
        assert result.acknowledged
        assert result.modified_count == 1
        session.commit_transaction()
        assert coll.find_one(0)["v"] == 1


@pytest.mark.parametrize("dialect", ["7.0", "8.0", "9.0"])
def test_unacknowledged_options_are_checked_before_writes(dialect):
    with MongoClient(
        MemoryEngine(), mongodb_dialect=dialect, pymongo_profile="4.20"
    ) as client:
        coll = client.db.rows.with_options(write_concern=WriteConcern(w=0))
        change = {"$set": {"v": 1}}
        for request in (
            UpdateOne({}, change, collation={"locale": "simple"}),
            UpdateOne({}, change, array_filters=[]),
        ):
            with pytest.raises(ConfigurationError):
                coll.bulk_write([InsertOne({"_id": 1}), request])
        assert coll.count_documents({}) == 0
        coll.insert_one({"_id": 0})
        if dialect == "7.0":
            with pytest.raises(ConfigurationError):
                coll.update_one({}, change, sort={"_id": 1})
            assert "v" not in coll.find_one(0)
        else:
            result = coll.update_one({}, change, sort={"_id": 1})
            with pytest.raises(InvalidOperation):
                _ = result.did_upsert
            assert repr(result) == "UpdateResult(acknowledged=False)"
            assert coll.find_one(0)["v"] == 1


@pytest.mark.parametrize("engine", [MemoryEngine, SQLiteEngine])
def test_acknowledged_results_preserve_value_comparison_and_dict_lookup(engine):
    with MongoClient(engine()) as client:
        coll = client.db.rows
        coll.insert_many([{"_id": 1}, {"_id": 2}])
        first = coll.update_one({"_id": 1}, {"$set": {"seen": True}})
        equal = coll.update_one({"_id": 2}, {"$set": {"seen": True}})
        unchanged = coll.update_one({"_id": 1}, {"$set": {"seen": True}})
        deletion = coll.delete_one({"_id": 1})

        assert first.acknowledged
        assert equal.acknowledged
        assert first is not equal
        assert first == equal
        assert {first: "updated"}[equal] == "updated"
        assert unchanged != first
        assert deletion != first
        assert {deletion: "deleted"}[copy.copy(deletion)] == "deleted"
        bulk = coll.bulk_write([InsertOne({"_id": 3})])
        assert bulk == copy.copy(bulk)
        with pytest.raises(TypeError, match="unhashable"):
            hash(bulk)
