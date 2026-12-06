"""Observed on MongoDB 7.0.26, 8.0.16 and 9.0.2 with PyMongo 4.20.2."""

from itertools import count

import pytest

from mongoeco import MongoClient
from mongoeco.core.aggregation.runtime_state import apply_pipeline_states
from mongoeco.core.runtime_metadata import RuntimeDocumentState
from mongoeco.engines import MemoryEngine, SQLiteEngine
from mongoeco.errors import OperationFailure


@pytest.mark.parametrize("engine_cls", [MemoryEngine, SQLiteEngine])
@pytest.mark.parametrize("dialect", ["7.0", "8.0", "9.0"])
def test_nested_set_and_literal_replacement(engine_cls, dialect):
    with MongoClient(engine_cls(), mongodb_dialect=dialect) as client:
        coll = client.db.docs
        coll.insert_many(
            [
                {"_id": 0},
                {"_id": 1, "v": None},
                {"_id": 2, "v": 0},
                {"_id": 3, "v": {"a": 0}},
                {"_id": 4, "v": [1, {"a": 2}, [3]]},
            ]
        )

        def values(stage):
            return [d["v"] for d in coll.aggregate([stage, {"$sort": {"_id": 1}}])]

        expected = [{"z": 1}] * 3 + [
            {"a": 0, "z": 1},
            [{"z": 1}, {"a": 2, "z": 1}, [{"z": 1}]],
        ]
        assert values({"$set": {"v": {"z": 1}}}) == expected
        assert values({"$addFields": {"v.z": 1}}) == expected
        assert values({"$set": {"v": {}}}) == [{}] * 5
        assert values({"$set": {"v": {"$literal": {"z": 1}}}}) == [{"z": 1}] * 5
        assert values({"$set": {"v": {"z": "$absent"}}}) == [
            {},
            {},
            {},
            {"a": 0},
            [{}, {"a": 2}, [{}]],
        ]
        assert values({"$set": {"v.a": "$$REMOVE"}}) == [{}, {}, {}, {}, [{}, {}, [{}]]]
        coll.update_one({"_id": 3}, [{"$set": {"v": {"z": 1}}}])
        assert coll.find_one(3)["v"] == {"a": 0, "z": 1}
        coll.update_one({"_id": 3}, {"$set": {"v": {"z": 1}}})
        assert coll.find_one(3)["v"] == {"z": 1}


def test_add_fields_path_collisions_and_invalid_nested_path():
    with MongoClient(MemoryEngine()) as client:
        coll = client.db.docs
        coll.insert_one({"_id": 0})
        for spec, code in [
            ({"a.b": 1, "a": {"b": 2}}, 40176),
            ({"a.b": 1, "a": 2}, 40176),
            ({"a": 2, "a.b": 1}, 40176),
            ({"a": {"b.c": 1}}, 40183),
        ]:
            with pytest.raises(OperationFailure) as error:
                list(coll.aggregate([{"$set": spec}]))
            assert error.value.code == code


def test_add_fields_evaluates_each_array_destination_once(monkeypatch):
    sequence = count(1)
    monkeypatch.setattr(
        "mongoeco.core.aggregation.scalar_expressions.random.random", sequence.__next__
    )
    state = RuntimeDocumentState({"v": [0, {"x": 1}, [2]]})
    result = apply_pipeline_states([state], [{"$set": {"v.z": {"$rand": {}}}}])
    assert result[0].public_document() == {
        "v": [{"z": 1}, {"x": 1, "z": 2}, [{"z": 3}]]
    }
    assert next(sequence) == len(state.document["v"]) + 1
