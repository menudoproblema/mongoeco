"""BSON non-finite numerics participate in range, count, sort and limit."""

import pytest

from mongoeco import MongoClient
from mongoeco.engines import SQLiteEngine


@pytest.mark.parametrize("dialect", ["7.0", "8.0", "9.0"])
@pytest.mark.parametrize("indexed", [False, True])
def test_sqlite_refreshes_nonfinite_filter_and_sort_guards(tmp_path, dialect, indexed):
    path = str(tmp_path / "numbers.db")
    with (
        MongoClient(SQLiteEngine(path), mongodb_dialect=dialect) as client,
        MongoClient(SQLiteEngine(path), mongodb_dialect=dialect) as writer,
    ):
        coll = client.db.numbers
        coll.insert_one({"_id": 2, "v": 1})
        if indexed:
            coll.create_index("v")
        selector = {"v": {"$gt": 0}}
        assert coll.count_documents(selector) == 1
        assert coll.find_one(selector)["v"] == 1
        writer.db.numbers.insert_many(
            [
                {"_id": 0, "v": float("nan")},
                {"_id": 1, "v": float("inf")},
                {"_id": 3, "v": float("-inf")},
            ]
        )
        matching_ids = [1, 2]
        assert coll.count_documents(selector) == len(matching_ids)
        assert sorted(row["_id"] for row in coll.find(selector)) == matching_ids
        assert [row["_id"] for row in coll.find().sort("v", 1)] == [0, 3, 2, 1]
        assert [row["_id"] for row in coll.find().sort("v", -1).limit(2)] == [1, 2]
        result = coll.update_many(selector, {"$set": {"selected": True}})
        assert result.modified_count == len(matching_ids)

    with MongoClient(SQLiteEngine(path), mongodb_dialect=dialect) as reopened:
        coll = reopened.db.numbers
        assert sorted(row["_id"] for row in coll.find({"selected": True})) == [1, 2]
        assert coll.find_one(sort=[("v", 1)])["_id"] == 0
