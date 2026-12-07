"""Escapes in array regex selectors must select the same rows for all CRUD paths."""

import pytest

from mongoeco import MongoClient
from mongoeco.engines import SQLiteEngine


@pytest.mark.parametrize("indexed", [False, True])
@pytest.mark.parametrize(
    ["pattern", "options", "expected"],
    [
        (r"^a\db", "", [1]),
        (r"^a\.b", "", [3]),
        (r"^A\dB", "i", [1]),
        (r"^z\db", "", []),
    ],
)
def test_elem_match_regex_selects_read_updated_and_deleted_ids(
    indexed, pattern, options, expected
):
    with MongoClient(SQLiteEngine(":memory:")) as client:
        coll = client.test.docs
        coll.insert_many(
            [
                {"_id": 1, "tags": ["a1b"]},
                {"_id": 2, "tags": ["adb"]},
                {"_id": 3, "tags": ["a.b"]},
            ]
        )
        if indexed:
            coll.create_index("tags")
        selector = {"tags": {"$elemMatch": {"$regex": pattern, "$options": options}}}

        def ids(query):
            return sorted(doc["_id"] for doc in coll.find(query))

        assert ids(selector) == expected
        assert coll.update_many(
            selector, {"$set": {"seen": True}}
        ).modified_count == len(expected)
        assert ids({"seen": True}) == expected
        assert coll.delete_many(selector).deleted_count == len(expected)
        assert ids({}) == sorted({1, 2, 3} - set(expected))
