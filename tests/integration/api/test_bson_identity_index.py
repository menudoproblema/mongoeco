"""Public identity lookups and physical work across BSON representations."""

import pytest

from bson import BSON, Binary, Decimal128, Int64

from mongoeco import MongoClient
from mongoeco.engines import MemoryEngine, SQLiteEngine
from mongoeco.engines._memory_collection import MemoryCollection
from mongoeco.errors import DuplicateKeyError


@pytest.mark.parametrize("size", [200, 400, 800])
def test_memory_id_writes_and_membership_avoid_collection_iteration(size, monkeypatch):
    visits = []
    original = MemoryCollection._iter_items

    def counted(collection):
        for item in original(collection):
            visits.append(item[0])
            yield item

    with MongoClient(MemoryEngine()) as client:
        coll = client.identity.cost
        coll.insert_many([{"_id": i} for i in range(size)])
        monkeypatch.setattr(MemoryCollection, "_iter_items", counted)
        coll.insert_one({"_id": size})
        ids = [Int64(size), Decimal128("3"), 5.0, False, size + 1]
        assert [row["_id"] for row in coll.find({"_id": {"$in": ids}})] == [3, 5, size]
        assert visits == []


@pytest.mark.parametrize("backend", [MemoryEngine, SQLiteEngine])
def test_identity_membership_preserves_bson_and_numeric_aliases(backend):
    ids = [
        Int64(1),
        True,
        Decimal128("NaN"),
        Binary(b"x" * 16, 3),
        Binary(b"x" * 16, 4),
        {"a": 2, "b": "z"},
        {"b": "z", "a": 2},
    ]
    with MongoClient(backend()) as client:
        coll = client.identity.types
        coll.insert_many([{"_id": value, "n": i} for i, value in enumerate(ids)])
        for query, positions in [
            ([1.0, Decimal128("1"), float("nan")], [0, 2]),
            ([True], [1]),
            ([ids[3]], [3]),
            ([ids[4]], [4]),
            ([{"a": 2.0, "b": "z"}], [5]),
            ([{"b": "z", "a": 2.0}], [6]),
        ]:
            rows = list(coll.find({"_id": {"$in": query}}).sort("n"))
            assert [row["n"] for row in rows] == positions
            assert [BSON.encode({"x": row["_id"]}) for row in rows] == [
                BSON.encode({"x": ids[index]}) for index in positions
            ]
        with pytest.raises(DuplicateKeyError):
            coll.insert_one({"_id": 1.0})


@pytest.mark.parametrize("backend", [MemoryEngine, SQLiteEngine])
def test_identity_index_follows_rekey_and_transaction_rollback(backend):
    with MongoClient(backend()) as client, client.start_session() as session:
        coll = client.identity.transactions
        coll.insert_one({"_id": Int64(1)})
        query = {"_id": {"$in": [Decimal128("1"), 2, 3]}}
        session.start_transaction()
        coll.replace_one({"_id": 1}, {"_id": 1.0}, session=session)
        coll.insert_one({"_id": 2}, session=session)
        assert [
            BSON.encode(row) for row in coll.find(query, session=session).sort("_id")
        ] == [BSON.encode({"_id": 1.0}), BSON.encode({"_id": 2})]
        session.abort_transaction()
        assert [BSON.encode(row) for row in coll.find(query)] == [
            BSON.encode({"_id": Int64(1)})
        ]
        session.start_transaction()
        coll.delete_one({"_id": 1.0}, session=session)
        coll.insert_one({"_id": 3}, session=session)
        session.commit_transaction()
        coll.insert_one({"_id": 1.0})
        assert [row["_id"] for row in coll.find(query).sort("_id")] == [1, 3]


@pytest.mark.parametrize("backend", [MemoryEngine, SQLiteEngine])
def test_identity_uses_effective_collation_and_preserves_binary_field_names(backend):
    folded = {"locale": "en", "strength": 1}
    with MongoClient(backend()) as client:
        coll = client.identity.create_collection("collated", collation=folded)
        ids = [{"k": "É"}, {"K": "e"}]
        coll.insert_many([{"_id": value} for value in ids])
        with pytest.raises(DuplicateKeyError):
            coll.insert_one({"_id": {"k": "e"}})
        query = {"_id": {"$in": [{"k": "e"}]}}
        assert list(coll.find(query)) == [{"_id": ids[0]}]
        assert list(coll.find(query, collation={"locale": "simple"})) == []
        simple = client.identity.simple
        simple.insert_many([{"_id": "a"}, {"_id": "A"}])
        rows = simple.find({"_id": {"$in": ["a"]}}, collation=folded)
        assert {row["_id"] for row in rows} == {"A", "a"}
