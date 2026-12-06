"""Public identity lookups and physical work across BSON representations."""

import asyncio

import pytest

from bson import BSON, Binary, Decimal128, Int64

from mongoeco import MongoClient
from mongoeco.compat import MongoDialect70
from mongoeco.engines import MemoryEngine, SQLiteEngine
from mongoeco.engines._memory_collection import MemoryCollection
from mongoeco.errors import DuplicateKeyError, WriteError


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


@pytest.mark.parametrize("backend", [MemoryEngine, SQLiteEngine])
def test_raw_identity_delete_preserves_neighbouring_legacy_rows(backend):
    async def exercise():
        engine = backend()
        await engine.connect()
        try:
            for identifier in [None, 42, 3]:
                await engine.insert_document("db", "coll", {"_id": identifier})
            for identifier, document in [(42, {"v": "missing"}), (3, {"_id": 9})]:
                locator = engine._storage_key(identifier)
                if isinstance(engine, MemoryEngine):
                    engine._storage["db"]["coll"][locator] = (
                        engine._encode_storage_document(document)
                    )
                else:
                    with engine._connection as conn:
                        conn.execute(
                            "UPDATE documents SET document=? WHERE storage_key=?",
                            (engine._serialize_document(document), locator),
                        )
            for absent in [616, 42.0, 42, 3]:
                assert await engine.get_document("db", "coll", absent) is None
                assert not await engine.delete_document("db", "coll", absent)
            assert await engine.get_document("db", "coll", 9.0) == {"_id": 9}
            with pytest.raises(WriteError) as rejected:
                await engine.delete_document("db", "coll", 9.0)
            assert rejected.value.code == 66  # noqa: PLR2004 - immutable field
            assert await engine.get_document("db", "coll", None) == {"_id": None}
            assert await engine.get_document("db", "coll", 9.0) == {"_id": 9}
        finally:
            await engine.disconnect()

    asyncio.run(exercise())


@pytest.mark.parametrize("backend", [MemoryEngine, SQLiteEngine])
@pytest.mark.parametrize("comparison", ["collation", "dialect"])
def test_multi_write_rechecks_each_selected_bson_identity(backend, comparison):
    class FoldedDialect(MongoDialect70):
        def values_equal(self, left, right):
            if type(left) is str and type(right) is str:
                return left.casefold() == right.casefold()
            return super().values_equal(left, right)

    dialect = FoldedDialect() if comparison == "dialect" else "7.0"
    options = (
        {}
        if comparison == "dialect"
        else {"collation": {"locale": "en", "strength": 1}}
    )
    with MongoClient(backend(), mongodb_dialect=dialect) as client:
        coll = client.identity.multi
        coll.insert_many([{"_id": key, "n": 0} for key in ["a", "A", "B"]])
        query = {"_id": {"$in": ["a"]}}
        assert {doc["_id"] for doc in coll.find(query, **options)} == {"a", "A"}
        assert coll.count_documents(query, **options) == len({"a", "A"})
        assert coll.find_one({"_id": "b"}, **options) == {"_id": "B", "n": 0}
        update = coll.update_many(query, {"$inc": {"n": 1}}, **options)
        assert (update.matched_count, update.modified_count) == (2, 2)
        assert {doc["_id"]: doc["n"] for doc in coll.find({})} == {
            "a": 1,
            "A": 1,
            "B": 0,
        }
        assert coll.delete_many(query, **options).deleted_count == len({"a", "A"})
        assert list(coll.find({})) == [{"_id": "B", "n": 0}]


def test_unindexed_memory_records_reject_duplicate_aliases_before_batch_publish():
    engine = MemoryEngine()
    with MongoClient(engine) as client:
        coll = client.db.legacy
        coll.insert_one({"_id": 42})
        # Older raw rows have no precomputed identity. Their physical locator
        # can also differ from the current canonical locator for the payload.
        records = engine._storage["db"]["legacy"]
        old_key = engine._storage_key(42)
        records["historical"] = records.pop(old_key)
        engine._storage["db"]["legacy"] = dict(records)
        with pytest.raises(DuplicateKeyError):
            coll.insert_one({"_id": 42.0})
        assert list(coll.find({})) == [{"_id": 42}]
        coll.insert_many([{"_id": 43}, {"_id": 44}])
        assert [row["_id"] for row in coll.find({}).sort("_id", 1)] == [42, 43, 44]
