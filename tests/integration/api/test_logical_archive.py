import json
import subprocess
import sys

from datetime import UTC, datetime

import pytest

from mongoeco import AsyncMongoClient, MongoClient, SearchIndexModel
from mongoeco.api._sync.client import Database
from mongoeco.backup import export_database, restore_database
from mongoeco.core import codec
from mongoeco.engines import EngineCapabilities, MemoryEngine, SQLiteEngine
from mongoeco.errors import OperationFailure


DUPLICATE_KEY = 11000


@pytest.mark.parametrize(
    ["source", "target"], [(MemoryEngine, SQLiteEngine), (SQLiteEngine, MemoryEngine)]
)
def test_archive_cross_engine(source, target):
    bson = pytest.importorskip("bson")
    with MongoClient(source()) as a, MongoClient(target()) as b:
        a.db.create_collection("empty")
        c = a.db.create_collection("items", validator={"long": {"$gte": bson.Int64(7)}})
        c.create_index("$**", name="wc", wildcard_projection={"private": 0})
        c.create_index([("z", -1), ("a", 1)], name="compound")
        c.create_index(
            "small", partial_filter_expression={"long": {"$eq": bson.Int64(7)}}
        )
        c.insert_one(
            {
                "_id": 1,
                "small": 7,
                "long": bson.Int64(7),
                "bin": bson.Binary(b"hi", 128),
            }
        )
        snapshot = json.loads(json.dumps(export_database(a.db)))
        restore_database(b.db, snapshot)
        assert set(b.db.list_collection_names()) == {"items", "empty"}
        assert b.db.items.options() == c.options()
        assert b.db.items.index_information() == c.index_information()
        assert type(b.db.items.options()["validator"]["long"]["$gte"]) is bson.Int64
        partial = b.db.items.index_information()["small_1"]["partialFilterExpression"]
        assert type(partial["long"]["$eq"]) is bson.Int64
        assert bson.BSON.encode(c.find_one()) == bson.BSON.encode(b.db.items.find_one())
        with pytest.raises(ValueError, match="already exist"):
            restore_database(b.db, snapshot)
        b.db.client.drop_database("db")
        snapshot["collections"]["items"]["indexes"] = [
            {"name": "bad", "key": {"x": 1}, "unknown": 1}
        ]
        with pytest.raises((ValueError, TypeError, OperationFailure), match="unknown"):
            restore_database(b.db, snapshot)
        assert b.db.list_collection_names() == []


@pytest.mark.parametrize("engine", [MemoryEngine, SQLiteEngine])
def test_separate_read_instants(engine):
    first, second = datetime(2026, 1, 1, tzinfo=UTC), datetime(2026, 1, 2, tzinfo=UTC)
    with MongoClient(engine(), now_factory=lambda: second) as c:
        coll = c.db.items
        coll.insert_many([{"_id": 1}, {"_id": 2}])
        a = coll.find({}, {"t": "$$NOW"}, read_at=first, batch_size=1)
        b = coll.find({}, {"t": "$$NOW"}, read_at=second, batch_size=1)
        agg = coll.aggregate([{"$project": {"t": "$$NOW"}}], read_at=first)
        assert next(b)["t"] == second.replace(tzinfo=None)
        assert next(a)["t"] == first.replace(tzinfo=None)
        assert next(b)["t"] == second.replace(tzinfo=None)
        assert next(a)["t"] == first.replace(tzinfo=None)
        assert [doc["t"] for doc in agg] == [first.replace(tzinfo=None)] * 2


@pytest.mark.parametrize("engine", [MemoryEngine, SQLiteEngine])
def test_restore_bson_dates_uuid_and_search_catalog(engine):
    binary = pytest.importorskip("bson.binary")

    with MongoClient(engine()) as client:
        items = client.source.items
        items.insert_one(
            {
                "_id": 9,
                "legacy": binary.Binary(bytes(range(16)), binary.OLD_UUID_SUBTYPE),
                "standard": binary.Binary(bytes(range(16)), binary.UUID_SUBTYPE),
                "literal": {"$mongoeco": {"type": "int64", "value": 7}},
            }
        )
        items.update_one({}, [{"$set": {"date": {"$toDate": 2**63 - 1}}}])
        items.create_search_index(
            SearchIndexModel({"mappings": {"dynamic": True}}, name="text")
        )
        snapshot = json.loads(json.dumps(export_database(client.source)))
        restore_database(client.target, snapshot)
        assert export_database(client.target) == snapshot


@pytest.mark.parametrize("engine", [MemoryEngine, SQLiteEngine])
def test_restore_preflights_every_document_and_rolls_back_target(engine, monkeypatch):
    with MongoClient(engine()) as client:
        client.source.create_collection("first")
        client.source.last.insert_one({"_id": 1})
        client.target.keep.insert_one({"_id": "untouched"})
        snapshot = export_database(client.source)
        docs = snapshot["collections"]["last"]["documents"]
        docs.append(docs[0])
        with pytest.raises(OperationFailure) as error:
            restore_database(client.target, snapshot)
        assert error.value.code == DUPLICATE_KEY
        assert client.target.list_collection_names() == ["keep"]
        docs.pop()
        create = Database.create_collection
        calls = []

        def fail_on_second_destination_collection(db, name, **options):
            if db.client is client:
                calls.append(name)
                if name == "last":
                    msg = "target failure"
                    raise RuntimeError(msg)
            return create(db, name, **options)

        monkeypatch.setattr(
            Database, "create_collection", fail_on_second_destination_collection
        )
        with pytest.raises(RuntimeError, match="target failure"):
            restore_database(client.target, snapshot)
        assert calls == ["first", "last"]
        assert client.target.list_collection_names() == ["keep"]
        assert client.target.keep.find_one() == {"_id": "untouched"}


@pytest.mark.parametrize(
    "archive",
    [
        {},
        {"version": True, "collections": {}},
        {"version": 1, "collections": []},
        {"version": 1, "collections": {"bad": {}}},
        {
            "version": 1,
            "collections": {
                "bad": {
                    "options": [],
                    "indexes": [],
                    "search_indexes": [],
                    "documents": [],
                }
            },
        },
        {
            "version": 1,
            "collections": {
                "bad": {
                    "options": {},
                    "indexes": [],
                    "search_indexes": [],
                    "documents": [{}],
                }
            },
        },
    ],
)
def test_invalid_archive_leaves_target_empty(archive):
    with MongoClient() as client:
        with pytest.raises(ValueError, match=r"archive|Archive|Invalid collection"):
            restore_database(client.db, archive)
        assert not client.db.list_collection_names()


@pytest.mark.asyncio
@pytest.mark.parametrize("engine", [MemoryEngine, SQLiteEngine])
async def test_async_read_at_is_operation_scoped(engine):
    instant = datetime(2026, 1, 1, 12, 0, 0, 123456, tzinfo=UTC)
    async with AsyncMongoClient(engine()) as client:
        collection = client.db.items
        await collection.insert_one({"_id": 1})
        deferred = collection.find({}, {"at": "$$NOW"}, read_at=instant)
        later = collection.aggregate(
            [{"$project": {"at": "$$NOW"}}], read_at=instant.replace(day=2)
        )
        expected = instant.replace(tzinfo=None, microsecond=123000)
        assert (await later.to_list())[0]["at"] == expected.replace(day=2)
        assert (await deferred.clone().to_list())[0]["at"] == expected
        assert (await deferred.to_list())[0]["at"] == expected
        with pytest.raises(TypeError, match="datetime"):
            collection.find(read_at="invalid")


def test_external_engine_contract_is_explicit():
    class ExternalEngine(MemoryEngine):
        capabilities = EngineCapabilities(injected_clock=False, change_delivery="none")

    with MongoClient(ExternalEngine()) as client:
        with pytest.raises(ValueError, match="native Memory or SQLite"):
            restore_database(client.db, {"version": 1, "collections": {}})
        with pytest.raises(ValueError, match="supports injected clocks"):
            client.db.items.find(read_at=datetime.now(UTC))


def test_restore_reports_changed_index_before_touching_destination():
    with MongoClient() as client:
        client.source.items.create_index("value")
        snapshot = export_database(client.source)
        snapshot["collections"]["items"]["indexes"][0]["background"] = True
        with pytest.raises(ValueError, match="changes indexes"):
            restore_database(client.target, snapshot)
        assert not client.target.list_collection_names()


def test_export_rejects_namespace_it_cannot_recreate(monkeypatch):
    monkeypatch.setattr(
        Database, "list_collections", lambda self, **kwargs: [{"type": "view"}]
    )
    with (
        MongoClient() as client,
        pytest.raises(ValueError, match="namespace type: view"),
    ):
        export_database(client.db)


def test_restore_rejects_reordered_bson_document():
    with MongoClient() as client:
        client.source.items.insert_one({"_id": 4, "value": "a"})
        snapshot = export_database(client.source)
        docs = snapshot["collections"]["items"]["documents"]
        doc = docs[0]
        docs[0] = {"value": doc["value"], "_id": doc["_id"]}
        with pytest.raises(ValueError, match="changes documents"):
            restore_database(client.target, snapshot)
        assert not client.target.list_collection_names()


@pytest.mark.parametrize("backend", ["memory", "sqlite"])
@pytest.mark.parametrize("method", ["find", "aggregate"])
def test_explicit_read_clock_cannot_expire_shared_documents(backend, method, tmp_path):
    instant = datetime(2026, 1, 1, tzinfo=UTC)
    future = instant.replace(day=2)
    clock = [instant]
    path = str(tmp_path / "clock.sqlite")
    engine = MemoryEngine() if backend == "memory" else SQLiteEngine(path)
    with MongoClient(engine, now_factory=lambda: clock[0]) as client:
        coll = client.db.items
        coll.create_index("t", expire_after_seconds=1)
        coll.insert_one({"_id": 1, "t": instant})
        projection = {"at": "$$NOW"}
        cursor = (
            coll.find({}, projection, read_at=future)
            if method == "find"
            else coll.aggregate([{"$project": projection}], read_at=future)
        )
        assert list(cursor) == [{"_id": 1, "at": future.replace(tzinfo=None)}]
        assert coll.find_one(1) is not None
        if backend == "memory":
            clock[0] = future
            assert coll.find_one(1) is None
    if backend == "sqlite":
        with MongoClient(SQLiteEngine(path), now_factory=lambda: clock[0]) as reopened:
            assert reopened.db.items.find_one(1) is not None
            clock[0] = future
            assert reopened.db.items.find_one(1) is None


def test_archive_catalog_int64_survives_without_sdk(tmp_path):
    bson = pytest.importorskip("bson")
    path = str(tmp_path / "source.db")
    copy = str(tmp_path / "restored.db")
    with MongoClient(SQLiteEngine(path)) as source:
        predicate = {"n": {"$in": [bson.Int64(7)]}}
        coll = source.db.create_collection("t", validator=predicate)
        coll.create_index("n", name="partial", partial_filter_expression=predicate)
        expected = export_database(source.db)
    subprocess.run(  # noqa: S603 - fixed child program, isolated SDK imports
        [
            sys.executable,
            "-c",
            """
import sys
sys.modules["bson"] = sys.modules["pymongo"] = None
from mongoeco import MongoClient
from mongoeco.backup import export_database, restore_database
from mongoeco.engines import MemoryEngine, SQLiteEngine
with MongoClient(SQLiteEngine(sys.argv[1])) as src, MongoClient(MemoryEngine()) as mem:
    restore_database(mem.db, export_database(src.db))
    with MongoClient(SQLiteEngine(sys.argv[2])) as dst:
        restore_database(dst.db, export_database(mem.db))
""",
            path,
            copy,
        ],
        check=True,
    )
    with MongoClient(SQLiteEngine(copy)) as restored:
        assert export_database(restored.db) == expected

def test_sdk_free_catalog_codec_keeps_integer_width(monkeypatch):
    monkeypatch.setattr(codec, "BsonInt64Public", None)
    value = {"entries": [{"$mongoeco": {"type": "int64", "value": 7}}, 7, None]}
    restored = codec.DocumentCodec.decode_catalog_value(value)
    assert restored == {"entries": [7, 7, None]}
    assert codec.DocumentCodec.encode(restored) == value
