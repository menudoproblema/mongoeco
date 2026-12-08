import os
import sqlite3

from contextlib import closing
from uuid import uuid4

import pytest

from mongoeco import MongoClient
from mongoeco.engines import MemoryEngine, SQLiteEngine
from mongoeco.errors import OperationFailure


NO_QUERY_EXECUTION_PLANS = 291
PROJECTIONS = [{"a": 1}, {"excluded": 0}, {"a": {"b": 1}}]


def _check_index_lifecycle(coll, projection, error_type, error_pattern):
    coll.insert_one({"_id": 1, "a": {"b": ["x", "x"]}, "excluded": "x"})
    coll.create_index("$**", name="wc", wildcardProjection=projection)
    installed = next(i for i in coll.list_indexes() if i["name"] == "wc")
    assert installed["wildcardProjection"] == projection
    assert coll.index_information()["wc"]["wildcardProjection"] == projection
    assert list(coll.find({"a.b": "x"}, {"_id": 1}, hint="wc")) == [{"_id": 1}]
    assert coll.find_one({"excluded": "x"})["_id"] == 1
    with pytest.raises(error_type, match=error_pattern):
        list(coll.find({"excluded": "x"}, hint="wc"))
    coll.update_one({"_id": 1}, {"$set": {"a.b": ["y"]}})
    assert coll.find_one({"a.b": "x"}) is None
    assert coll.find_one({"a.b": "y"})["_id"] == 1
    coll.delete_one({"_id": 1})
    assert coll.find_one({"a.b": "y"}) is None


@pytest.mark.parametrize("backend", [MemoryEngine, SQLiteEngine])
@pytest.mark.parametrize("dialect", ["7.0", "8.0", "9.0"])
@pytest.mark.parametrize("projection", PROJECTIONS)
def test_projection_controls_lookup_before_and_after_writes(
    backend, dialect, projection
):
    with MongoClient(backend(), mongodb_dialect=dialect) as client:
        _check_index_lifecycle(
            client.db.records, projection, OperationFailure, "usable index"
        )


@pytest.mark.skipif(
    not os.getenv("MONGOECO_REAL_MONGODB_URI"), reason="requires native MongoDB"
)
@pytest.mark.parametrize("projection", PROJECTIONS)
def test_projection_on_native_server(projection):
    driver = pytest.importorskip("pymongo")
    with driver.MongoClient(os.environ["MONGOECO_REAL_MONGODB_URI"]) as client:
        database = client[f"mongoeco_wildcard_{uuid4().hex}"]
        try:
            _check_index_lifecycle(
                database.records,
                projection,
                driver.errors.OperationFailure,
                "planner|plan",
            )
        finally:
            client.drop_database(database.name)


def test_reopen_projected_sqlite_index(tmp_path):
    path = str(tmp_path / "wc.sqlite")
    with MongoClient(SQLiteEngine(path)) as client:
        client.db.t.create_index("$**", name="wc", wildcard_projection={"private": 0})
        client.db.t.insert_one({"_id": 7, "name": "a"})
    with MongoClient(SQLiteEngine(path)) as client:
        assert client.db.t.index_information()["wc"]["wildcardProjection"] == {
            "private": 0
        }
        assert client.db.t.find_one({"name": "a"}, hint="wc") == {"_id": 7, "name": "a"}


@pytest.mark.parametrize("backend", [MemoryEngine, SQLiteEngine])
@pytest.mark.parametrize(
    ["keys", "projection", "options", "code"],
    [
        ("$**", {}, {}, 9),
        ("$**", {"a": 1, "b": 0}, {}, 31254),
        ("$**", {"a.b": 1, "a": 1}, {}, 31250),
        ("$**", {"a.b": 1, "a": {"b": 1}}, {}, 31250),
        ("$**", {"a..b": 1}, {}, 67),
        ("$**", {"a": 1}, {"sparse": True}, 67),
        ("$**", {"a": 1}, {"expire_after_seconds": 1}, 67),
        ([("first", 1), ("$**", 1)], {"first": 1}, {}, 7246208),
        ([("first", 1), ("$**", 1)], {"other": 0}, {}, 7246210),
    ],
)
def test_invalid_wildcard_definitions(backend, keys, projection, options, code):
    with MongoClient(backend()) as client:
        with pytest.raises(OperationFailure) as error:
            client.db.items.create_index(
                keys, name="wc", wildcard_projection=projection, **options
            )
        assert error.value.code == code
        assert "wc" not in client.db.items.index_information()


def test_sqlite_reads_ordinary_key_document_with_wildcard_projection_field(tmp_path):
    path = str(tmp_path / "ordinary.sqlite")
    with MongoClient(SQLiteEngine(path)) as client:
        client.db.rows.create_index("wildcardProjection", name="ordinary")
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute(
            "UPDATE indexes SET keys=? WHERE name='ordinary'",
            ('{"wildcardProjection":1}',),
        )
    with MongoClient(SQLiteEngine(path)) as client:
        metadata = client.db.rows.index_information()["ordinary"]
        assert metadata["key"] == [("wildcardProjection", 1)]
        assert "wildcardProjection" not in metadata


def _check_projected_hint_queries(coll, error_type):
    coll.insert_many(
        [
            {"_id": 1, "tenant": 1, "a": 1},
            {"_id": 2, "tenant": 1},
            {"_id": 3, "tenant": 2, "a": {"b": 2}},
            {"_id": 4, "a": [7]},
            {"_id": 5, "a": None},
        ]
    )
    for key in ["$**", [("tenant", 1), ("$**", 1)], [("$**", 1), ("tenant", 1)]]:
        compound_prefix = isinstance(key, list) and key[0][0] == "tenant"
        coll.create_index(key, name="projected", wildcardProjection={"a": True})
        cases = [
            ({"tenant": 1}, [1, 2] if compound_prefix else None),
            ({"a": 1}, None if compound_prefix else [1]),
            ({"a": {"$gt": 0}}, None if compound_prefix else [1, 4]),
            ({"a": {"$in": [1, 7]}}, None if compound_prefix else [1, 4]),
            ({"a": {"$exists": True}}, None if compound_prefix else [1, 3, 4, 5]),
            ({"$or": [{"a.b": 2}, {"a": 1}]}, None if compound_prefix else [1, 3]),
            ({"a": None}, None),
            ({"a": {"$exists": False}}, None),
            ({"tenant": 1, "a": 1}, [1]),
        ]
        for query, expected in cases:
            if expected is None:
                with pytest.raises(error_type) as error:
                    list(coll.find(query, hint="projected"))
                assert error.value.code == NO_QUERY_EXECUTION_PLANS
            else:
                assert (
                    sorted(row["_id"] for row in coll.find(query, hint="projected"))
                    == expected
                )
        coll.drop_index("projected")


@pytest.mark.parametrize("backend", [MemoryEngine, SQLiteEngine])
def test_projected_hint_operands_and_compound_prefix(backend):
    with MongoClient(backend(), mongodb_dialect="9.0") as client:
        _check_projected_hint_queries(client.db.items, OperationFailure)


@pytest.mark.skipif(
    not os.getenv("MONGOECO_REAL_MONGODB_URI"), reason="requires native MongoDB"
)
def test_projected_hint_operands_and_compound_prefix_on_server():
    driver = pytest.importorskip("pymongo")
    with driver.MongoClient(os.environ["MONGOECO_REAL_MONGODB_URI"]) as client:
        database = client[f"mongoeco_wildcard_{uuid4().hex}"]
        try:
            _check_projected_hint_queries(
                database.items, driver.errors.OperationFailure
            )
        finally:
            client.drop_database(database.name)


@pytest.mark.parametrize("backend", ["memory", "sqlite"])
def test_wildcard_catalog_preserves_bson_leaf_types(tmp_path, backend):
    bson = pytest.importorskip("bson")
    projection = {"a": {"b": True, "c": 2}, "d": 1.0, "e": bson.Int64(1), "_id": False}
    path = str(tmp_path / "wc.db")
    engine = MemoryEngine() if backend == "memory" else SQLiteEngine(path)

    def verify(collection):
        installed = next(i for i in collection.list_indexes() if i["name"] == "wc")
        assert bson.BSON.encode(installed["wildcardProjection"]) == bson.BSON.encode(
            projection
        )
        info = collection.index_information()["wc"]
        assert bson.BSON.encode(info["wildcardProjection"]) == bson.BSON.encode(
            projection
        )

    with MongoClient(engine) as client:
        client.db.t.create_index("$**", name="wc", wildcardProjection=projection)
        verify(client.db.t)
    if backend == "sqlite":
        with MongoClient(SQLiteEngine(path)) as reopened:
            verify(reopened.db.t)
