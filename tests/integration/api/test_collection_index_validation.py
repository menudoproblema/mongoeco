"""Public validate counts logical keys and detects divergent SQLite entries."""

import sqlite3

from contextlib import closing

import pytest

from mongoeco import MongoClient
from mongoeco.engines import MemoryEngine, SQLiteEngine
from mongoeco.errors import CollectionInvalid


@pytest.mark.parametrize("engine", [MemoryEngine, SQLiteEngine])
def test_validate_counts_distinct_keys_within_each_record(engine):
    with MongoClient(engine()) as client:
        coll = client.db.items
        coll.insert_many(
            [
                {"_id": 1, "tags": ["X", "x", "y"], "enabled": True, "rank": 0},
                {"_id": 2, "tags": ["x", "x"], "enabled": False},
                {"_id": 3},
                {"_id": 4, "tags": []},
            ]
        )
        coll.create_index(
            "tags", name="tags", collation={"locale": "en", "strength": 1}
        )
        coll.create_index("rank", name="rank", sparse=True)
        coll.create_index(
            [("enabled", 1), ("tags", 1)],
            name="eligible",
            partialFilterExpression={"enabled": True},
        )
        result = client.db.validate_collection("items")
        assert result["valid"]
        assert result["nrecords"] == coll.count_documents({})
        assert result["keysPerIndex"] == {
            "_id_": 4,
            "tags": 5,
            "eligible": 3,
            "rank": 1,
        }
        coll.delete_many({})
        assert set(client.db.validate_collection("items")["keysPerIndex"].values()) == {
            0
        }


def test_validate_reports_missing_extra_and_orphan_entries_without_repair(tmp_path):
    path = tmp_path / "entries.sqlite"
    engine = SQLiteEngine(str(path))
    with MongoClient(engine) as client:
        for coll in (client.db.items, client.db.neighbors):
            coll.insert_many(
                [
                    {"_id": 1, "tags": ["a", "a", "b"], "n": 1},
                    {"_id": 2, "tags": ["b", "c"], "n": 2},
                ]
            )
            coll.create_index("tags", name="tags")
            coll.create_index("n", name="n")
        with closing(sqlite3.connect(path)) as raw, raw:
            cid = raw.execute(
                "SELECT collection_id FROM collections WHERE coll_name='items'"
            ).fetchone()[0]
            raw.execute(
                "DELETE FROM multikey_entries WHERE collection_id=? "
                "AND element_key='a'",
                (cid,),
            )
            raw.execute(
                "INSERT INTO multikey_entries SELECT * FROM multikey_entries "
                "WHERE collection_id=? AND element_key='c'",
                (cid,),
            )
            raw.execute(
                "UPDATE scalar_index_entries SET storage_key='orphan' "
                "WHERE collection_id=? AND index_name='n'",
                (cid,),
            )
        for _ in range(2):
            result = client.db.command({"validate": "items", "full": True})
            assert not result["valid"]
            assert result["keysPerIndex"] == {"_id_": 2, "tags": 4, "n": 2}
            for detail in (
                "1 missing multikey",
                "1 extra multikey",
                "2 missing scalar",
                "2 extra scalar",
            ):
                assert any(detail in message for message in result["errors"])
        assert client.db.validate_collection("neighbors")["valid"]
        with pytest.raises(CollectionInvalid, match="missing multikey"):
            client.db.validate_collection("items")


def test_validate_leaves_a_missing_physical_index_untouched(tmp_path):
    path = str(tmp_path / "ddl.sqlite")
    engine = SQLiteEngine(path)
    with MongoClient(engine) as client:
        client.db.items.insert_one({"_id": 1, "tags": ["a"]})
        client.db.items.create_index("tags")
        with closing(sqlite3.connect(path)) as raw:
            name = raw.execute("SELECT multikey_physical_name FROM indexes").fetchone()[
                0
            ]
            raw.execute(f'DROP INDEX "{name}"')
            statements = []
            engine._connection.set_trace_callback(statements.append)
            try:
                result = client.db.command({"validate": "items"})
            finally:
                engine._connection.set_trace_callback(None)
            assert not result["valid"]
            assert any(name in error for error in result["errors"])
            assert (
                raw.execute(
                    "SELECT name FROM sqlite_schema WHERE name=?", (name,)
                ).fetchall()
                == []
            )
            assert not any(
                statement.lstrip()
                .upper()
                .startswith(("INSERT", "DELETE", "UPDATE", "CREATE", "DROP", "ALTER"))
                for statement in statements
            )


def test_validate_uses_single_sqlite_snapshot_during_concurrent_write(
    tmp_path, monkeypatch
):
    path = str(tmp_path / "concurrent.sqlite")
    engine = SQLiteEngine(path)
    with MongoClient(engine) as reader, MongoClient(SQLiteEngine(path)) as writer:
        reader.db.items.insert_one({"_id": 1, "tags": ["a", "b"]})
        reader.db.items.create_index("tags", name="tags")
        writer.db.items.find_one()
        original = engine._read_index_rows

        def write_after_catalog_read(conn, db_name, coll_name):
            rows = original(conn, db_name, coll_name)
            writer.db.items.insert_one({"_id": 2, "tags": ["c"]})
            return rows

        with monkeypatch.context() as patch:
            patch.setattr(engine, "_read_index_rows", write_after_catalog_read)
            result = reader.db.validate_collection("items")
        assert result["valid"]
        assert result["keysPerIndex"] == {"_id_": 1, "tags": 2}
        assert reader.db.validate_collection("items")["keysPerIndex"] == {
            "_id_": 2,
            "tags": 3,
        }


@pytest.mark.parametrize("dialect", ["7.0", "8.0", "9.0"])
@pytest.mark.parametrize("array", [True, False], ids=["multikey", "scalar"])
def test_query_remains_complete_after_creating_partial_index(dialect, array, tmp_path):
    path = str(tmp_path / "partial.sqlite")
    match = ["y", "x", "y"] if array else "y"
    query = {"tags": "y"}
    with MongoClient(SQLiteEngine(path), mongodb_dialect=dialect) as client:
        coll = client.db.items
        coll.insert_many(
            [
                {"_id": 1, "active": True, "tags": match},
                {"_id": 2, "active": False, "tags": match},
            ]
        )
        coll.create_index(
            "tags", name="eligible", partialFilterExpression={"active": True}
        )
        assert sorted(row["_id"] for row in coll.find(query)) == [1, 2]
        coll.insert_one({"_id": 3, "active": False, "tags": match})
        assert client.db.validate_collection("items")["valid"]
        coll.update_one({"_id": 2}, {"$set": {"active": True}})
        coll.update_one({"_id": 1}, {"$set": {"active": False}})
        assert client.db.validate_collection("items")["valid"]

    with MongoClient(SQLiteEngine(path), mongodb_dialect=dialect) as reopened:
        coll = reopened.db.items
        ids = sorted(row["_id"] for row in coll.find(query))
        assert ids == [1, 2, 3]
        assert [
            row["_id"] for row in coll.find(query).sort("_id").skip(1).limit(1)
        ] == [2]
        assert coll.count_documents(query) == len(ids)
        assert coll.update_many(query, {"$set": {"seen": True}}).modified_count == len(
            ids
        )
        assert sorted(row["_id"] for row in coll.find({"seen": True})) == ids
        assert coll.delete_many(query).deleted_count == len(ids)
        assert list(coll.find({})) == []
