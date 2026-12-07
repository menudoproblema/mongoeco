"""Hot catalog reuse never exposes shared mutable metadata to public callers."""

import asyncio
import subprocess
import sys

import pytest

from mongoeco import AsyncMongoClient, MongoClient
from mongoeco.engines.sqlite import SQLiteEngine


@pytest.mark.parametrize("file_backed", [False, True])
def test_hot_catalog_reuses_read_only_generation(tmp_path, file_backed):
    async def exercise():
        engine = SQLiteEngine(
            str(tmp_path / "catalog.db") if file_backed else ":memory:"
        )
        async with AsyncMongoClient(engine) as client:
            collection = client.test.records
            await collection.create_index(
                "key", partial_filter_expression={"active": True}
            )
            with engine._lock:
                first = engine._load_indexes("test", "records")
                second = engine._load_indexes("test", "records")
            assert first is second
            with pytest.raises(TypeError, match="immutable"):
                first.clear()
            with pytest.raises(TypeError, match="immutable"):
                first[0].fields.append("other")
            with pytest.raises(TypeError, match="immutable"):
                first[0].partial_filter_expression["active"] = False
            info = await collection.index_information()
            info["key_1"]["partialFilterExpression"]["active"] = False
            indexes = await collection.list_indexes().to_list()
            selected = next(index for index in indexes if index["name"] == "key_1")
            selected["partialFilterExpression"]["active"] = False
            info = await collection.index_information()
            assert info["key_1"]["partialFilterExpression"] == {"active": True}
            await collection.insert_many(
                [
                    {"_id": 1, "key": "yes", "active": True},
                    {"_id": 2, "key": "yes", "active": False},
                ]
            )
            assert await collection.count_documents({"key": "yes", "active": True}) == 1

    asyncio.run(exercise())


@pytest.mark.parametrize("action", ["create", "drop"])
def test_catalog_observes_external_ddl_without_reconnecting(tmp_path, action):
    async def exercise():
        path = str(tmp_path / "external.db")
        async with AsyncMongoClient(SQLiteEngine(path)) as first:
            collection = first.test.records
            await collection.insert_one({"_id": 1, "key": 7})
            if action == "drop":
                await collection.create_index("key")
            async with AsyncMongoClient(SQLiteEngine(path)) as second:
                await collection.index_information()
                if action == "create":
                    await second.test.records.create_index("key")
                else:
                    await second.test.records.drop_index("key_1")
                expected = await second.test.records.index_information()
                assert await collection.index_information() == expected
                assert await collection.find({"key": 7}).to_list() == [
                    {"_id": 1, "key": 7}
                ]

    asyncio.run(exercise())


@pytest.mark.parametrize("read", ["scan", "first", "count"])
def test_read_replans_after_external_index_drop(tmp_path, read):
    async def exercise():
        path = str(tmp_path / "external-read.db")
        async with AsyncMongoClient(SQLiteEngine(path)) as first:
            collection = first.test.records
            await collection.insert_one({"_id": 1, "key": 7})
            await collection.create_index("key")
            async with AsyncMongoClient(SQLiteEngine(path)) as second:
                await collection.index_information()
                await second.test.records.drop_index("key_1")
                if read == "count":
                    assert await collection.count_documents({"key": 7}) == 1
                else:
                    cursor = collection.find({"key": 7})
                    if read == "first":
                        cursor = cursor.limit(1)
                    assert await cursor.to_list() == [{"_id": 1, "key": 7}]

    asyncio.run(exercise())


def test_catalog_is_specific_to_connection_snapshot(tmp_path):
    async def exercise():
        engine = SQLiteEngine(str(tmp_path / "views.db"))
        async with AsyncMongoClient(engine) as client:
            collection = client.test.records
            await collection.create_index("key")
            old_connection = engine._create_sqlite_connection()
            try:
                old_connection.execute("BEGIN")
                old_connection.execute("SELECT name FROM indexes").fetchall()
                await collection.drop_index("key_1")
                await collection.create_index("other")
                with engine._lock:
                    current = engine._load_indexes("test", "records")
                    with engine._bind_connection(old_connection):
                        old = engine._load_indexes("test", "records")
                    assert [index.name for index in current] == ["other_1"]
                    assert [index.name for index in old] == ["key_1"]
                    assert engine._load_indexes("test", "records") is current
                    old_connection.rollback()
                    with engine._bind_connection(old_connection):
                        refreshed = engine._load_indexes("test", "records")
                    assert [index.name for index in refreshed] == ["other_1"]
            finally:
                old_connection.close()

    asyncio.run(exercise())


@pytest.mark.parametrize("read", ["scan", "first", "count"])
def test_catalog_and_read_share_view_during_external_ddl(tmp_path, monkeypatch, read):
    async def exercise():
        path = str(tmp_path / "ddl-during-read.db")
        engine = SQLiteEngine(path)
        writer = SQLiteEngine(path)
        async with AsyncMongoClient(engine) as client:
            collection = client.test.records
            await collection.insert_one({"_id": 1, "key": 7})
            await collection.create_index("key")
            async with AsyncMongoClient(writer):
                original = engine._load_indexes
                dropped = False

                def drop_after_catalog(db_name, coll_name):
                    nonlocal dropped
                    catalog = original(db_name, coll_name)
                    if not dropped and engine._require_connection().in_transaction:
                        dropped = True
                        writer._drop_index_sync("test", "records", "key_1", None)
                    return catalog

                monkeypatch.setattr(engine, "_load_indexes", drop_after_catalog)
                if read == "count":
                    assert await collection.count_documents({"key": 7}) == 1
                else:
                    cursor = collection.find({"key": 7})
                    if read == "first":
                        cursor = cursor.limit(1)
                    assert await cursor.to_list() == [{"_id": 1, "key": 7}]
                assert dropped
                assert "key_1" not in await collection.index_information()

    asyncio.run(exercise())


@pytest.mark.parametrize("action", ["create", "drop"])
def test_catalog_observes_ddl_from_another_process(tmp_path, action):
    async def exercise():
        path = str(tmp_path / "process.db")
        async with AsyncMongoClient(SQLiteEngine(path)) as client:
            collection = client.test.records
            await collection.insert_one({"_id": 1, "key": 7})
            if action == "drop":
                await collection.create_index("key")
            await collection.index_information()
            script = (
                "import sys\n"
                "from mongoeco import MongoClient\n"
                "from mongoeco.engines.sqlite import SQLiteEngine\n"
                "with MongoClient(SQLiteEngine(sys.argv[1])) as client:\n"
                "    if sys.argv[2] == 'create':\n"
                "        client.test.records.create_index('key')\n"
                "    else:\n"
                "        client.test.records.drop_index('key_1')\n"
            )
            await asyncio.to_thread(
                subprocess.run,
                [sys.executable, "-c", script, path, action],
                check=True,
                capture_output=True,
                timeout=20,
            )
            assert ("key_1" in await collection.index_information()) == (
                action == "create"
            )
            assert await collection.find({"key": 7}).to_list() == [{"_id": 1, "key": 7}]

    asyncio.run(exercise())


def test_recreated_namespace_does_not_reuse_old_index_identity(tmp_path):
    async def exercise():
        path = str(tmp_path / "recreated.db")
        async with AsyncMongoClient(SQLiteEngine(path)) as first:
            collection = first.test.records
            await collection.insert_one({"_id": 1, "key": 7})
            await collection.create_index("key")
            assert await collection.find({"key": 7}).limit(1).to_list() == [
                {"_id": 1, "key": 7}
            ]
            async with AsyncMongoClient(SQLiteEngine(path)) as second:
                await second.test.records.drop()
                await second.test.records.insert_one({"_id": 2, "key": 7})
                await second.test.records.create_index("key")
                assert await collection.find({"key": 7}).limit(1).to_list() == [
                    {"_id": 2, "key": 7}
                ]
                assert await collection.count_documents({"key": 7}) == 1

    asyncio.run(exercise())


def test_equivalent_connection_views_share_catalog_representation(tmp_path):
    async def exercise():
        engine = SQLiteEngine(str(tmp_path / "equal-views.db"))
        async with AsyncMongoClient(engine) as client:
            await client.test.records.create_index("key")
            with engine._lock:
                original = engine._load_indexes("test", "records")
            other = engine._create_sqlite_connection()
            try:
                with engine._bind_connection(other):
                    current = engine._load_indexes("test", "records")
                assert current is original
                other.close()
                assert other.index_catalogs == {}
                assert [index.name for index in original] == ["key_1"]
            finally:
                other.close()
        assert engine._cache_state.index_catalog_pool._entries == {}

    asyncio.run(exercise())


@pytest.mark.parametrize("file_backed", [False, True])
@pytest.mark.parametrize("commit", [False, True])
def test_catalog_generations_survive_ddl_and_transaction_finish(
    tmp_path, file_backed, commit
):
    async def exercise():
        engine = SQLiteEngine(
            str(tmp_path / "catalog.db") if file_backed else ":memory:"
        )
        async with AsyncMongoClient(engine) as client:
            collection = client.test.records
            with engine._lock:
                initial = engine._load_indexes("test", "records")
            session = client.start_session()
            session.start_transaction()
            try:
                await collection.create_index("key", session=session)
                with (
                    engine._lock,
                    engine._bind_connection(engine._require_connection(session)),
                ):
                    original = engine._load_indexes("test", "records")
                await collection.create_index("other", session=session)
                with (
                    engine._lock,
                    engine._bind_connection(engine._require_connection(session)),
                ):
                    changed = engine._load_indexes("test", "records")
                assert list(initial) == []
                assert [index.name for index in original] == ["key_1"]
                assert [index.name for index in changed] == ["key_1", "other_1"]
                if commit:
                    session.commit_transaction()
                else:
                    session.abort_transaction()
                with engine._lock:
                    final = engine._load_indexes("test", "records")
                assert [index.name for index in final] == (
                    ["key_1", "other_1"] if commit else []
                )
                assert [index.name for index in original] == ["key_1"]
                assert [index.name for index in changed] == ["key_1", "other_1"]
            finally:
                if session.in_transaction:
                    session.abort_transaction()
                session.close()

    asyncio.run(exercise())


def test_hot_file_cursors_reuse_type_scan_only_for_the_same_committed_view(
    tmp_path, monkeypatch
):
    path = str(tmp_path / "sort-views.db")
    engine = SQLiteEngine(path)
    with MongoClient(engine) as client, MongoClient(SQLiteEngine(path)) as writer:
        coll = client.test.records
        coll.insert_many([{"_id": i, "v": i} for i in range(120)])
        coll.create_index("v")
        scans = []
        open_connection = engine._create_sqlite_connection

        def traced_connection():
            connection = open_connection()
            connection.set_trace_callback(
                lambda sql: (
                    scans.append(sql) if "SUM(CASE WHEN json_type" in sql else None
                )
            )
            return connection

        monkeypatch.setattr(engine, "_create_sqlite_connection", traced_connection)

        def first_three():
            return [r["_id"] for r in coll.find({}).sort("v", 1).limit(3)]

        assert [first_three() for _ in range(3)] == [[0, 1, 2]] * 3
        assert len(scans) == 1
        old = coll.find().sort("v", 1).batch_size(2)
        assert next(old)["_id"] == 0
        try:
            writer.test.records.update_one({"_id": 1}, {"$set": {"v": [-1, 999]}})
            assert first_three() == [1, 0, 2]
            assert [r["v"] for r in old] == list(range(1, 120))
        finally:
            old.close()
        with writer.start_session() as session:
            session.start_transaction()
            writer.test.records.delete_one({"_id": 1}, session=session)
            assert first_three() == [1, 0, 2]
            session.abort_transaction()
        writer.test.records.rename("previous")
        writer.test.records.insert_one({"_id": "new", "v": "text"})
        assert first_three() == ["new"]


def test_reader_does_not_share_observations_across_a_commit_during_snapshot_pin(
    tmp_path, monkeypatch
):
    path = str(tmp_path / "racing-sort.db")
    engine = SQLiteEngine(path)
    with MongoClient(engine) as client, MongoClient(SQLiteEngine(path)) as writer:
        coll = client.test.rows
        coll.insert_many([{"_id": i, "v": i} for i in range(3)])
        coll.create_index("v")

        def sorted_ids():
            return [row["_id"] for row in coll.find().sort("v", 1)]

        assert sorted_ids() == [0, 1, 2]
        new_reader = engine._create_sqlite_connection
        committed = False

        def connect():
            reader = new_reader()
            pin = reader.refresh_catalog_validity

            def commit_after_pin():
                nonlocal committed
                pin()
                if not committed:
                    committed = True
                    writer.test.rows.update_one({"_id": 2}, {"$set": {"v": [-1]}})

            reader.refresh_catalog_validity = commit_after_pin
            return reader

        monkeypatch.setattr(engine, "_create_sqlite_connection", connect)
        assert sorted_ids() == [0, 1, 2]
        assert committed
        assert sorted_ids() == [2, 0, 1]
