"""PyMongo retries a file-backed transaction after an external writer commits."""

import asyncio

import pytest

from mongoeco.engines import SQLiteEngine
from mongoeco.wire import AsyncMongoEcoProxyServer


pymongo = pytest.importorskip("pymongo")


@pytest.mark.asyncio
async def test_sdk_retries_only_the_obsolete_snapshot(tmp_path):
    path = str(tmp_path / "conflict.db")
    async with (
        AsyncMongoEcoProxyServer(engine=SQLiteEngine(path)) as first,
        AsyncMongoEcoProxyServer(engine=SQLiteEngine(path)) as second,
    ):
        def exercise():
            with (
                pymongo.MongoClient(first.address.uri) as client,
                pymongo.MongoClient(second.address.uri) as writer,
                client.start_session() as session,
            ):
                coll = client.txn.docs
                coll.insert_one({"_id": 0, "v": 0})
                observed = []

                def increment(active):
                    observed.append(coll.find_one(0, session=active)["v"])
                    if len(observed) == 1:
                        writer.txn.docs.update_one({"_id": 0}, {"$inc": {"v": 1}})
                    coll.update_one({"_id": 0}, {"$inc": {"v": 1}}, session=active)

                session.with_transaction(increment)
                assert observed == [0, 1]
                assert coll.find_one(0) == {"_id": 0, "v": 2}

        await asyncio.to_thread(exercise)


@pytest.mark.asyncio
async def test_sdk_sessions_on_one_proxy_keep_their_own_read_views(tmp_path):
    engine = SQLiteEngine(str(tmp_path / "views.db"))
    async with AsyncMongoEcoProxyServer(engine=engine) as server:
        def exercise():
            with (
                pymongo.MongoClient(server.address.uri) as client,
                client.start_session() as writer,
                client.start_session() as reader,
            ):
                coll = client.txn.docs
                coll.insert_one({"_id": 0})
                writer.start_transaction()
                coll.insert_one({"_id": 1}, session=writer)
                reader.start_transaction()
                assert coll.find_one(1, session=reader) is None
                assert coll.find_one(1) is None
                writer.commit_transaction()
                assert coll.find_one(1) == {"_id": 1}
                assert coll.find_one(1, session=reader) is None
                reader.commit_transaction()
                assert coll.find_one(1, session=reader) == {"_id": 1}

        await asyncio.to_thread(exercise)
