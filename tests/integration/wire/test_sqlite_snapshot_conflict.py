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
