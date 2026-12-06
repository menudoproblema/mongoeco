"""One physical admission per valid insert frame at every public entry point."""

import asyncio

import pymongo
import pytest

from benchmarks.insert_admission import CountedMemory, CountedSQLite, measure

from mongoeco import MongoClient
from mongoeco.wire import AsyncMongoEcoProxyServer


@pytest.mark.asyncio
@pytest.mark.parametrize("backend", [CountedMemory, CountedSQLite])
@pytest.mark.parametrize("route", ["collection", "command", "wire"])
async def test_valid_insert_frame_enters_engine_once_at_each_size(backend, route):
    engine = backend()

    def verify(client):
        with client:
            for size in (200, 400, 800):
                result = measure(client, engine, route, size, repeats=1)
                assert result["admissions"] == [1]

    if route == "wire":
        async with AsyncMongoEcoProxyServer(engine=engine) as proxy:
            await asyncio.to_thread(verify, pymongo.MongoClient(proxy.address.uri))
    else:
        await asyncio.to_thread(verify, MongoClient(engine))


@pytest.mark.asyncio
@pytest.mark.parametrize("dialect", ["7.0", "8.0", "9.0"])
async def test_sdk_oversized_sequence_fails_command_before_a_valid_prefix(dialect):
    async with AsyncMongoEcoProxyServer(mongodb_dialect=dialect) as proxy:

        def verify():
            with pymongo.MongoClient(proxy.address.uri) as client:
                coll = client.sizes.docs
                docs = [{"_id": 0}, {"_id": 1, "v": "x" * (16 * 1024 * 1024 + 16384)}]
                with pytest.raises(pymongo.errors.OperationFailure) as caught:
                    coll.insert_many(docs, ordered=False)
                assert caught.value.details["codeName"] == "BSONObjectTooLarge"
                assert not isinstance(caught.value, pymongo.errors.BulkWriteError)
                assert coll.count_documents({}) == 0

        await asyncio.to_thread(verify)
