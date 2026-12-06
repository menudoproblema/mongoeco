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
