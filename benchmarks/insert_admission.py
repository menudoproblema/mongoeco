"""Measure physical insert admissions through collection, command and PyMongo wire."""

import asyncio
import json
import platform
import sqlite3
import time

from statistics import median

import pymongo

from mongoeco import MongoClient
from mongoeco.engines import MemoryEngine, SQLiteEngine
from mongoeco.wire import AsyncMongoEcoProxyServer


class CountedMemory(MemoryEngine):
    admissions = 0

    async def _insert_documents_impl(self, *args, **kwargs):
        self.admissions += 1
        return await super()._insert_documents_impl(*args, **kwargs)


class CountedSQLite(SQLiteEngine):
    admissions = 0

    def _insert_document_sync(self, *args, **kwargs):
        self.admissions += 1
        return super()._insert_document_sync(*args, **kwargs)

    def _insert_documents_sync(self, *args, **kwargs):
        self.admissions += 1
        return super()._insert_documents_sync(*args, **kwargs)


def measure(client, engine, route, size, *, repeats=3):
    times = []
    calls = []
    for repeat in range(repeats):
        coll = client.admission[f"n{size}_{repeat}"]
        docs = [{"_id": i, "value": i, "tags": [i, i + 1]} for i in range(size)]
        before = engine.admissions
        start = time.perf_counter_ns()
        if route == "command":
            result = coll.database.command({"insert": coll.name, "documents": docs})
            inserted = result["n"]
        else:
            inserted = len(coll.insert_many(docs).inserted_ids)
        times.append(round((time.perf_counter_ns() - start) / 1e6, 3))
        calls.append(engine.admissions - before)
        if inserted != size or coll.count_documents({}) != size:
            message = "insert response or persisted count differs from batch size"
            raise AssertionError(message)
    return {"size": size, "ms": times, "median_ms": median(times), "admissions": calls}


async def main():
    print(  # noqa: T201 - JSON Lines benchmark output
        json.dumps(
            {
                "platform": platform.platform(),
                "python": platform.python_version(),
                "sqlite": sqlite3.sqlite_version,
                "pymongo": pymongo.version,
            }
        ),
        flush=True,
    )
    for factory in (CountedMemory, CountedSQLite):
        for route in ("collection", "command", "wire"):
            engine = factory()

            def run(client, engine=engine, route=route, name=factory.__name__):
                with client:
                    client.admin.command("ping")
                    for size in (200, 400, 800):
                        print(  # noqa: T201 - JSON Lines benchmark output
                            json.dumps(
                                {
                                    "engine": name,
                                    "route": route,
                                    **measure(client, engine, route, size),
                                }
                            ),
                            flush=True,
                        )

            if route == "wire":
                async with AsyncMongoEcoProxyServer(engine=engine) as proxy:
                    await asyncio.to_thread(run, pymongo.MongoClient(proxy.address.uri))
            else:
                await asyncio.to_thread(run, MongoClient(engine))


if __name__ == "__main__":
    asyncio.run(main())
