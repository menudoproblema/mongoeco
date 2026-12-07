"""Clients using different sync runners can safely share a single MemoryEngine."""

import asyncio

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from threading import Barrier, Event

import pytest

from mongoeco import MongoClient
from mongoeco.engines import MemoryEngine


@pytest.mark.parametrize("client_count", [1, 4])
def test_shared_clients_preserve_all_concurrent_increments(client_count):
    engine = MemoryEngine()
    with ExitStack() as stack:
        clients = [
            stack.enter_context(MongoClient(engine)) for _ in range(client_count)
        ]
        coll = clients[0].db.docs
        coll.insert_many([{"_id": i, "v": 0} for i in range(300)])
        barrier = Barrier(4)

        def increment(worker):
            docs = clients[worker % client_count].db.docs
            barrier.wait(timeout=10)
            for _ in range(50):
                docs.update_many({}, {"$inc": {"v": 1}})
                assert docs.find_one(0)["v"] > 0

        with ThreadPoolExecutor(4) as pool:
            list(pool.map(increment, range(4)))
        assert [doc["v"] for doc in coll.find()] == [200] * 300


@pytest.mark.asyncio
async def test_cancelled_handoff_releases_next_waiter():
    engine = MemoryEngine()
    lock = engine._get_lock("db", "docs")
    ready = asyncio.Event()

    async def use_lock():
        ready.set()
        async with lock:
            return True

    async with lock:
        cancelled = asyncio.create_task(use_lock())
        await ready.wait()
        ready.clear()
        following = asyncio.create_task(use_lock())
        await ready.wait()
    # The first waiter owns the handoff but has not resumed its coroutine yet.
    cancelled.cancel()
    with pytest.raises(asyncio.CancelledError):
        await cancelled
    assert await asyncio.wait_for(following, timeout=5)


@pytest.mark.asyncio
async def test_closing_peer_while_writer_is_waiting_keeps_namespace_live(monkeypatch):
    engine = MemoryEngine()
    with MongoClient(engine) as peer, MongoClient(engine) as writer:
        await asyncio.to_thread(peer.db.docs.insert_one, {"_id": 0})
        await asyncio.to_thread(writer.db.docs.find_one, 0)
        lock = engine._get_lock("db", "docs")
        arrived = Event()
        acquire = type(lock).__aenter__

        async def observed_acquire(self):
            arrived.set()
            return await acquire(self)

        async with lock:
            monkeypatch.setattr(type(lock), "__aenter__", observed_acquire)
            update = asyncio.create_task(
                asyncio.to_thread(
                    writer.db.docs.update_one, {"_id": 0}, {"$inc": {"v": 1}}
                )
            )
            assert await asyncio.to_thread(arrived.wait, 5)
            await asyncio.to_thread(peer.close)
        assert (await asyncio.wait_for(update, 5)).modified_count == 1
        assert (await asyncio.to_thread(writer.db.docs.find_one, 0))["v"] == 1
