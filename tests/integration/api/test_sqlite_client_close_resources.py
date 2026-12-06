"""Last-client resource ownership with SQLite outbox maintenance."""

import asyncio
import sqlite3

from contextlib import closing

import pytest

from mongoeco import AsyncMongoClient, MongoClient
from mongoeco.engines import SQLiteEngine, sqlite as sqlite_engine
from mongoeco.errors import InvalidOperation


def test_last_options_client_closes_under_foreign_writer(tmp_path):
    path = str(tmp_path / "shared.db")
    engine = SQLiteEngine(path)
    client = MongoClient(engine)
    view = client.with_options()
    try:
        client.test.items.insert_one({"_id": 0})
        assert view.test.items.find_one(0) == {"_id": 0}
        data, control = engine._connection, engine._change_delivery_connection
        heartbeat = engine._registration_heartbeat_thread
        client.close()
        assert heartbeat.is_alive()
        assert view.test.items.find_one(0) == {"_id": 0}
        with closing(sqlite3.connect(path)) as writer:
            writer.execute("BEGIN IMMEDIATE")
            view.close()
            assert writer.in_transaction
        assert not heartbeat.is_alive()
        for conn in (data, control):
            with pytest.raises(sqlite3.ProgrammingError, match="closed"):
                conn.execute("SELECT 1")
        with MongoClient(engine) as reopened:
            assert reopened.test.items.find_one(0) == {"_id": 0}
    finally:
        view.close()
        client.close()


def test_maintenance_failure_releases_handles_and_owned_executor(tmp_path, monkeypatch):
    engine = SQLiteEngine(str(tmp_path / "errors.db"), executor_workers=1)
    client = MongoClient(engine)
    client.test.items.insert_one({"_id": 0})
    connections = [engine._connection, engine._change_delivery_connection]
    threads = tuple(engine._executor._threads)

    def fail(*args, **kwargs):
        message = "forced outbox failure"
        raise RuntimeError(message)

    with monkeypatch.context() as context:
        context.setattr(sqlite_engine, "_sqlite_unregister_consumer", fail)
        with pytest.raises(ExceptionGroup) as error:
            client.close()
        assert any(
            "forced outbox failure" in str(exc) for exc in error.value.exceptions
        )
    assert all(not thread.is_alive() for thread in threads)
    for connection in connections:
        with pytest.raises(sqlite3.ProgrammingError, match="closed"):
            connection.execute("SELECT 1")
    with MongoClient(engine) as reopened:
        assert reopened.test.items.find_one(0) == {"_id": 0}


@pytest.mark.asyncio
@pytest.mark.parametrize("overlap", ["enter", "cancel", "close"])
async def test_concurrent_async_ownership_of_one_physical_connection(tmp_path, overlap):
    acquired, resume = asyncio.Event(), asyncio.Event()

    class HeldConnect(SQLiteEngine):
        async def connect(self):
            await super().connect()
            acquired.set()
            await resume.wait()

    engine = HeldConnect(str(tmp_path / "concurrent.db"))
    client = AsyncMongoClient(engine)
    async with asyncio.timeout(5):
        first = asyncio.create_task(client.__aenter__())
        try:
            await acquired.wait()
            original = engine._connection
            if overlap == "close":
                closing_client = asyncio.create_task(client.close())
                await asyncio.sleep(0)
                resume.set()
                with pytest.raises(InvalidOperation):
                    await first
                await closing_client
            elif overlap == "cancel":
                first.cancel()
                await asyncio.sleep(0)
                first.cancel()
                resume.set()
                with pytest.raises(asyncio.CancelledError):
                    await first
                assert engine._connection_count == 0
                assert engine._connection is None
                async with client:
                    assert engine._connection_count == 1
                    await client.test.docs.insert_one({"_id": 1})
            else:
                second = asyncio.create_task(client.__aenter__())
                await asyncio.sleep(0)
                resume.set()
                assert await first is client
                assert await second is client
                assert engine._connection_count == 1
        finally:
            resume.set()
            await client.close()
        assert engine._connection_count == 0
        with pytest.raises(sqlite3.ProgrammingError, match="closed"):
            original.execute("SELECT 1")


@pytest.mark.asyncio
async def test_failed_registration_heartbeat_releases_file_for_reopen(
    tmp_path, monkeypatch
):
    engine = SQLiteEngine(str(tmp_path / "registration.db"))
    await engine.connect()
    data = engine._connection
    control = engine._change_delivery_connection

    def reject_renewal(*args, **kwargs):
        message = "registration renewal failed"
        raise sqlite3.OperationalError(message)

    with monkeypatch.context() as patch:
        patch.setattr(
            sqlite_engine, "_sqlite_renew_ephemeral_consumers", reject_renewal
        )
        patch.setattr(
            sqlite_engine, "_EPHEMERAL_CHANGE_CONSUMER_HEARTBEAT_SECONDS", 0.001
        )
        engine.register_change_consumer("first")
        thread = engine._registration_heartbeat_thread
        await asyncio.to_thread(thread.join, 5)
        assert not thread.is_alive()
        with pytest.raises(
            sqlite3.OperationalError, match="registration renewal failed"
        ):
            engine.register_change_consumer("second")
        with pytest.raises(
            sqlite3.OperationalError, match="registration renewal failed"
        ):
            await engine.disconnect()
    for connection in (data, control):
        with pytest.raises(sqlite3.ProgrammingError, match="closed"):
            connection.execute("SELECT 1")
    await engine.connect()
    try:
        assert engine.register_change_consumer("second") == 0
    finally:
        await engine.disconnect()
