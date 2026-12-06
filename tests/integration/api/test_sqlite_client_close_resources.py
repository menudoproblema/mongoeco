"""Last-client resource ownership with SQLite outbox maintenance."""

import sqlite3

from contextlib import closing

import pytest

from mongoeco import MongoClient
from mongoeco.engines import SQLiteEngine, sqlite as sqlite_engine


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
