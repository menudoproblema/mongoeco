"""Delivery errors and durable checkpoints across lease renewal and release."""

import sqlite3
import threading

import pytest

from mongoeco.compat import MONGODB_DIALECT_70
from mongoeco.core.operation_context import ChangePublicationPolicy, OperationContext
from mongoeco.engines import SQLiteEngine, sqlite as sqlite_engine
from mongoeco.engines._sqlite_outbox import consumer_checkpoint
from mongoeco.errors import OperationFailure


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["renew", "release", "callback_and_release"])
async def test_delivery_recovers_from_lease_failures(tmp_path, monkeypatch, failure):
    engine = SQLiteEngine(str(tmp_path / "outbox.sqlite"))
    await engine.connect()
    try:
        engine.register_change_consumer("listener", initial_checkpoint=0, durable=True)
        context = OperationContext.create(
            dialect=MONGODB_DIALECT_70,
            publication=ChangePublicationPolicy.EMIT,
            change_operation_type="insert",
        )
        await engine.insert_document(
            "db", "rows", {"_id": 0}, operation_context=context
        )
        delivery_started, heartbeat_started = threading.Event(), threading.Event()
        threads = []
        attempts = []
        release = engine._release_change_dispatch_lease

        def release_then_fail(*args):
            release(*args)
            message = "release failed"
            raise sqlite3.OperationalError(message)

        def renew(*_args, **_kwargs):
            threads.append(threading.current_thread())
            heartbeat_started.set()
            return False

        def after_delivery(change):
            attempts.append(change.sequence)
            delivery_started.set()
            if failure == "renew":
                assert heartbeat_started.wait(5)
                threads[0].join(5)
                assert not threads[0].is_alive()
            elif failure == "callback_and_release":
                message = "delivery failed"
                raise ValueError(message)

        def await_delivery(consumer, generation, heartbeat):
            # The consumer first obtains the row. The renewal then loses ownership.
            assert delivery_started.wait(5)
            maintain(consumer, generation, heartbeat)

        with monkeypatch.context() as patch:
            if failure == "renew":
                maintain = engine._maintain_change_dispatch_lease
                patch.setattr(engine, "_maintain_change_dispatch_lease", await_delivery)
                patch.setattr(
                    sqlite_engine, "_CHANGE_DISPATCH_HEARTBEAT_SECONDS", 0.001
                )
                patch.setattr(sqlite_engine, "_sqlite_renew_consumer_lease", renew)
                error, reason = OperationFailure, "lease was lost"
            else:
                patch.setattr(
                    engine, "_release_change_dispatch_lease", release_then_fail
                )
                error, reason = (
                    (ValueError, "delivery failed")
                    if failure == "callback_and_release"
                    else (sqlite3.OperationalError, "release failed")
                )
            with pytest.raises(error, match=reason):
                engine.dispatch_committed_changes("listener", after_delivery)
        acknowledged = failure == "release"
        assert consumer_checkpoint(
            engine._change_delivery_connection, "listener"
        ) == int(acknowledged)
        engine.dispatch_committed_changes(
            "listener", lambda change: attempts.append(change.sequence)
        )
        assert attempts == ([1] if acknowledged else [1, 1])
        assert consumer_checkpoint(engine._change_delivery_connection, "listener") == 1
    finally:
        await engine.disconnect()
