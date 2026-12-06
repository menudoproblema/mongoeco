"""One physical insert batch performs one writer-side retention check."""

import sqlite3

from contextlib import closing

import pytest

from mongoeco import MongoClient
from mongoeco.engines import SQLiteEngine


@pytest.mark.parametrize("size", [16, 64])
def test_command_batch_checks_retention_once_and_replays_every_effect(tmp_path, size):
    path = str(tmp_path / "outbox.db")
    engine = SQLiteEngine(path)
    with MongoClient(engine) as client:
        coll = client.test.docs
        coll.insert_one({"_id": 0})
        with coll.watch(max_await_time_ms=1) as stream:
            trace = []
            engine._connection.set_trace_callback(trace.append)
            try:
                reply = client.test.command(
                    {
                        "insert": "docs",
                        "documents": [{"_id": k + 1} for k in range(size)],
                    }
                )
            finally:
                engine._connection.set_trace_callback(None)
            assert reply["n"] == size
            assert sum("MIN(checkpoint)" in sql for sql in trace) == 1
            assert [
                stream.try_next()["documentKey"]["_id"] for _ in range(size)
            ] == list(range(1, size + 1))
            assert stream.try_next() is None
        with closing(sqlite3.connect(path)) as raw:
            sequences = raw.execute(
                "SELECT sequence FROM change_outbox_identities ORDER BY sequence"
            ).fetchall()
            assert sequences == [(i,) for i in range(1, size + 2)]
