"""Public transaction retries preserve document and event identity."""

import asyncio

import pytest

from mongoeco import AsyncMongoClient, MongoClient
from mongoeco.engines import MemoryEngine, SQLiteEngine
from mongoeco.errors import OperationFailure


_TRANSIENT = "TransientTransactionError"
_UNKNOWN = "UnknownTransactionCommitResult"


@pytest.mark.parametrize("engine_cls", [MemoryEngine, SQLiteEngine])
@pytest.mark.parametrize(
    ["labels", "after_commit", "expected_callbacks", "expected_commits"],
    [
        ([_TRANSIENT], False, [1, 2], [1, 2]),
        ([_UNKNOWN], False, [1], [1, 1]),
        ([_UNKNOWN], True, [1], [1, 1]),
        ([_UNKNOWN, _TRANSIENT], True, [1], [1, 1]),
    ],
)
def test_retry_commits_one_write_and_one_event(
    engine_cls, labels, after_commit, expected_callbacks, expected_commits
):
    engine = engine_cls()
    with MongoClient(engine) as client, client.start_session() as session:
        coll = client.retry_test.records
        coll.create_index("key", unique=True)
        callbacks = []
        commits = []
        hooks = session._transaction_hooks[engine._engine_key()]
        physical_commit = hooks.commit

        def commit(active):
            commits.append(active.transaction_number)
            if len(commits) == 1:
                if after_commit:
                    physical_commit(active)
                message = "injected commit fault"
                raise OperationFailure(message, error_labels=tuple(labels))
            physical_commit(active)

        hooks.commit = commit

        def write(active):
            callbacks.append(active.transaction_number)
            coll.insert_one({"_id": 1, "key": "value"}, session=active)
            return active.transaction_number

        with coll.watch(max_await_time_ms=1) as stream:
            assert session.with_transaction(write) == expected_callbacks[-1]
            assert callbacks == expected_callbacks
            assert commits == expected_commits
            assert not session.in_transaction
            assert list(coll.find({"key": "value"})) == [{"_id": 1, "key": "value"}]
            assert stream.try_next()["documentKey"] == {"_id": 1}
            assert stream.try_next() is None


@pytest.mark.asyncio
@pytest.mark.parametrize("engine_cls", [MemoryEngine, SQLiteEngine])
async def test_cancelled_callback_releases_writer_and_publishes_only_next_write(
    engine_cls,
):
    async with AsyncMongoClient(engine_cls()) as client:
        coll = client.retry_test.records
        await coll.create_index("key", unique=True)
        async with coll.watch(max_await_time_ms=1) as stream:
            with client.start_session() as session:
                staged = asyncio.Event()

                async def write(active):
                    await coll.insert_one({"_id": 1, "key": 1}, session=active)
                    staged.set()
                    await asyncio.Event().wait()

                task = asyncio.create_task(session.with_transaction(write))
                await asyncio.wait_for(staged.wait(), timeout=5)
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
                assert not session.in_transaction
                await coll.insert_one({"_id": 2, "key": 1})
                assert [doc["_id"] async for doc in coll.find()] == [2]
                assert (await stream.try_next())["documentKey"] == {"_id": 2}
                assert await stream.try_next() is None


def test_exhausted_unknown_result_never_replays_callback_with_sdk_error():
    pymongo_errors = pytest.importorskip("pymongo.errors")
    with MongoClient(MemoryEngine()) as client, client.start_session() as session:
        coll = client.retry_test.records
        calls = []
        commits = []

        def lost_reply(active):
            commits.append(active.transaction_number)
            message = "unknown"
            raise pymongo_errors.OperationFailure(
                message, details={"errorLabels": [_UNKNOWN, _TRANSIENT]}
            )

        def write(active):
            calls.append(active.transaction_number)
            coll.insert_one({"_id": 1}, session=active)
            active.register_transaction_hooks("lost reply", commit=lost_reply)

        with pytest.raises(pymongo_errors.OperationFailure, match="unknown"):
            session.with_transaction(write)
        assert calls == [1]
        assert commits == [1, 1, 1]
        assert list(coll.find()) == [{"_id": 1}]


@pytest.mark.parametrize("engine", [MemoryEngine, SQLiteEngine])
def test_database_explain_reports_command_error_without_aborting_writes(engine):
    with MongoClient(engine()) as client, client.start_session() as session:
        coll = client.db.docs
        session.start_transaction()
        coll.insert_one({"_id": 1}, session=session)
        error = coll.database.command(
            {"explain": {"find": "docs"}}, check=False, session=session
        )
        assert (error["ok"], error["code"], error["codeName"]) == (
            0, 263, "OperationNotSupportedInTransaction",
        )
        session.commit_transaction()
        assert coll.find_one(1) == {"_id": 1}
