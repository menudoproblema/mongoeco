"""Client option views retain a common sequence and independent watcher lifetimes."""

import asyncio

import pytest

from mongoeco import AsyncMongoClient, MongoClient
from mongoeco.engines import MemoryEngine, SQLiteEngine
from mongoeco.errors import OperationFailure


@pytest.mark.parametrize("engine_cls", [MemoryEngine, SQLiteEngine])
@pytest.mark.parametrize("durable", [False, True])
def test_parent_and_options_view_observe_each_others_commits(
    engine_cls, durable, tmp_path
):
    engine = (
        engine_cls() if engine_cls is MemoryEngine else engine_cls(str(tmp_path / "db"))
    )
    journal = str(tmp_path / "journal") if durable else None
    with MongoClient(engine, change_stream_journal_path=journal) as parent:
        parent.test.docs.insert_one({"_id": 0})
        with (
            parent.with_options() as child,
            parent.test.docs.watch(max_await_time_ms=1) as first,
            child.test.docs.watch(max_await_time_ms=1) as second,
        ):
            parent.test.docs.insert_one({"_id": 1})
            child.test.docs.insert_one({"_id": 2})
            for stream in (first, second):
                assert [stream.try_next()["documentKey"]["_id"] for _ in range(2)] == [
                    1,
                    2,
                ]
            checkpoint = first.resume_token
        with parent.test.docs.watch(
            resume_after=checkpoint, max_await_time_ms=1
        ) as last:
            parent.test.docs.insert_one({"_id": 3})
            assert last.try_next()["documentKey"] == {"_id": 3}
    if durable:
        with (
            MongoClient(engine, change_stream_journal_path=journal) as reopened,
            reopened.test.docs.watch(
                resume_after=checkpoint, max_await_time_ms=1
            ) as replay,
        ):
            assert replay.try_next()["documentKey"] == {"_id": 3}
            assert replay.try_next() is None


@pytest.mark.asyncio
@pytest.mark.parametrize("engine_cls", [MemoryEngine, SQLiteEngine])
async def test_only_options_view_has_watcher_when_parent_publishes(engine_cls):
    async with AsyncMongoClient(engine_cls()) as parent:
        await parent.test.docs.insert_one({"_id": 0})
        async with (
            parent.with_options() as child,
            child.test.docs.watch(max_await_time_ms=1) as changed,
        ):
            await parent.test.docs.insert_one({"_id": 1})
            assert (await changed.try_next())["documentKey"] == {"_id": 1}
            await parent.close()
            await child.test.docs.insert_one({"_id": 2})
            assert (await changed.try_next())["documentKey"] == {"_id": 2}
            assert await changed.try_next() is None


def test_lazy_option_view_starts_after_volatile_engine_was_released():
    with MongoClient(MemoryEngine()) as original:
        original.test.docs.insert_one({"_id": 0})
        view = original.with_options()
    with view, view.test.docs.watch(max_await_time_ms=1) as stream:
        assert view.test.docs.find_one(0) is None
        view.test.docs.insert_one({"_id": 1})
        assert stream.try_next()["documentKey"] == {"_id": 1}
        assert stream.try_next() is None


@pytest.mark.asyncio
@pytest.mark.parametrize("engine_cls", [MemoryEngine, SQLiteEngine])
async def test_closing_one_view_releases_its_pending_read(engine_cls):
    async with AsyncMongoClient(engine_cls()) as parent, parent.with_options() as child:
        await parent.test.docs.insert_one({"_id": 0})
        async with parent.test.docs.watch() as first, child.test.docs.watch() as second:
            async with asyncio.timeout(5):
                parent_read = asyncio.create_task(first.next())
                child_read = asyncio.create_task(second.next())
                # Wait until both reads have registered with the real shared hub.
                pending_reads = (parent_read, child_read)
                while len(parent._change_hub._async_waiters) < len(pending_reads):  # noqa: ASYNC110
                    await asyncio.sleep(0)
                await parent.close()
                with pytest.raises(OperationFailure, match="hub is closed"):
                    await parent_read
                assert not child_read.done()
                await child.test.docs.insert_one({"_id": 1})
                assert (await child_read)["documentKey"] == {"_id": 1}
