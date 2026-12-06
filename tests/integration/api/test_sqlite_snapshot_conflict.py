"""Write attempts against an obsolete WAL snapshot abort the transaction."""

import pytest

from mongoeco import AsyncMongoClient, MongoClient
from mongoeco.engines import SQLiteEngine
from mongoeco.errors import OperationFailure


_WRITE_CONFLICT = 112
_NO_SUCH_TRANSACTION = 251


@pytest.mark.parametrize("operation", ["update_one", "replace_one", "delete_one"])
def test_stale_file_snapshot_aborts_before_commit(tmp_path, operation):
    path = str(tmp_path / "conflict.db")
    journal = str(tmp_path / "events")
    with (
        MongoClient(SQLiteEngine(path), change_stream_journal_path=journal) as first,
        MongoClient(SQLiteEngine(path), change_stream_journal_path=journal) as second,
        first.start_session() as session,
    ):
        coll = first.txn.docs
        coll.create_index("v", unique=True)
        coll.insert_one({"_id": 0, "v": 0})
        with coll.watch(max_await_time_ms=1) as stream:
            session.start_transaction()
            assert coll.find_one(0, session=session)["v"] == 0
            second.txn.docs.update_one({"_id": 0}, {"$inc": {"v": 1}})
            args = {
                "update_one": ({"$inc": {"v": 1}},),
                "replace_one": ({"_id": 0, "v": 2},),
                "delete_one": (),
            }
            with pytest.raises(OperationFailure) as conflict:
                getattr(coll, operation)({"_id": 0}, *args[operation], session=session)
            assert conflict.value.code == _WRITE_CONFLICT
            assert conflict.value.has_error_label("TransientTransactionError")
            with pytest.raises(OperationFailure) as aborted:
                coll.insert_one({"_id": 1}, session=session)
            assert aborted.value.code == _NO_SUCH_TRANSACTION
            with pytest.raises(OperationFailure) as commit:
                session.commit_transaction()
            assert commit.value.code == _NO_SUCH_TRANSACTION
            assert list(coll.find({"v": 1}, hint="v_1")) == [{"_id": 0, "v": 1}]
            assert coll.count_documents({}) == 1
            assert stream.try_next()["documentKey"] == {"_id": 0}
            assert stream.try_next() is None


@pytest.mark.asyncio
async def test_async_retry_observes_committed_value_in_new_snapshot(tmp_path):
    path = str(tmp_path / "retry.db")
    async with (
        AsyncMongoClient(SQLiteEngine(path)) as first,
        AsyncMongoClient(SQLiteEngine(path)) as second,
    ):
        coll = first.txn.docs
        await coll.insert_one({"_id": 0, "v": 0})
        observed = []

        async def increment(session):
            document = await coll.find_one(0, session=session)
            observed.append(document["v"])
            if len(observed) == 1:
                await second.txn.docs.update_one({"_id": 0}, {"$inc": {"v": 1}})
            await coll.update_one({"_id": 0}, {"$inc": {"v": 1}}, session=session)

        await first.with_transaction(increment)
        assert observed == [0, 1]
        assert await coll.find_one(0) == {"_id": 0, "v": 2}
