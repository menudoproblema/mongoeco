"""A server duplicate aborts the transaction even when the client catches it."""

import pytest

from mongoeco import AsyncMongoClient, MongoClient
from mongoeco.engines import MemoryEngine, SQLiteEngine
from mongoeco.errors import BulkWriteError, DuplicateKeyError, OperationFailure


_NO_SUCH_TRANSACTION = 251
_DUPLICATE_KEY = 11000


@pytest.mark.parametrize("engine", [MemoryEngine, SQLiteEngine])
@pytest.mark.parametrize(
    "route", ["single", "ordered", "unordered", "command", "update", "findmodify"]
)
def test_duplicate_aborts_all_staged_writes(engine, route):
    with MongoClient(engine()) as client:
        coll = client.abort_test.docs
        coll.create_index("v", unique=True)
        seed = {"_id": 0, "v": 0}
        coll.insert_one(seed)
        stream = coll.watch(max_await_time_ms=1)
        try:
            with client.start_session() as session:
                session.start_transaction()
                coll.insert_one({"_id": 1, "v": 1}, session=session)
                docs = [{"_id": 2, "v": 2}, {"_id": 3, "v": 0}, {"_id": 4, "v": 4}]
                if route == "command":
                    result = client.abort_test.command(
                        {"insert": "docs", "documents": docs, "ordered": False},
                        session=session,
                    )
                    assert result["n"] == 1
                    errors = result["writeErrors"]
                elif route in {"ordered", "unordered"}:
                    with pytest.raises(BulkWriteError) as caught:
                        coll.insert_many(
                            docs, ordered=route == "ordered", session=session
                        )
                    assert caught.value.details["nInserted"] == 1
                    errors = caught.value.details["writeErrors"]
                else:
                    operations = {
                        "single": lambda: coll.insert_one(docs[1], session=session),
                        "update": lambda: coll.update_one(
                            {"_id": 1}, {"$set": {"v": 0}}, session=session
                        ),
                        "findmodify": lambda: coll.find_one_and_update(
                            {"_id": 1}, {"$set": {"v": 0}}, session=session
                        ),
                    }
                    with pytest.raises(DuplicateKeyError) as caught:
                        operations[route]()
                    assert caught.value.code == _DUPLICATE_KEY
                if route in {"command", "ordered", "unordered"}:
                    assert [(e["index"], e["code"]) for e in errors] == [(1, 11000)]
                assert session.in_transaction
                for operation in (
                    lambda: coll.insert_one({"_id": 5, "v": 5}, session=session),
                    lambda: coll.find_one({"_id": 0}, session=session),
                    session.commit_transaction,
                ):
                    with pytest.raises(OperationFailure) as rejected:
                        operation()
                    assert rejected.value.code == _NO_SUCH_TRANSACTION
                    assert rejected.value.details["codeName"] == "NoSuchTransaction"
                    assert rejected.value.details["errorLabels"] == [
                        "TransientTransactionError"
                    ]
                assert not session.in_transaction
                assert list(coll.find()) == [seed]
                assert stream.try_next() is None

                session.start_transaction()
                coll.insert_one({"_id": 1, "v": 1}, session=session)
                session.commit_transaction()
                assert stream.try_next()["documentKey"] == {"_id": 1}
                assert stream.try_next() is None
        finally:
            stream.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("engine", [MemoryEngine, SQLiteEngine])
async def test_async_duplicate_id_releases_transaction_before_explicit_abort(engine):
    async with AsyncMongoClient(engine()) as client:
        coll = client.abort_test.docs
        await coll.insert_one({"_id": 0})
        with client.start_session() as session:
            session.start_transaction()
            await coll.insert_one({"_id": 1}, session=session)
            with pytest.raises(DuplicateKeyError):
                await coll.insert_one({"_id": 0}, session=session)
            # A different writer can now use a key staged by the failed transaction.
            await coll.insert_one({"_id": 1})
            session.abort_transaction()
            session.start_transaction()
            assert [
                doc["_id"] async for doc in coll.find(session=session).sort("_id")
            ] == [0, 1]
            session.commit_transaction()
