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


@pytest.mark.parametrize("backend", ["memory", "sqlite-memory", "sqlite-file"])
@pytest.mark.parametrize("route", ["inc", "find_one", "find", "index", "preflight"])
def test_failed_statement_visibility_and_client_preflight(tmp_path, backend, route):
    engine = (
        MemoryEngine()
        if backend == "memory"
        else SQLiteEngine(
            str(tmp_path / "transactions.db")
            if backend == "sqlite-file"
            else ":memory:"
        )
    )
    with MongoClient(engine) as client, client.start_session() as session:
        coll = client.test.docs
        coll.insert_one({"_id": 0, "v": "text"})
        with coll.watch(max_await_time_ms=1) as stream:
            session.start_transaction()
            coll.insert_one({"_id": 1}, session=session)
            if route == "preflight":
                with pytest.raises((ValueError, TypeError)):
                    coll.update_one({}, {}, session=session)
                session.commit_transaction()
                assert stream.try_next()["documentKey"] == {"_id": 1}
            else:
                where = {"v": {"$bogus": 1}}
                # Constructing the cursor leaves the transaction available.
                cursor = coll.find(where, session=session)
                assert coll.find_one(1, session=session) == {"_id": 1}
                action, code = {
                    "find": (lambda: next(cursor), 2),
                    "find_one": (lambda: coll.find_one(where, session=session), 2),
                    "inc": (
                        lambda: coll.update_one(
                            {"_id": 0}, {"$inc": {"v": 1}}, session=session
                        ),
                        14,
                    ),
                    "index": (lambda: coll.create_index("v", session=session), 263),
                }[route]
                with pytest.raises(OperationFailure) as first:
                    action()
                assert first.value.code == code
                for attempt in (
                    lambda: coll.find_one(0, session=session),
                    session.commit_transaction,
                ):
                    with pytest.raises(OperationFailure) as rejected:
                        attempt()
                    assert rejected.value.code == _NO_SUCH_TRANSACTION
                    assert rejected.value.has_error_label("TransientTransactionError")
                assert list(coll.find()) == [{"_id": 0, "v": "text"}]
                assert set(coll.index_information()) == {"_id_"}
            assert stream.try_next() is None
