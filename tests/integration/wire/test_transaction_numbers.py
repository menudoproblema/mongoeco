"""Transaction numbers select one server transaction and its terminal outcome."""

import asyncio

from pathlib import Path

import pytest

from mongoeco.core.bson_scalars import BsonInt64
from mongoeco.engines import MemoryEngine, SQLiteEngine
from mongoeco.wire import AsyncMongoEcoProxyServer
from mongoeco.wire.connections import WireConnectionContext

from tests.differential._real_parity_base import _decode_capture
from tests.differential.transaction_failure_cases import transaction_failure_states
from tests.differential.transaction_statement_cases import transaction_statement_effects


pymongo = pytest.importorskip("pymongo")
Int64 = pytest.importorskip("bson").Int64


def _check_error(call, code, name, *, transient=False):
    with pytest.raises(pymongo.errors.OperationFailure) as caught:
        call()
    assert caught.value.code == code
    assert caught.value.details["codeName"] == name
    assert caught.value.has_error_label("TransientTransactionError") is transient


@pytest.mark.asyncio
@pytest.mark.parametrize("engine", [MemoryEngine, SQLiteEngine])
async def test_sdk_commands_select_numbered_transaction_and_replay_commit(engine):
    async with AsyncMongoEcoProxyServer(engine=engine()) as proxy:

        def exercise():
            with (
                pymongo.MongoClient(proxy.address.uri) as client,
                client.start_session() as session,
            ):
                coll = client.txn.docs
                coll.insert_one({"_id": 0})

                def command(body, number, *, start=False):
                    db = (
                        client.admin
                        if next(iter(body)) in {"commitTransaction", "abortTransaction"}
                        else coll.database
                    )
                    fields = {"txnNumber": Int64(number), "autocommit": False}
                    if start:
                        fields["startTransaction"] = True
                    return db.command(body | fields, session=session)

                commit = {"commitTransaction": 1}
                abort = {"abortTransaction": 1}
                find = {"find": "docs", "filter": {}}
                _check_error(
                    lambda: command(find, 0), 251, "NoSuchTransaction", transient=True
                )
                command({"insert": "docs", "documents": [{"_id": 1}]}, 5, start=True)
                _check_error(lambda: command(commit, 4), 225, "TransactionTooOld")
                _check_error(
                    lambda: command(abort, 6), 251, "NoSuchTransaction", transient=True
                )
                _check_error(
                    lambda: command(find, 5, start=True),
                    117,
                    "ConflictingOperationInProgress",
                )
                assert {r["_id"] for r in command(find, 5)["cursor"]["firstBatch"]} == {
                    0,
                    1,
                }
                command({"insert": "docs", "documents": [{"_id": 2}]}, 6, start=True)
                _check_error(lambda: command(commit, 5), 225, "TransactionTooOld")
                command(commit, 6)
                command(commit, 6)
                _check_error(lambda: command(find, 6), 256, "TransactionCommitted")
                _check_error(lambda: command(abort, 6), 256, "TransactionCommitted")
                command({"insert": "docs", "documents": [{"_id": 3}]}, 7, start=True)
                command(abort, 7)
                _check_error(
                    lambda: command(commit, 7), 251, "NoSuchTransaction", transient=True
                )
                _check_error(
                    lambda: command(abort, 7), 251, "NoSuchTransaction", transient=True
                )
                assert [r["_id"] for r in coll.find().sort("_id")] == [0, 2]

        await asyncio.to_thread(exercise)


@pytest.mark.asyncio
async def test_sdk_rejects_malformed_metadata_before_starting_a_transaction():
    async with AsyncMongoEcoProxyServer(engine=MemoryEngine()) as proxy:

        def exercise():
            with (
                pymongo.MongoClient(proxy.address.uri) as client,
                client.start_session() as session,
            ):
                db = client.txn
                db.docs.insert_one({"_id": 0})
                start = {
                    "txnNumber": Int64(1),
                    "autocommit": False,
                    "startTransaction": True,
                }
                for changes, code, name in (
                    ({"txnNumber": 1}, 14, "TypeMismatch"),
                    ({"txnNumber": "1"}, 14, "TypeMismatch"),
                    ({"txnNumber": Int64(-1)}, 72, "InvalidOptions"),
                    ({"txnNumber": None}, 72, "InvalidOptions"),
                    ({"autocommit": True}, 72, "InvalidOptions"),
                    ({"autocommit": 0}, 14, "TypeMismatch"),
                    ({"startTransaction": False}, 72, "InvalidOptions"),
                ):
                    body = {"find": "docs"} | start | changes
                    _check_error(
                        lambda body=body: db.command(body, session=session), code, name
                    )
                db.command(
                    {"insert": "docs", "documents": [{"_id": 1}]} | start,
                    session=session,
                )
                rows = db.command({"find": "docs"}, session=session)["cursor"][
                    "firstBatch"
                ]
                assert rows == [{"_id": 0}]
                _check_error(
                    lambda: client.admin.command(
                        {"commitTransaction": 1}, session=session
                    ),
                    125,
                    "CommandFailed",
                )
                client.admin.command(
                    {"abortTransaction": 1, "txnNumber": Int64(1), "autocommit": False},
                    session=session,
                )
                assert list(db.docs.find()) == [{"_id": 0}]

        await asyncio.to_thread(exercise)


@pytest.mark.asyncio
async def test_new_number_waits_for_previous_command_on_same_session(monkeypatch):
    async with AsyncMongoEcoProxyServer(engine=MemoryEngine()) as proxy:
        await proxy._client.txn.create_collection("docs")
        entered = asyncio.Event()
        release = asyncio.Event()
        dispatch = proxy._executor._handlers.dispatch

        async def hold_first(context):
            if context.command_document.get("comment") == "hold":
                entered.set()
                await release.wait()
            return await dispatch(context)

        monkeypatch.setattr(proxy._executor._handlers, "dispatch", hold_first)
        lsid = {"id": "shared"}
        owner = WireConnectionContext(connection_id=1)
        other = WireConnectionContext(connection_id=2)

        def insert(number, key, connection):
            return proxy._executor.execute_command(
                {
                    "insert": "docs",
                    "documents": [{"_id": key}],
                    "$db": "txn",
                    "lsid": lsid,
                    "txnNumber": BsonInt64(number),
                    "autocommit": False,
                    "startTransaction": True,
                    "comment": key,
                },
                connection=connection,
            )

        first = asyncio.create_task(insert(1, "hold", owner))
        await asyncio.wait_for(entered.wait(), 2)
        second = asyncio.create_task(insert(2, "next", other))
        try:
            # Await a different lsid while the newer command is queued.
            await asyncio.wait_for(
                proxy._executor.execute_command(
                    {
                        "insert": "docs",
                        "documents": [{"_id": "independent"}],
                        "$db": "txn",
                        "lsid": {"id": "other"},
                    },
                    connection=other,
                ),
                2,
            )
            assert not second.done()
        finally:
            release.set()
            await asyncio.gather(first, second)
        await proxy._executor.execute_command(
            {
                "commitTransaction": 1,
                "$db": "admin",
                "lsid": lsid,
                "txnNumber": BsonInt64(2),
                "autocommit": False,
            },
            connection=other,
        )
        docs = await proxy._client.txn.docs.find().sort("_id").to_list()
        assert [doc["_id"] for doc in docs] == ["independent", "next"]


@pytest.mark.asyncio
@pytest.mark.parametrize("engine_cls", [MemoryEngine, SQLiteEngine])
async def test_sdk_getmore_uses_cursor_transaction_and_reports_lost_cursors(engine_cls):
    async with AsyncMongoEcoProxyServer(engine=engine_cls()) as proxy:
        def exercise():
            with (
                pymongo.MongoClient(proxy.address.uri) as client,
                client.start_session() as session,
            ):
                coll = client.txn.docs
                coll.insert_many([{"_id": i} for i in range(5)])

                def send(body):
                    db = client.admin if "commitTransaction" in body else coll.database
                    return db.command(body, session=session)

                def meta(n):
                    return {"txnNumber": Int64(n), "autocommit": False}

                def opened(n=None):
                    find = {"find": "docs", "sort": {"_id": 1}, "batchSize": 1}
                    if n is not None:
                        find |= meta(n) | {"startTransaction": True}
                    return send(find)["cursor"]["id"]

                first = opened(2)
                more = {"getMore": first, "collection": "docs", "batchSize": 1}
                _check_error(lambda: send(more), 50740, "Location50740")
                _check_error(lambda: send(more | meta(1)), 225, "TransactionTooOld")
                _check_error(
                    lambda: send(more | meta(3)), 251, "NoSuchTransaction",
                    transient=True,
                )
                assert send(more | meta(2))["cursor"]["nextBatch"] == [{"_id": 1}]
                commit = {"commitTransaction": 1}
                send(commit | meta(2))
                _check_error(lambda: send(more | meta(2)), 256, "TransactionCommitted")

                for n, cursor_id, code, name in (
                    (4, first, 50741, "Location50741"),
                    (5, opened(), 50739, "Location50739"),
                    (6, Int64(999999), 43, "CursorNotFound"),
                ):
                    opened(n)
                    send({"insert": "docs", "documents": [{"_id": "staged"}]} | meta(n))
                    request = {**more, "getMore": cursor_id} | meta(n)
                    _check_error(lambda req=request: send(req), code, name)
                    _check_error(
                        lambda num=n: send(commit | meta(num)),
                        251, "NoSuchTransaction",
                        transient=True,
                    )
                    assert coll.find_one("staged") is None
                with pytest.raises(pymongo.errors.CursorNotFound):
                    send({**more, "getMore": Int64(999999)})

        await asyncio.to_thread(exercise)


@pytest.mark.asyncio
@pytest.mark.parametrize("engine", [MemoryEngine, SQLiteEngine])
async def test_explain_rejection_leaves_transaction_participation_intact(engine):
    async with AsyncMongoEcoProxyServer(engine=engine()) as proxy:

        def exercise():
            with pymongo.MongoClient(proxy.address.uri) as client:
                coll = client.db.docs
                coll.insert_one({"_id": 0})
                for already_active in (False, True):
                    with client.start_session() as session:
                        session.start_transaction()
                        if already_active:
                            coll.insert_one({"_id": 1}, session=session)
                        _check_error(
                            lambda: coll.database.command(
                                {"explain": {"find": "docs"}}, session=session
                            ),
                            263, "OperationNotSupportedInTransaction",
                        )
                        if already_active:
                            session.commit_transaction()
                        else:
                            _check_error(
                                session.commit_transaction,
                                251, "NoSuchTransaction", transient=True,
                            )
                assert [doc["_id"] for doc in coll.find().sort("_id")] == [0, 1]

        await asyncio.to_thread(exercise)


@pytest.mark.asyncio
@pytest.mark.parametrize("engine", [MemoryEngine, SQLiteEngine])
@pytest.mark.parametrize(
    "observe", [transaction_failure_states, transaction_statement_effects]
)
async def test_statement_errors_match_replica_set_over_wire(engine, observe):
    async with AsyncMongoEcoProxyServer(engine=engine()) as proxy:

        def exercise():
            expected = _decode_capture(
                Path("tests/fixtures/differential_replay_golden.json").read_text()
            )["cases"][observe.__name__]
            with pymongo.MongoClient(proxy.address.uri) as client:
                coll = client.txn.states
                coll.insert_one({"_id": "seed"})
                assert observe(coll) == expected

        await asyncio.to_thread(exercise)
