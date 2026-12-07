"""Write attempts against an obsolete WAL snapshot abort the transaction."""

import asyncio
import sqlite3
import threading

import pytest

from mongoeco import AsyncMongoClient, MongoClient
from mongoeco.engines import SQLiteEngine
from mongoeco.engines._sqlite_session_runtime import SQLiteWriterPendingError
from mongoeco.errors import OperationFailure
from mongoeco.session import ClientSession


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


@pytest.mark.parametrize("commit", [False, True])
def test_one_client_keeps_file_transactions_and_catalogs_isolated(tmp_path, commit):
    with (
        MongoClient(SQLiteEngine(str(tmp_path / "views.db"))) as client,
        client.start_session() as writer,
        client.start_session() as reader,
    ):
        coll = client.txn.docs
        coll.insert_one({"_id": 0, "v": 0})
        writer.start_transaction()
        coll.insert_one({"_id": 1, "v": 1}, session=writer)
        catalog = client.txn.new_catalog
        catalog.create_index("v", unique=True, session=writer)
        reader.start_transaction()

        def view(session=None):
            return (
                [doc["_id"] for doc in coll.find(session=session).sort("_id", 1)],
                {idx["name"] for idx in catalog.list_indexes(session=session)},
            )

        initial = ([0], set())
        staged = ([0, 1], {"_id_", "v_1"})
        assert view(writer) == staged
        assert view() == view(reader) == initial
        if commit:
            writer.commit_transaction()
        else:
            writer.abort_transaction()
        assert view(reader) == initial
        assert view() == (staged if commit else initial)
        reader.commit_transaction()
        assert view(reader) == view()


def test_same_client_write_after_read_preserves_snapshot_and_reports_conflict(tmp_path):
    with (
        MongoClient(SQLiteEngine(str(tmp_path / "shared.db"))) as client,
        client.start_session() as session,
    ):
        coll = client.txn.docs
        coll.insert_one({"_id": 0, "n": 0})
        session.start_transaction()
        assert coll.find_one(0, session=session)["n"] == 0
        coll.update_one({"_id": 0}, {"$inc": {"n": 1}})
        assert coll.find_one(0, session=session)["n"] == 0
        with pytest.raises(OperationFailure) as conflict:
            coll.update_one({"_id": 0}, {"$inc": {"n": 1}}, session=session)
        assert conflict.value.code == _WRITE_CONFLICT
        assert conflict.value.has_error_label("TransientTransactionError")
        assert coll.find_one(0)["n"] == 1


@pytest.mark.parametrize("second_id", [0, 1], ids=["same-row", "different-row"])
def test_competing_file_transaction_aborts_without_leaking_its_write_or_lock(
    tmp_path, second_id
):
    with (
        MongoClient(SQLiteEngine(str(tmp_path / "writers.db"))) as client,
        client.start_session() as first,
        client.start_session() as second,
    ):
        coll = client.txn.docs
        coll.insert_many([{"_id": 0, "n": 0}, {"_id": 1, "n": 0}])
        first.start_transaction()
        second.start_transaction()
        coll.update_one({"_id": 0}, {"$inc": {"n": 1}}, session=first)
        with pytest.raises(OperationFailure) as conflict:
            coll.update_one({"_id": second_id}, {"$inc": {"n": 4}}, session=second)
        assert conflict.value.code == _WRITE_CONFLICT
        assert conflict.value.has_error_label("TransientTransactionError")
        with pytest.raises(OperationFailure) as aborted:
            second.commit_transaction()
        assert aborted.value.code == _NO_SUCH_TRANSACTION
        first.commit_transaction()
        second.start_transaction()
        coll.update_one({"_id": second_id}, {"$inc": {"n": 2}}, session=second)
        second.commit_transaction()
        assert [doc["n"] for doc in coll.find().sort("_id", 1)] == (
            [3, 0] if second_id == 0 else [1, 2]
        )


@pytest.mark.asyncio
async def test_last_disconnect_releases_every_file_transaction(tmp_path):
    path = str(tmp_path / "release.db")
    engine = SQLiteEngine(path)
    await engine.connect()
    writer, reader = ClientSession(), ClientSession()
    try:
        for session in (writer, reader):
            engine.create_session_state(session)
            session.start_transaction()
        await engine.create_collection("txn", "staged", context=writer)
        assert "staged" in await engine.list_collections("txn", context=writer)
        assert "staged" not in await engine.list_collections("txn", context=reader)
    finally:
        await engine.disconnect()
    with MongoClient(SQLiteEngine(path)) as reopened:
        assert "staged" not in reopened.txn.list_collection_names()
        reopened.txn.staged.insert_one({"_id": 0})
        assert reopened.txn.staged.find_one(0) == {"_id": 0}


@pytest.mark.asyncio
@pytest.mark.parametrize("commit", [True, False])
async def test_file_writer_wait_allows_the_owner_to_finish(
    tmp_path, monkeypatch, commit
):
    engine = SQLiteEngine(str(tmp_path / "concurrent.db"))
    async with AsyncMongoClient(engine) as client:
        coll = client.txn.docs
        await coll.insert_many([{"_id": i, "v": 0} for i in [0, 1]])
        session = client.start_session()
        session.start_transaction()
        await coll.update_one({"_id": 0}, {"$inc": {"v": 1}}, session=session)
        started = threading.Event()
        write = engine._update_with_operation_sync

        def concurrent_write(*args, **kwargs):
            with engine._lock:
                started.set()
                return write(*args, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(engine, "_update_with_operation_sync", concurrent_write)
            other = asyncio.create_task(coll.update_one({"_id": 1}, {"$inc": {"v": 1}}))
            try:
                assert await asyncio.to_thread(started.wait, 5)
                await asyncio.to_thread(
                    session.commit_transaction if commit else session.abort_transaction
                )
                assert (await other).modified_count == 1
            finally:
                session.close()
                await asyncio.gather(other, return_exceptions=True)
        assert await coll.find().sort("_id", 1).to_list() == [
            {"_id": 0, "v": int(commit)}, {"_id": 1, "v": 1}
        ]


@pytest.mark.asyncio
async def test_cancelled_writer_wait_releases_the_only_worker(tmp_path, monkeypatch):
    engine = SQLiteEngine(str(tmp_path / "cancel.db"), executor_workers=1)
    async with AsyncMongoClient(engine) as client:
        coll = client.txn.docs
        await coll.insert_one({"_id": 0, "v": 0})
        session = client.start_session()
        session.start_transaction()
        await coll.update_one({"_id": 0}, {"$inc": {"v": 1}}, session=session)
        started = threading.Event()
        write = engine._update_with_operation_sync

        def observe(*args, **kwargs):
            with engine._lock:
                started.set()
                return write(*args, **kwargs)

        try:
            with monkeypatch.context() as patch:
                patch.setattr(engine, "_update_with_operation_sync", observe)
                pending = asyncio.create_task(
                    coll.update_one({"_id": 0}, {"$set": {"v": 99}})
                )
                assert await asyncio.to_thread(started.wait, 5)
                await asyncio.wait_for(
                    coll.insert_one({"_id": 1}, session=session), timeout=2
                )
                pending.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await pending
            session.commit_transaction()
            assert await coll.find().sort("_id", 1).to_list() == [
                {"_id": 0, "v": 1}, {"_id": 1}
            ]
        finally:
            session.close()


def test_writer_wait_honors_the_connection_timeout_without_aborting_owner(tmp_path):
    engine = SQLiteEngine(str(tmp_path / "timeout.db"))
    with MongoClient(engine) as client, client.start_session() as session:
        coll = client.txn.docs
        coll.insert_one({"_id": 0})
        session.start_transaction()
        coll.insert_one({"_id": 1}, session=session)
        engine._connection.execute("PRAGMA busy_timeout = 0")
        with pytest.raises(OperationFailure) as waiting:
            coll.insert_one({"_id": 2})
        assert waiting.value.code == _WRITE_CONFLICT
        assert not waiting.value.has_error_label("TransientTransactionError")
        session.commit_transaction()
        assert list(coll.find().sort("_id", 1)) == [{"_id": 0}, {"_id": 1}]


def test_failed_begin_closes_dedicated_connection_and_allows_next_transaction(
    tmp_path, monkeypatch
):
    engine = SQLiteEngine(str(tmp_path / "begin.db"))
    with MongoClient(engine) as client:
        coll = client.txn.docs
        coll.insert_one({"_id": 0})
        opened = []
        create = engine._create_sqlite_connection

        def reject_begin():
            connection = create()
            opened.append(connection)

            def authorize(action, name, *_args):
                if action == sqlite3.SQLITE_TRANSACTION and name == "BEGIN":
                    return sqlite3.SQLITE_DENY
                return sqlite3.SQLITE_OK

            connection.set_authorizer(authorize)
            return connection

        with client.start_session() as session, monkeypatch.context() as patch:
            patch.setattr(engine, "_create_sqlite_connection", reject_begin)
            with pytest.raises(sqlite3.DatabaseError, match="authorized"):
                session.start_transaction()
        (failed,) = opened
        with pytest.raises(sqlite3.ProgrammingError, match="closed"):
            failed.execute("SELECT 1")
        with client.start_session() as retry:
            retry.start_transaction()
            coll.insert_one({"_id": 1}, session=retry)
            retry.commit_transaction()
        assert list(coll.find().sort("_id", 1)) == [{"_id": 0}, {"_id": 1}]


@pytest.mark.asyncio
async def test_no_change_writer_can_abort_while_a_peer_is_waiting(
    tmp_path, monkeypatch
):
    path = str(tmp_path / "zero-changes.db")
    engine = SQLiteEngine(path)
    async with AsyncMongoClient(engine) as client:
        coll = client.db.docs
        await coll.insert_one({"_id": 0})
        engine._connection.execute("PRAGMA busy_timeout=350")
        session = client.start_session()
        try:
            session.start_transaction()
            await engine.insert_documents("db", "docs", [{"_id": 0}], context=session)
            txn = engine._session_runtime._transactions[session.session_id]
            assert txn.connection.total_changes == 0
            started = threading.Event()
            insert = engine._insert_documents_sync

            def observe_wait(*args, **kwargs):
                with engine._lock:
                    started.set()
                    return insert(*args, **kwargs)

            monkeypatch.setattr(engine, "_insert_documents_sync", observe_wait)
            peer = asyncio.create_task(coll.insert_many([{"_id": 1}]))
            try:
                assert await asyncio.to_thread(started.wait, 2)
                session.abort_transaction()
                assert (await asyncio.wait_for(peer, 2)).inserted_ids == [1]
            finally:
                await asyncio.gather(peer, return_exceptions=True)
        finally:
            session.close()
    with MongoClient(SQLiteEngine(path)) as reopened:
        assert sorted(doc["_id"] for doc in reopened.db.docs.find()) == [0, 1]


@pytest.mark.asyncio
async def test_external_writer_can_release_while_noop_session_remains_open(
    tmp_path, monkeypatch
):
    path = str(tmp_path / "external-writer.db")
    engine = SQLiteEngine(path)
    async with AsyncMongoClient(engine) as client:
        coll = client.db.docs
        await coll.insert_one({"_id": 0})
        with client.start_session() as session:
            session.start_transaction()
            result = await coll.update_one(
                {"_id": 0}, {"$set": {"_id": 0}}, session=session
            )
            assert result.modified_count == 0
            pending = threading.Event()
            admit = engine._session_runtime.connection_for_write

            def observe_wait(context):
                try:
                    return admit(context)
                except SQLiteWriterPendingError:
                    pending.set()
                    raise

            monkeypatch.setattr(
                engine._session_runtime, "connection_for_write", observe_wait
            )
            external = sqlite3.connect(path)
            try:
                external.execute("BEGIN IMMEDIATE")
                peer = asyncio.create_task(coll.insert_one({"_id": 1}))
                try:
                    assert await asyncio.to_thread(pending.wait, 2)
                finally:
                    external.rollback()
                assert (await asyncio.wait_for(peer, 2)).inserted_id == 1
            finally:
                external.close()
            assert await coll.find_one(1, session=session) is None
            session.commit_transaction()
            assert await coll.distinct("_id") == [0, 1]
