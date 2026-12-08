import asyncio

import pytest

from mongoeco import MongoClient
from mongoeco.engines import MemoryEngine, SQLiteEngine
from mongoeco.errors import ConnectionFailure, OperationFailure, unsupported_capability
from mongoeco.wire import AsyncMongoEcoProxyServer


DUPLICATE_KEY = 11000
WRITE_CONCERN_FAILED = 64


def configure(db, command, **options):
    return db.command(
        {
            "configureFailPoint": "failCommand",
            "mode": {"times": 1},
            "data": {
                "failCommands": [command],
                "mongoecoPhase": "afterWrite",
                **options,
            },
        }
    )


@pytest.mark.parametrize("engine", [MemoryEngine, SQLiteEngine])
def test_lost_reply_and_idempotent_application_retry(engine):
    sdk = pytest.importorskip("pymongo")

    def exercise(uri):
        with (
            sdk.MongoClient(uri, retryWrites=False) as client,
            sdk.MongoClient(uri) as observer,
        ):
            items = client.example.items
            items.insert_one({"_id": 1, "n": 0})
            configured = configure(
                client.admin,
                "findAndModify",
                closeConnection=True,
                namespace="example.items",
            )
            assert configured["data"]["mongoecoPhase"] == "afterWrite"
            client.example.other.find_one_and_update({"_id": 1}, {"$inc": {"n": 1}})
            selector = {"_id": 1, "applied": {"$ne": "attempt-1"}}
            modifier = {"$inc": {"n": 1}, "$addToSet": {"applied": "attempt-1"}}
            with pytest.raises(sdk.errors.AutoReconnect):
                items.find_one_and_update(selector, modifier)
            assert observer.example.items.find_one(1) == {
                "_id": 1,
                "n": 1,
                "applied": ["attempt-1"],
            }
            assert items.find_one_and_update(selector, modifier) is None
            assert items.find_one(1)["n"] == 1

            configure(
                client.admin,
                "update",
                writeConcernError={
                    "code": 64,
                    "errmsg": "timeout",
                    "errInfo": {"wtimeout": True},
                },
            )
            with pytest.raises(sdk.errors.WTimeoutError) as timeout:
                items.update_one({"_id": 1}, {"$inc": {"n": 1}})
            assert timeout.value.code == WRITE_CONCERN_FAILED
            assert observer.example.items.find_one(1) == {
                "_id": 1,
                "n": 2,
                "applied": ["attempt-1"],
            }

            with pytest.raises(sdk.errors.OperationFailure) as caught:
                client.example.command({"find": "items", "showRecordId": True})
            reason = unsupported_capability(caught.value)
            assert (reason.option, reason.engine, reason.dialect) == (
                "showRecordId",
                "memory" if engine is MemoryEngine else "sqlite",
                "9.0",
            )

    async def run():
        async with AsyncMongoEcoProxyServer(
            engine=engine(), mongodb_dialect="9.0", diagnostic_capacity=250
        ) as server:
            await asyncio.to_thread(exercise, server.address.uri)
            drops = [
                event
                for event in server.diagnostics["events"]
                if event.get("reason") == "failpoint_after_write"
            ]
            assert len(drops) == 1
            assert drops[0]["event"] == "connection_closed"

    asyncio.run(run())


def test_after_write_preserves_errors_and_unacknowledged_commands():
    with MongoClient() as client:
        db = client.example
        spec = {"insert": "items", "documents": [{"_id": 1}]}
        db.command(spec)
        configure(db, "insert", closeConnection=True)
        assert db.command(spec)["writeErrors"][0]["code"] == DUPLICATE_KEY
        assert db.command(
            {"insert": "items", "documents": [{"_id": 2}], "writeConcern": {"w": 0}}
        )["ok"]
        with pytest.raises(ConnectionFailure):
            db.command({"insert": "items", "documents": [{"_id": 3}]})
        assert sorted(row["_id"] for row in db.items.find({})) == [1, 2, 3]
        configure(db, "delete", writeConcernError={"code": 64}, errorLabels=["demo"])
        result = db.command(
            {"delete": "items", "deletes": [{"q": {"_id": 3}, "limit": 1}]}
        )
        assert (
            result["n"],
            result["writeConcernError"]["code"],
            result["errorLabels"],
        ) == (1, 64, ["demo"])
        assert sorted(row["_id"] for row in db.items.find({})) == [1, 2]


@pytest.mark.parametrize(
    ["cmd", "options"],
    [
        ("find", {"closeConnection": True}),
        ("update", {}),
        ("insert", {"closeConnection": True, "writeConcernError": {}}),
        ("delete", {"closeConnection": True, "errorCode": 50}),
        ("update", {"mongoecoPhase": "typo"}),
    ],
)
def test_invalid_after_write_configuration(cmd, options):
    with MongoClient() as client, pytest.raises((TypeError, OperationFailure)):
        configure(client.admin, cmd, **options)


@pytest.mark.parametrize("engine", [MemoryEngine, SQLiteEngine])
def test_transaction_statements_leave_after_write_available_for_committed_write(engine):
    with MongoClient(engine()) as client:
        db = client.example
        db.items.insert_one({"_id": 0})
        configure(db, "insert", closeConnection=True)
        with client.start_session() as session:
            session.start_transaction()
            db.command({"insert": "items", "documents": [{"_id": 1}]}, session=session)
            session.abort_transaction()
        assert db.items.find_one({"_id": 1}) is None
        with pytest.raises(ConnectionFailure):
            db.command({"insert": "items", "documents": [{"_id": 2}]})
        assert db.items.find_one({"_id": 2}) == {"_id": 2}


def test_lost_reply_survives_sqlite_reopen_in_dotted_collection(tmp_path):
    path = str(tmp_path / "writes.sqlite")
    with MongoClient(SQLiteEngine(path)) as client:
        db = client.example
        configure(
            client.admin,
            "insert",
            namespace="example.customer.items",
            closeConnection=True,
        )
        client.other.command({"insert": "customer.items", "documents": [{"_id": 0}]})
        with pytest.raises(ConnectionFailure):
            db.command({"insert": "customer.items", "documents": [{"_id": 1}]})
    with MongoClient(SQLiteEngine(path)) as reopened:
        assert reopened.example["customer.items"].find_one({"_id": 1}) == {"_id": 1}
        assert reopened.other["customer.items"].find_one({"_id": 0}) == {"_id": 0}
