import asyncio

import pytest

from mongoeco import MongoClient
from mongoeco.engines import MemoryEngine, SQLiteEngine
from mongoeco.wire import AsyncMongoEcoProxyServer


def configure(db, **options):
    return db.command(
        {
            "configureFailPoint": "failCommand",
            "mode": {"times": 2},
            "data": {
                "failCommands": ["commitTransaction"],
                "mongoecoPhase": "afterCommit",
                "closeConnection": True,
                **options,
            },
        }
    )


def exercise_commit_retry(uri):
    sdk = pytest.importorskip("pymongo")

    class Commits(sdk.monitoring.CommandListener):
        def __init__(self, observer):
            self.observer = observer
            self.attempts = []
            self.replies = []
            self.visible_on_retry = []

        def started(self, event):
            if event.command_name == "commitTransaction":
                key = (event.command["lsid"], event.command["txnNumber"])
                if self.attempts and self.attempts[-1] == key:
                    self.visible_on_retry.append(self.observer.find_one(1)["n"])
                self.attempts.append(key)

        def succeeded(self, event):
            if event.command_name == "commitTransaction":
                self.replies.append("ok")

        def failed(self, event):
            if event.command_name == "commitTransaction":
                self.replies.append("lost")

    with sdk.MongoClient(uri) as reader:
        listener = Commits(reader.example.items)
        with sdk.MongoClient(uri, event_listeners=[listener]) as client:
            items = client.example.items
            items.insert_one({"_id": 1, "n": 0})
            configured = configure(client.admin)
            assert configured["data"]["mongoecoPhase"] == "afterCommit"
            callbacks = []

            def increment(session):
                callbacks.append(session.session_id)
                items.update_one({"_id": 1}, {"$inc": {"n": 1}}, session=session)
                return "committed"

            with client.start_session() as session, sdk.timeout(15):
                session.start_transaction()
                items.delete_one({"_id": 1}, session=session)
                session.abort_transaction()
                for expected in (1, 2, 3):
                    assert session.with_transaction(increment) == "committed"
                    assert len(callbacks) == expected
                    expected_doc = {"_id": 1, "n": expected}
                    assert reader.example.items.find_one(1) == expected_doc
            first, retry1, second, retry2, third = listener.attempts
            assert first == retry1
            assert second == retry2
            assert first[0] == second[0] == third[0]
            assert first[1] < second[1] < third[1]
            assert listener.visible_on_retry == [1, 2]
            assert listener.replies == ["lost", "ok", "lost", "ok", "ok"]


@pytest.mark.parametrize("engine", [MemoryEngine, SQLiteEngine])
def test_after_commit_retries_only_the_commit(engine, tmp_path):
    path = str(tmp_path / "transactions.sqlite")

    async def run():
        backend = SQLiteEngine(path) if engine is SQLiteEngine else engine()
        async with AsyncMongoEcoProxyServer(
            engine=backend, diagnostic_capacity=250
        ) as server:
            await asyncio.to_thread(exercise_commit_retry, server.address.uri)
            drops = [
                event["event"]
                for event in server.diagnostics["events"]
                if event.get("reason") == "failpoint_after_commit"
            ]
            assert drops == ["connection_closed", "connection_closed"]

    asyncio.run(run())
    if engine is SQLiteEngine:
        with MongoClient(SQLiteEngine(path)) as reopened:
            assert reopened.example.items.find_one(1) == {"_id": 1, "n": 3}


@pytest.mark.parametrize(
    "options",
    [
        {"failCommands": ["commitTransaction", "insert"]},
        {"failCommands": ["abortTransaction"]},
        {"closeConnection": False},
        {"namespace": "example.items"},
        {"errorLabels": ["UnknownTransactionCommitResult"]},
        {"writeConcernError": {"code": 64}},
        {"errorCode": 50},
    ],
)
def test_invalid_after_commit_configuration(options):
    with MongoClient() as client, pytest.raises(TypeError, match="afterCommit"):
        configure(client.admin, **options)
