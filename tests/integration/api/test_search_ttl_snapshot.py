"""Search checks expiration before ranking and collecting metadata."""

import sqlite3

from datetime import UTC, datetime, timedelta

import pytest

from mongoeco import MongoClient, SearchIndexModel
from mongoeco.engines import (
    MemoryEngine,
    SQLiteEngine,
    _sqlite_search_runtime as search,
    sqlite as sqlite_engine,
)


_LIVE_ID = 2
_TEXT = {"index": "by_text", "text": {"path": "title", "query": "blue"}}
_VECTOR = {
    "$vectorSearch": {
        "index": "by_vector",
        "path": "vector",
        "queryVector": [1.0, 0.0],
        "numCandidates": 2,
        "limit": 1,
    }
}


def populate(collection, now):
    collection.insert_many(
        [
            {
                "_id": 1,
                "expires": now + timedelta(hours=1),
                "title": "blue",
                "kind": "old",
                "vector": [1.0, 0.0],
            },
            {
                "_id": 2,
                "expires": now + timedelta(days=2),
                "title": "blue",
                "kind": "live",
                "vector": [0.8, 0.2],
            },
        ]
    )
    collection.create_index("expires", expireAfterSeconds=0)
    collection.create_search_index(
        SearchIndexModel(
            {
                "mappings": {
                    "dynamic": False,
                    "fields": {
                        "title": {"type": "string"},
                        "kind": {"type": "token"},
                    },
                }
            },
            name="by_text",
        )
    )
    collection.create_search_index(
        SearchIndexModel(
            {
                "fields": [
                    {
                        "type": "vector",
                        "path": "vector",
                        "numDimensions": 2,
                        "similarity": "cosine",
                    }
                ]
            },
            name="by_vector",
            type="vectorSearch",
        )
    )


@pytest.mark.parametrize("backend", ["memory", "sqlite"])
@pytest.mark.parametrize("first", ["vector", "text", "collectors"])
def test_expiration_precedes_candidate_selection(backend, first, tmp_path):
    now = [datetime(2025, 1, 1, tzinfo=UTC)]
    engine = (
        MemoryEngine()
        if backend == "memory"
        else SQLiteEngine(str(tmp_path / "ttl.db"))
    )
    with MongoClient(engine, now_factory=lambda: now[0]) as client:
        coll = client.test.items
        populate(coll, now[0])
        text = [{"$search": _TEXT}]
        vector = [_VECTOR]
        meta = [
            {
                "$searchMeta": {
                    **_TEXT,
                    "count": {"type": "total"},
                    "facet": {"type": "token", "path": "kind"},
                }
            }
        ]
        assert [d["_id"] for d in coll.aggregate(vector)] == [1]
        assert [d["_id"] for d in coll.aggregate(text)] == [1, _LIVE_ID]
        with coll.watch(max_await_time_ms=1) as stream:
            now[0] += timedelta(days=1)
            stages = {"vector": vector, "text": text, "collectors": meta}
            for label in dict.fromkeys([first, *stages]):
                (result,) = coll.aggregate(stages[label])
                if label == "collectors":
                    assert result["count"] == {"total": 1, "exact": True}
                    assert result["facet"]["buckets"] == [{"value": "live", "count": 1}]
                else:
                    assert result["_id"] == _LIVE_ID
            assert coll.count_documents({}) == 1
            assert stream.try_next()["documentKey"] == {"_id": 1}
            assert stream.try_next() is None


@pytest.mark.parametrize("end", ["commit", "abort"])
def test_reopened_transaction_reader_preserves_wal_writer(end, tmp_path):
    path = str(tmp_path / "two-connections.db")
    now = [datetime(2025, 1, 1, tzinfo=UTC)]
    with MongoClient(SQLiteEngine(path), now_factory=lambda: now[0]) as client:
        populate(client.test.items, now[0])
    now[0] += timedelta(days=1)
    with (
        MongoClient(SQLiteEngine(path), now_factory=lambda: now[0]) as client,
        MongoClient(SQLiteEngine(path), now_factory=lambda: now[0]) as peer,
        client.start_session() as reader,
        peer.start_session() as writer,
    ):
        coll = client.test.items
        reader.start_transaction()
        # First FTS lookup after reopen must work inside the established snapshot.
        assert [
            d["_id"] for d in coll.aggregate([{"$search": _TEXT}], session=reader)
        ] == [2]
        assert (
            coll.aggregate([{"$search": _TEXT}], session=reader).explain(
                "queryPlanner"
            )["engine_plan"]["details"]["executionStats"]
            is None
        )
        stats = coll.aggregate([{"$search": _TEXT}], session=reader).explain()
        assert (
            stats["engine_plan"]["details"]["executionStats"]["queryMatchedCount"] == 1
        )
        writer.start_transaction()
        peer.test.other.insert_one({"_id": 10}, session=writer)
        assert [d["_id"] for d in coll.find({}, session=reader)] == [2]
        assert [d["_id"] for d in coll.aggregate([_VECTOR], session=reader)] == [2]
        writer.commit_transaction()
        assert client.test.other.find_one(10, session=reader) is None
        if end == "commit":
            reader.commit_transaction()
        else:
            reader.abort_transaction()
        assert client.test.other.find_one(10) == {"_id": 10}
        with sqlite3.connect(path, timeout=0) as writer_probe:
            writer_probe.execute("BEGIN IMMEDIATE")
            writer_probe.rollback()


@pytest.mark.parametrize("failure", ["commit", "rollback", "close"])
def test_wal_writer_recovery_after_storage_failure(tmp_path, monkeypatch, failure):
    path = str(tmp_path / "recovery.db")
    engine = SQLiteEngine(path)
    with MongoClient(engine) as client, client.start_session() as session:
        session.start_transaction()
        client.db.items.insert_one({"_id": 1}, session=session)
        owner = engine._require_connection(session)
        method = "commit" if failure == "commit" else "rollback"

        def fail_storage_call():
            message = "storage failure"
            raise sqlite3.OperationalError(message)

        with monkeypatch.context() as patch:
            patch.setattr(owner, method, fail_storage_call)
            finish = {
                "commit": session.commit_transaction,
                "rollback": session.abort_transaction,
                "close": session.close,
            }[failure]
            with pytest.raises(sqlite3.OperationalError, match="storage failure"):
                finish()
        if failure == "commit":
            # SQLite left the transaction open. Retry commits it once.
            session.commit_transaction()
        client.db.items.insert_one({"_id": 2})
        assert client.db.items.count_documents({}) == 1 + (failure == "commit")
    with MongoClient(SQLiteEngine(path)) as reopened:
        assert reopened.db.items.find_one(2) == {"_id": 2}
        assert bool(reopened.db.items.find_one(1)) == (failure == "commit")


def test_failed_consumer_compaction_releases_its_wal_transaction(tmp_path, monkeypatch):
    path = str(tmp_path / "outbox.db")
    engine = SQLiteEngine(path)
    with MongoClient(engine) as client:
        engine.register_change_consumer("slow-reader", durable=True)
        client.db.items.insert_one({"_id": 1})
        original = sqlite_engine._sqlite_compact_change_outbox

        def fail_after_compact(conn, **options):
            original(conn, **options)
            message = "injected compaction failure"
            raise sqlite3.OperationalError(message)

        with monkeypatch.context() as patch:
            patch.setattr(
                sqlite_engine, "_sqlite_compact_change_outbox", fail_after_compact
            )
            with pytest.raises(
                sqlite3.OperationalError, match="injected compaction failure"
            ):
                engine.unregister_change_consumer("slow-reader", retire_durable=True)
        with sqlite3.connect(path, timeout=0) as writer:
            writer.execute("BEGIN IMMEDIATE")
            assert writer.execute(
                "SELECT COUNT(*) FROM change_outbox_consumers WHERE consumer_id = ?",
                ("slow-reader",),
            ).fetchone() == (1,)
        engine.unregister_change_consumer("slow-reader", retire_durable=True)


def test_missing_physical_fts_uses_semantic_read_after_reopen(tmp_path):
    path = str(tmp_path / "legacy.db")
    now = datetime(2025, 1, 1, tzinfo=UTC)
    with MongoClient(SQLiteEngine(path), now_factory=lambda: now) as client:
        populate(client.test.items, now)
    with sqlite3.connect(path) as storage:
        (name,) = storage.execute(
            "SELECT physical_name FROM search_indexes WHERE name='by_text'"
        ).fetchone()
        storage.execute(f'DROP TABLE "{name}"')
    with (
        MongoClient(SQLiteEngine(path), now_factory=lambda: now) as client,
        client.start_session() as session,
    ):
        session.start_transaction()
        cursor = client.test.items.aggregate([{"$search": _TEXT}], session=session)
        details = cursor.explain()["engine_plan"]["details"]
        assert details["backend"] == "python"
        expected = [1, _LIVE_ID]
        assert sorted(row["_id"] for row in cursor) == expected
        assert details["executionStats"]["queryMatchedCount"] == len(expected)
        with sqlite3.connect(path, timeout=0) as writer:
            writer.execute("BEGIN IMMEDIATE")
        session.abort_transaction()

def test_first_collection_read_with_writer_already_active(tmp_path):
    path = str(tmp_path / "existing-writer.db")
    engine = SQLiteEngine(path)
    now = datetime(2025, 1, 1, tzinfo=UTC)
    with MongoClient(engine, now_factory=lambda: now) as owner:
        populate(owner.test.items, now)
        with sqlite3.connect(path, timeout=0) as writer:
            writer.execute("BEGIN IMMEDIATE")
            with MongoClient(engine, now_factory=lambda: now) as new_client:
                coll = new_client.test.items
                with new_client.start_session() as session:
                    session.start_transaction()
                    (hit,) = coll.aggregate([_VECTOR], session=session)
                    assert hit["_id"] == 1
                    assert coll.find_one(1, session=session)["_id"] == 1
                    assert coll.count_documents({"_id": 1}, session=session) == 1
                    assert [d["_id"] for d in coll.find({}, session=session)] == [1, 2]
                    session.commit_transaction()
                assert writer.in_transaction
                writer.rollback()
                with (
                    coll.watch(max_await_time_ms=1) as stream,
                    owner.test.items.watch(),
                ):
                    owner.test.items.insert_one({"_id": 3})
                    assert coll.count_documents({"_id": 3}) == 1
                    assert stream.try_next()["documentKey"] == {"_id": 3}


@pytest.mark.parametrize("finish", ["abort", "commit"])
def test_idle_reader_can_become_writer_in_its_original_snapshot(tmp_path, finish):
    path = str(tmp_path / "read-upgrade.db")
    engine = SQLiteEngine(path)
    with MongoClient(engine) as owner:
        owner.test.items.insert_one({"_id": 0})
    with (
        MongoClient(engine) as client,
        sqlite3.connect(path, timeout=0) as writer,
        client.start_session() as session,
    ):
        coll = client.test.items
        control = engine._change_delivery_connection
        original_changes = control.total_changes
        session.start_transaction()
        assert coll.find_one(0, session=session) == {"_id": 0}
        assert control.total_changes == original_changes
        writer.execute("BEGIN IMMEDIATE")
        assert coll.count_documents({}, session=session) == 1
        writer.rollback()
        coll.insert_one({"_id": 1}, session=session)
        if finish == "commit":
            session.commit_transaction()
            assert coll.find_one(1) == {"_id": 1}
        else:
            session.abort_transaction()
            assert coll.find_one(1) is None
        with coll.watch(max_await_time_ms=1) as stream:
            coll.insert_one({"_id": 2})
            assert stream.try_next()["documentKey"] == {"_id": 2}
            assert stream.try_next() is None

@pytest.mark.parametrize("scope", ["client", "database", "collection"])
def test_watcher_starts_after_cold_read(tmp_path, scope):
    path = str(tmp_path / "events.db")
    engine = SQLiteEngine(path)
    with MongoClient(engine) as owner, MongoClient(engine) as reader:
        owner.test.items.insert_one({"_id": 0})
        assert list(reader.test.items.find({})) == [{"_id": 0}]
        watch = {
            "client": reader,
            "database": reader.test,
            "collection": reader.test.items,
        }[scope]
        with watch.watch(max_await_time_ms=1) as stream, owner.test.items.watch():
            owner.test.items.insert_one({"_id": 1})
            assert reader.test.items.count_documents({"_id": 1}) == 1
            assert stream.try_next()["documentKey"] == {"_id": 1}


def test_attach_watcher_before_transaction_rollback(tmp_path):
    with (
        MongoClient(SQLiteEngine(str(tmp_path / "before-abort.db"))) as client,
        client.start_session() as session,
    ):
        coll = client.test.items
        session.start_transaction()
        coll.insert_one({"_id": 1}, session=session)
        with coll.watch(max_await_time_ms=1) as stream:
            assert coll.find_one(1, session=session) == {"_id": 1}
            assert stream.try_next() is None
            session.abort_transaction()
            coll.insert_one({"_id": 2})
            assert stream.try_next()["documentKey"] == {"_id": 2}
            assert stream.try_next() is None


def test_vector_cache_tracks_current_visible_population(tmp_path, monkeypatch):
    epoch = datetime(2025, 1, 1, tzinfo=UTC)
    now = [epoch]
    path = str(tmp_path / "vector-visibility.db")
    engine = SQLiteEngine(path)
    original = search.build_sqlite_vector_backend
    populations = []

    def build(**kwargs):
        populations.append([doc["_id"] for _, doc in kwargs["documents"]])
        return original(**kwargs)

    monkeypatch.setattr(search, "build_sqlite_vector_backend", build)
    with (
        MongoClient(engine, now_factory=lambda: now[0]) as client,
        MongoClient(SQLiteEngine(path), now_factory=lambda: epoch) as second,
        client.start_session() as session,
    ):
        coll = client.test.items
        populate(coll, epoch)
        coll.insert_one(
            {"_id": 3, "expires": epoch + timedelta(days=3), "vector": [0.0, 1.0]}
        )

        def hit(expected_id, active=None):
            builds = len(populations)
            for _ in range(2):
                (result,) = coll.aggregate([_VECTOR], session=active)
                assert result["_id"] == expected_id
            return len(populations) - builds

        for hours, expected in [(0, 1), (12, 2), (60, 3), (12, 2), (0, 1)]:
            now[0] = epoch + timedelta(hours=hours)
            assert hit(expected) == 1
            counters = engine._runtime_diagnostics_info()["search"]
            assert counters["materializedVectorBackendCount"] == 1

        now[0] = epoch + timedelta(hours=12)
        assert hit(2) == 1
        session.start_transaction()
        assert hit(2, session) == 1
        second.test.items.update_one({"_id": 3}, {"$set": {"vector": [1.0, 0.0]}})
        assert hit(2, session) == 0
        session.abort_transaction()
        assert hit(3) == 1
        assert populations[-1] == [2, 3]


@pytest.mark.parametrize("remaining", [1, 5])
def test_text_limits_count_live_matches_after_expired_prefix(tmp_path, remaining):
    epoch = datetime(2025, 1, 1, tzinfo=UTC)
    now = [epoch]
    with MongoClient(
        SQLiteEngine(str(tmp_path / "limit.db")), now_factory=lambda: now[0]
    ) as client:
        coll = client.test.items
        expired = 10
        threshold = 2
        coll.insert_many([
            {
                "_id": f"{i:02}",
                "title": "blue",
                "expires": epoch + timedelta(days=(1 if i < expired else 3)),
            }
            for i in range(expired + remaining)
        ])
        coll.create_index("expires", expireAfterSeconds=0)
        coll.create_search_index(
            SearchIndexModel(
                {"mappings": {
                    "dynamic": False,
                    "fields": {"title": {"type": "string"}},
                }},
                name="by_text",
            )
        )
        now[0] += timedelta(days=2)
        stage = {"$searchMeta": {
            **_TEXT,
            "count": {"type": "lowerBound", "threshold": threshold},
        }}
        cursor = coll.aggregate([stage])
        details = cursor.explain()["engine_plan"]["details"]
        assert details["collectorPlan"]["pushedDown"] is True
        assert details["executionStats"]["queryMatchedCount"] == min(
            remaining, threshold + 1
        )
        (metadata,) = cursor
        assert metadata["count"]["lowerBound"] == min(remaining, threshold)
        (hit,) = coll.aggregate([{"$search": _TEXT}, {"$limit": 1}])
        assert hit["_id"] == f"{expired:02}"


def test_readonly_wal_error_preserves_pending_expiration(tmp_path):
    epoch = datetime(2025, 1, 1, tzinfo=UTC)
    now = [epoch]
    engine = SQLiteEngine(str(tmp_path / "readonly-maintenance.db"))
    with MongoClient(engine, now_factory=lambda: now[0]) as client:
        coll = client.test.items
        populate(coll, epoch)
        with (
            coll.watch(max_await_time_ms=1) as stream,
            client.start_session() as session,
        ):
            now[0] += timedelta(days=1)
            session.start_transaction()
            assert coll.count_documents({}, session=session) == 1
            engine._require_connection(session).execute("PRAGMA query_only = ON")
            with pytest.raises(sqlite3.OperationalError) as failure:
                session.commit_transaction()
            assert failure.value.sqlite_errorcode == sqlite3.SQLITE_READONLY
            session.abort_transaction()
            now[0] = epoch
            assert coll.find_one(1)["_id"] == 1
            assert stream.try_next() is None
            now[0] += timedelta(days=1)
            assert coll.count_documents({}) == 1
            assert stream.try_next()["documentKey"] == {"_id": 1}
            assert stream.try_next() is None


def test_incomplete_ann_fallback_skips_expired_winner(tmp_path, monkeypatch):
    epoch = datetime(2025, 1, 1, tzinfo=UTC)
    now = [epoch]
    with MongoClient(
        SQLiteEngine(str(tmp_path / "incomplete.db")), now_factory=lambda: now[0]
    ) as client:
        coll = client.test.items
        populate(coll, epoch)
        now[0] += timedelta(days=1)
        # Force an incomplete ANN batch. The regex requires a residual exact scan.
        monkeypatch.setattr(search, "search_sqlite_vector_backend", lambda *a, **k: [])
        stage = {"$vectorSearch": {
            **_VECTOR["$vectorSearch"],
            "filter": {"title": {"$regex": "^blue$"}},
        }}
        assert [doc["_id"] for doc in coll.aggregate([stage])] == [_LIVE_ID]
