"""Journal replay, append and compaction preserve one history across writers."""

import asyncio
import json
import multiprocessing

from pathlib import Path

import pytest

from mongoeco import MongoClient
from mongoeco._change_streams.hub import ChangeStreamHub
from mongoeco.engines import SQLiteEngine
from mongoeco.errors import OperationFailure


def _emit(hub, value):
    hub.publish(
        operation_type="insert",
        db_name="db",
        coll_name="c",
        document_key={"_id": value},
    )


def _write_process(journal, start, count, ready, begin):
    hub = ChangeStreamHub(journal_path=journal, journal_max_log_bytes=1500)
    ready.set()
    if not begin.wait(20):
        message = "journal writer did not start"
        raise TimeoutError(message)
    for value in range(start, start + count):
        _emit(hub, value)


def test_independent_sqlite_clients_compact_and_resume_all_commits(tmp_path):
    def client():
        return MongoClient(
            SQLiteEngine(str(tmp_path / "db")),
            change_stream_journal_path=str(tmp_path / "journal"),
            change_stream_journal_max_bytes=100,
            change_stream_history_size=128,
        )

    expected_ids = list(range(2, 10))
    with client() as left:
        left.db.c.insert_one({"_id": 0})
        with (
            client() as right,
            left.db.c.watch() as first,
            right.db.c.watch() as second,
        ):
            left.db.c.insert_one({"_id": 1})
            token = first.try_next()["_id"]
            assert second.try_next()["_id"] == token
            for value in expected_ids:
                owner = left if value % 2 else right
                owner.db.c.insert_one({"_id": value})
            for stream in (first, second):
                assert [
                    stream.try_next()["documentKey"]["_id"] for _ in expected_ids
                ] == expected_ids
    with (
        client() as new,
        new.db.c.watch(resume_after=token, max_await_time_ms=1) as stream,
    ):
        assert [
            stream.try_next()["documentKey"]["_id"] for _ in expected_ids
        ] == expected_ids
        assert stream.try_next() is None
        assert new.db.c.count_documents({}) == len(expected_ids) + 2


def test_overlapping_process_writers_preserve_tokens_and_waiter(tmp_path):
    journal = str(tmp_path / "journal")
    hub = ChangeStreamHub(journal_path=journal)
    ctx = multiprocessing.get_context("spawn")
    begin = ctx.Event()
    ready = [ctx.Event(), ctx.Event()]
    workers = [
        ctx.Process(target=_write_process, args=(journal, i * 32, 32, event, begin))
        for i, event in enumerate(ready)
    ]
    for worker in workers:
        worker.start()
    try:
        assert all(event.wait(20) for event in ready)

        async def waiting_reader():
            read = asyncio.create_task(hub.wait_for_event_async(0, timeout_seconds=4))
            await asyncio.sleep(0)
            begin.set()
            _, event = await read
            assert event.token == 1

        asyncio.run(waiting_reader())
        for worker in workers:
            worker.join(timeout=20)
            assert worker.exitcode == 0
    finally:
        begin.set()
        for worker in workers:
            if worker.is_alive():
                worker.terminate()
            worker.join()
            worker.close()
    for reader in (hub, ChangeStreamHub(journal_path=journal)):
        events = [reader.retained_event(i)[1] for i in range(64)]
        assert [e.token for e in events] == list(range(1, 65))
        assert sorted(e.document_key["_id"] for e in events) == list(range(64))


@pytest.mark.parametrize("final_line", ["partial", "missing_newline"])
def test_restart_append_restart_after_unterminated_final_record(tmp_path, final_line):
    journal = str(tmp_path / "journal")
    log = Path(f"{journal}.events")
    _emit(ChangeStreamHub(journal_path=journal), 1)
    original = log.read_bytes()
    if final_line == "partial":
        log.write_bytes(original + b'{"ver')
    else:
        log.write_bytes(original.rstrip(b"\n"))
    recovered = ChangeStreamHub(journal_path=journal)
    assert recovered.state.next_token == 1 + recovered.current_offset()
    _emit(recovered, 2)
    assert log.read_bytes().startswith(original)
    reader = ChangeStreamHub(journal_path=journal)
    assert [reader.retained_event(i)[1].document_key["_id"] for i in range(2)] == [1, 2]


def test_complete_entry_with_invalid_checksum_and_no_newline_is_rejected(tmp_path):
    journal = str(tmp_path / "journal")
    _emit(ChangeStreamHub(journal_path=journal), 1)
    log = Path(f"{journal}.events")
    record = json.loads(log.read_bytes())
    record["checksum"] = "invalid"
    log.write_text(json.dumps(record))
    with pytest.raises(OperationFailure, match="could not be loaded") as caught:
        ChangeStreamHub(journal_path=journal)
    assert caught.value.details["codeName"] == "DataCorruptionDetected"


def _insert_from_second_client(db_file, journal, ready, proceed):
    with MongoClient(
        SQLiteEngine(db_file),
        change_stream_journal_path=journal,
        change_stream_journal_max_bytes=1200,
    ) as client:
        ready.set()
        if not proceed.wait(20):
            message = "parent writer did not start"
            raise TimeoutError(message)
        for value in range(1, 21, 2):
            client.db.c.insert_one({"_id": value})


def test_sqlite_outbox_writers_in_two_processes_survive_compaction(tmp_path):
    journal, db_file = str(tmp_path / "journal"), str(tmp_path / "db")
    ctx = multiprocessing.get_context("spawn")
    ready, proceed = ctx.Event(), ctx.Event()
    with MongoClient(
        SQLiteEngine(db_file),
        change_stream_journal_path=journal,
        change_stream_journal_max_bytes=1200,
    ) as client:
        with client.db.c.watch() as initial:
            client.db.c.insert_one({"_id": 0})
            anchor = initial.try_next()["_id"]
        worker = ctx.Process(
            target=_insert_from_second_client, args=(db_file, journal, ready, proceed)
        )
        worker.start()
        try:
            assert ready.wait(20)
            proceed.set()
            for value in range(2, 21, 2):
                client.db.c.insert_one({"_id": value})
            worker.join(timeout=20)
            assert worker.exitcode == 0
        finally:
            proceed.set()
            if worker.is_alive():
                worker.terminate()
            worker.join()
            worker.close()
    with MongoClient(
        SQLiteEngine(db_file), change_stream_journal_path=journal
    ) as client:
        with client.db.c.watch(resume_after=anchor, max_await_time_ms=1) as stream:
            changes = list(iter(stream.try_next, None))
        ids = [row["documentKey"]["_id"] for row in changes]
        assert sorted(ids) == list(range(1, 21))
        assert [i for i in ids if i % 2] == list(range(1, 21, 2))
        assert [i for i in ids if not i % 2] == list(range(2, 21, 2))
        assert client.db.c.count_documents({}) == len(ids) + 1


@pytest.mark.parametrize("damage", ["duplicate", "next_token_behind"])
def test_restart_rejects_nonmonotonic_snapshot(tmp_path, damage):
    path = tmp_path / "journal"
    hub = ChangeStreamHub(journal_path=str(path), journal_max_log_bytes=1)
    _emit(hub, 1)
    _emit(hub, 2)
    snapshot = json.loads(path.read_bytes())
    if damage == "duplicate":
        snapshot["events"][1]["token"] = snapshot["events"][0]["token"]
    else:
        snapshot["next_token"] = snapshot["events"][-1]["token"]
    path.write_text(json.dumps(snapshot))
    with pytest.raises(OperationFailure) as error:
        ChangeStreamHub(journal_path=str(path))
    assert error.value.code == 9  # noqa: PLR2004 - persisted journal format


@pytest.mark.parametrize("floor", [-1, 2])
def test_restart_rejects_invalid_retention_in_checksummed_event(tmp_path, floor):
    from mongoeco._change_streams.journal import journal_event_entry  # noqa: PLC0415

    path = tmp_path / "journal"
    hub = ChangeStreamHub(journal_path=str(path))
    _emit(hub, 1)
    _, event = hub.retained_event(0)
    encoded = journal_event_entry(event, retained_base_offset=floor)
    path.with_suffix(".events").write_text(encoded + "\n")
    with pytest.raises(OperationFailure) as error:
        ChangeStreamHub(journal_path=str(path))
    assert error.value.code == 301  # noqa: PLR2004 - invalid journal entry


@pytest.mark.parametrize("marker", [{"version": 2}, {"version": 1, "error": ""}])
def test_fsynced_failure_marker_survives_reopen_and_rejects_damage(tmp_path, marker):
    path = tmp_path / "journal"
    hub = ChangeStreamHub(journal_path=str(path), journal_fsync=True)
    hub.mark_publish_failure(OSError("disk unavailable"))
    reopened = ChangeStreamHub(journal_path=str(path))
    with pytest.raises(OperationFailure, match="publication failure"):
        reopened.wait_for_event(0, timeout_seconds=0)
    path.with_suffix(".degraded").write_text(json.dumps(marker))
    with pytest.raises(OperationFailure, match="degraded marker"):
        ChangeStreamHub(journal_path=str(path))


def test_external_append_visible_to_timed_reader_and_expired_offset_fails(tmp_path):
    path = str(tmp_path / "journal")
    reader = ChangeStreamHub(journal_path=path, max_retained_events=1)
    writer = ChangeStreamHub(journal_path=path, max_retained_events=1)
    assert reader.wait_for_event(0, timeout_seconds=0.01) == (0, None)
    _emit(writer, 1)
    offset, event = asyncio.run(reader.wait_for_event_async(0, timeout_seconds=1))
    assert offset == 1
    assert event.document_key == {"_id": 1}
    _emit(writer, 2)
    with pytest.raises(OperationFailure, match="no longer available"):
        asyncio.run(reader.wait_for_event_async(0, timeout_seconds=1))
