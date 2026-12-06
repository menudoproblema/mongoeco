"""Write-image bounds and partial effects at the collection/engine boundary."""

import pytest

from bson import BSON
from pymongo.errors import DocumentTooLarge

from mongoeco import MongoClient
from mongoeco.api._async import _collection_insert
from mongoeco.core.bson_size import BSON_OBJECT_TOO_LARGE
from mongoeco.engines import MemoryEngine, SQLiteEngine, semantic_core
from mongoeco.errors import BulkWriteError, OperationFailure, WriteError


@pytest.mark.asyncio
async def test_raw_memory_counts_bson_fields_alongside_opaque_spi_values(monkeypatch):
    monkeypatch.setattr(semantic_core, "MAX_DOCUMENT_BYTES", 256)
    engine = MemoryEngine()
    await engine.connect()
    try:
        with pytest.raises(WriteError) as caught:
            await engine.insert_document(
                "db", "coll", {"_id": 1, "raw": [object()], "v": "x" * 256}
            )
        assert caught.value.code == BSON_OBJECT_TOO_LARGE
        assert await engine.get_document("db", "coll", 1) is None
    finally:
        await engine.disconnect()


@pytest.mark.parametrize("backend", [MemoryEngine, SQLiteEngine])
def test_exact_bson_limit_includes_generated_id_and_utf8(backend):
    limit = 16 * 1024 * 1024
    empty = {"_id": 1, "v": ""}
    value_bytes = limit - len(BSON.encode(empty))
    text = "é" * (value_bytes // 2) + "x" * (value_bytes % 2)
    assert len(BSON.encode({**empty, "v": text})) == limit

    with MongoClient(backend()) as client:
        coll = client.sizes.docs
        coll.insert_one({"_id": 1, "v": text})
        # The generated ObjectId takes eight more bytes than the int32.
        with pytest.raises(WriteError) as caught:
            coll.insert_one({"v": text}, bypass_document_validation=True)
        assert caught.value.code == BSON_OBJECT_TOO_LARGE
        assert coll.count_documents({}) == 1


@pytest.mark.parametrize("backend", [MemoryEngine, SQLiteEngine])
@pytest.mark.parametrize("ordered", [False, True])
def test_oversized_storage_image_only_rejects_its_batch_position(
    backend, ordered, monkeypatch
):
    monkeypatch.setattr(semantic_core, "MAX_DOCUMENT_BYTES", 256)
    with MongoClient(backend()) as client:
        coll = client.sizes.docs
        coll.create_index("key", unique=True)
        stream = coll.watch(max_await_time_ms=1)
        try:
            docs = [{"_id": i, "key": i} for i in range(3)]
            docs[1]["padding"] = "é" * 140
            with pytest.raises(BulkWriteError) as caught:
                coll.insert_many(docs, ordered=ordered, bypass_document_validation=True)
            errors = caught.value.details["writeErrors"]
            assert [(err["index"], err["code"]) for err in errors] == [(1, 10334)]
            committed = [0] if ordered else [0, 2]
            assert caught.value.details["nInserted"] == len(committed)
            coll.insert_one({"_id": 3, "key": 1})
            committed.append(3)
            assert [
                stream.try_next()["documentKey"]["_id"] for _ in committed
            ] == committed
            assert stream.try_next() is None
            assert [row["_id"] for row in coll.find().sort("_id")] == sorted(committed)
        finally:
            stream.close()


@pytest.mark.parametrize("backend", [MemoryEngine, SQLiteEngine])
@pytest.mark.parametrize("dialect", ["7.0", "8.0", "9.0"])
def test_mutations_check_final_image_before_indexes_and_events(
    backend, dialect, monkeypatch
):
    monkeypatch.setattr(semantic_core, "MAX_DOCUMENT_BYTES", 256)
    with MongoClient(backend(), mongodb_dialect=dialect) as client:
        coll = client.sizes.docs
        coll.create_index("key", unique=True)
        seed = {"_id": 1, "key": 1, "a": "x" * 150}
        coll.insert_one(seed)
        stream = coll.watch(max_await_time_ms=1)
        try:
            update = {"$set": {"b": "y" * 140, "key": 2}}
            for invoke in (
                lambda: coll.update_one({}, update, bypass_document_validation=True),
                lambda: coll.update_many({}, update),
                lambda: coll.update_one({}, [update]),
                lambda: coll.replace_one({}, {**seed, **update["$set"]}),
                lambda: coll.find_one_and_update({}, update),
            ):
                with pytest.raises(OperationFailure) as caught:
                    invoke()
                assert caught.value.code == (17419 if dialect == "7.0" else 10334)
            with pytest.raises(WriteError) as caught:
                coll.update_one({"_id": 2, "a": "x" * 150}, update, upsert=True)
            assert caught.value.code == (10334 if dialect == "9.0" else 17420)
            command = client.sizes.command(
                {"update": "docs", "updates": [{"q": {}, "u": update}]}
            )
            assert command["n"] == 0
            assert command["writeErrors"][0]["code"] == (
                17419 if dialect == "7.0" else 10334
            )
            assert coll.find_one({"_id": 1}) == seed
            assert coll.find_one({"_id": 2}) is None
            source = client.sizes.source
            source.insert_one({"_id": 1, "b": "y" * 140})
            with pytest.raises(OperationFailure):
                list(source.aggregate([{"$merge": "docs"}]))
            assert coll.find_one({"_id": 1}) == seed
            coll.insert_one({"_id": 3, "key": 2})
            assert stream.try_next()["documentKey"] == {"_id": 3}
            assert stream.try_next() is None
        finally:
            stream.close()


@pytest.mark.parametrize("backend", [MemoryEngine, SQLiteEngine])
def test_internal_bson_ceiling_rejects_whole_insert_frame(backend):
    limit = 16 * 1024 * 1024 + 16 * 1024
    empty = {"_id": 1, "v": ""}
    large = {**empty, "v": "x" * (limit + 1 - len(BSON.encode(empty)))}
    with MongoClient(backend()) as client:
        coll = client.sizes.docs
        with pytest.raises(OperationFailure) as caught:
            coll.insert_many([{"_id": 0}, large, {"_id": 2}], ordered=False)
        assert not isinstance(caught.value, BulkWriteError)
        assert caught.value.code == BSON_OBJECT_TOO_LARGE
        assert coll.count_documents({}) == 0


@pytest.mark.parametrize("backend", [MemoryEngine, SQLiteEngine])
def test_insert_many_errors_retain_original_indices_across_frames(backend, monkeypatch):
    monkeypatch.setattr(_collection_insert, "MAX_WRITE_BATCH_COUNT", 2)
    with MongoClient(backend()) as client:
        coll = client.frames.docs
        docs = [{"_id": key} for key in ("a", "b", "b", "c", "a", "d")]
        with pytest.raises(BulkWriteError) as caught:
            coll.insert_many(docs, ordered=False)
        assert caught.value.details["nInserted"] == len({"a", "b", "c", "d"})
        assert [e["index"] for e in caught.value.details["writeErrors"]] == [2, 4]
        assert [d["_id"] for d in coll.find().sort("_id")] == ["a", "b", "c", "d"]


def test_single_write_sdk_envelope_is_rejected_before_engine_selection():
    with MongoClient(MemoryEngine()) as client:
        coll = client.sizes.docs
        large = "x" * (16 * 1024 * 1024 + 16 * 1024)
        for submit in (
            lambda: coll.insert_one({"v": large}),
            lambda: coll.database.command(
                {"insert": "docs", "documents": [{"v": large}]}
            ),
            lambda: coll.replace_one({"_id": 0}, {"v": large}),
            lambda: coll.update_one({"_id": 0}, [{"$set": {"v": large}}]),
            lambda: coll.find_one_and_update({"_id": 0}, {"$set": {"v": large}}),
        ):
            with pytest.raises(DocumentTooLarge):
                submit()
        assert coll.count_documents({}) == 0
