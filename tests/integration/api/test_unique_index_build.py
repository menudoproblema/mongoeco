"""Unique index construction against stored BSON values and physical work counts."""

from collections import Counter
from threading import Event, Thread

import pytest

from bson import Binary, Decimal128, Int64

from mongoeco import MongoClient
from mongoeco.engines import MemoryEngine, SQLiteEngine, virtual_indexes
from mongoeco.errors import DuplicateKeyError


@pytest.mark.parametrize("backend", [MemoryEngine, SQLiteEngine])
@pytest.mark.parametrize("size", [200, 400, 800])
def test_unique_build_key_extractions_scale_with_documents(backend, size, monkeypatch):
    visits = []
    original = virtual_indexes.unique_index_values

    def counted(document, fields):
        visits.append(document["_id"])
        return original(document, fields)

    with MongoClient(backend()) as client:
        coll = client.unique_build.counted
        coll.insert_many([{"_id": i, "v": [i, i]} for i in range(size)])
        monkeypatch.setattr(virtual_indexes, "unique_index_values", counted)
        coll.create_index("v", unique=True)
        counts = Counter(visits)
        assert set(counts) == set(range(size))
        # Uniqueness and the physical Memory lookup each need at most one pass.
        assert max(counts.values()) <= 2  # noqa: PLR2004


@pytest.mark.parametrize("backend", [MemoryEngine, SQLiteEngine])
@pytest.mark.parametrize(
    ["docs", "fields", "options", "expected"],
    [
        ([{"v": []}, {"v": []}], "v", {}, {"v": None}),
        ([{}, {"v": None}], "v", {}, {"v": None}),
        ([{"v": [7, 8, 8]}, {"v": [2, 7]}], "v", {}, {"v": 7}),
        (
            [{"v": Int64(1)}, {"v": Decimal128("1.0")}],
            "v",
            {},
            {"v": Decimal128("1.0")},
        ),
        (
            [{"v": float("nan")}, {"v": Decimal128("NaN")}],
            "v",
            {},
            {"v": Decimal128("NaN")},
        ),
        (
            [{"v": {"a": ["É"]}}, {"v": {"a": ["e"]}}],
            "v",
            {"collation": {"locale": "en", "strength": 1}},
            {"v": {"a": ["1"]}},
        ),
        (
            [
                {"x": [{"a": 1, "b": 5}, {"a": 2, "b": 6}]},
                {"x": [{"a": 2, "b": 9}, {"a": 2, "b": 6}]},
            ],
            [("x.a", 1), ("x.b", 1)],
            {},
            {"x.a": 2, "x.b": 6},
        ),
    ],
)
def test_unique_build_reports_the_colliding_bson_entry(
    backend, docs, fields, options, expected
):
    with MongoClient(backend()) as client:
        coll = client.unique_build.duplicates
        coll.insert_many([dict(doc, _id=i) for i, doc in enumerate(docs)])
        with pytest.raises(DuplicateKeyError) as caught:
            coll.create_index(fields, name="uq", unique=True, **options)
        assert caught.value.code == 11000  # noqa: PLR2004 - server DuplicateKey
        assert caught.value.details["keyValue"] == expected
        assert caught.value.details["keyPattern"] == dict.fromkeys(expected, 1)
        assert "uq" not in coll.index_information()
        assert coll.count_documents({}) == len(docs)


@pytest.mark.parametrize("backend", [MemoryEngine, SQLiteEngine])
def test_build_distinguishes_types_order_and_ignores_sparse_missing(backend):
    docs = [
        {},
        {},
        {"v": True},
        {"v": 1},
        {"v": Binary(b"x" * 16, 3)},
        {"v": Binary(b"x" * 16, 4)},
        {"v": {"a": 1, "b": 2}},
        {"v": {"b": 2, "a": 1}},
    ]
    with MongoClient(backend()) as client:
        coll = client.unique_build.distinct_values
        coll.insert_many([dict(doc, _id=i) for i, doc in enumerate(docs)])
        coll.create_index("v", unique=True, sparse=True)
        assert coll.count_documents({}) == len(docs)


def test_sqlite_unique_build_holds_the_writer_snapshot(tmp_path, monkeypatch):
    path = str(tmp_path / "build.sqlite")
    writer_engine = SQLiteEngine(path)
    with (
        MongoClient(SQLiteEngine(path)) as builder,
        MongoClient(writer_engine) as writer,
    ):
        existing = builder.build.rows
        other = writer.build.rows
        # Prime the competing writer's outbox before synchronizing its data write.
        # A plain read intentionally leaves the writer unregistered.
        other.insert_one({"_id": 0, "v": 1})
        assert existing.find_one(0) == {"_id": 0, "v": 1}
        checking, writing = Event(), Event()
        original = virtual_indexes.UniqueIndexBuild.add_document
        begin_write = writer_engine._begin_write

        def check(build, doc):
            checking.set()
            assert writing.wait(5)
            return original(build, doc)

        def begin(conn, session):
            writing.set()
            return begin_write(conn, session)

        monkeypatch.setattr(virtual_indexes.UniqueIndexBuild, "add_document", check)
        monkeypatch.setattr(writer_engine, "_begin_write", begin)
        errors = []

        def write():
            if checking.wait(5):
                try:
                    other.insert_one({"_id": 1, "v": 1})
                except DuplicateKeyError as exc:
                    errors.append(exc)

        thread = Thread(target=write)
        thread.start()
        try:
            existing.create_index("v", unique=True)
        finally:
            thread.join(10)
        assert not thread.is_alive()
        assert len(errors) == 1
        assert existing.count_documents({}) == 1
