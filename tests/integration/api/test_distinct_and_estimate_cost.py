"""Public read work bounds and BSON equality after hash-based candidate selection."""

import pytest

from mongoeco import MongoClient
from mongoeco.api._async import _collection_reads
from mongoeco.core.filtering import QueryEngine
from mongoeco.engines import MemoryEngine, SQLiteEngine
from mongoeco.types import Decimal128

from tests.consumer.engine_canary import ExternalCanaryEngine


@pytest.mark.parametrize("engine_cls", [MemoryEngine, SQLiteEngine])
@pytest.mark.parametrize("size", [80, 160, 320])
def test_distinct_avoids_pairwise_comparisons(engine_cls, size, monkeypatch):
    with MongoClient(engine_cls()) as client:
        coll = client.db.docs
        coll.insert_many([{"_id": i, "v": [i, float(i)]} for i in range(size)])
        expected = [doc["v"][0] for doc in coll.find()]
        comparisons = 0
        equal = QueryEngine._values_equal

        def counted(*args, **kwargs):
            nonlocal comparisons
            comparisons += 1
            return equal(*args, **kwargs)

        monkeypatch.setattr(QueryEngine, "_values_equal", staticmethod(counted))
        assert coll.distinct("v") == expected
        assert comparisons == size


@pytest.mark.parametrize("force_collision", [False, True])
def test_distinct_checks_collisions_and_keeps_first_representative(
    monkeypatch, force_collision
):
    if force_collision:
        monkeypatch.setattr(_collection_reads, "index_value_equality_key", lambda *_: 0)
    with MongoClient(MemoryEngine()) as client:
        coll = client.db.docs
        coll.insert_one(
            {
                "v": [
                    "A",
                    "a",
                    1,
                    Decimal128("1"),
                    True,
                    {"a": 1, "b": 2},
                    {"b": 2, "a": 1},
                ]
            }
        )
        assert coll.distinct("v", collation={"locale": "en", "strength": 1}) == [
            "A",
            1,
            True,
            {"a": 1, "b": 2},
            {"b": 2, "a": 1},
        ]


@pytest.mark.parametrize(
    "engine_cls", [MemoryEngine, SQLiteEngine]
)
def test_estimate_uses_engine_count_without_materializing_ids(engine_cls, monkeypatch):
    engine = engine_cls()
    with MongoClient(engine) as client:
        coll = client.db.docs
        coll.insert_many([{"_id": i} for i in range(12)])
        count = engine.count_find_semantics
        calls = []

        async def counted(*args, **kwargs):
            calls.append(args[:2])
            return await count(*args, **kwargs)

        monkeypatch.setattr(engine, "count_find_semantics", counted)
        if isinstance(engine, MemoryEngine):

            def unexpected_row(*args):
                pytest.fail("unfiltered Memory count visited a document")

            monkeypatch.setattr(engine, "_borrow_storage_document", unexpected_row)
        assert coll.estimated_document_count() == coll.count_documents({})
        assert calls == [("db", "docs")] * 2


def test_external_spi_estimate_uses_engine_count():
    class EmbeddedCanary(ExternalCanaryEngine):
        async def connect(self):
            pass

        async def disconnect(self):
            pass

    with MongoClient(EmbeddedCanary()) as client:
        coll = client.db.docs
        assert coll.estimated_document_count() == 0
        coll.insert_one({"_id": 0})
        assert coll.estimated_document_count() == 1


def test_estimated_count_reports_virtual_profile_rows():
    with MongoClient(MemoryEngine()) as client:
        db = client.profiled
        db.command({"profile": 2, "slowms": 0})
        db.docs.insert_one({"_id": "sample"})
        db.docs.find_one("sample")
        db.command({"profile": 0})
        profile = db.get_collection("system.profile")
        rows = list(profile.find())
        assert rows
        assert profile.estimated_document_count() == len(rows)
