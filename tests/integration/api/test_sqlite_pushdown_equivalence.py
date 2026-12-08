from __future__ import annotations

import sqlite3
import unittest

from unittest.mock import patch

from mongoeco import AsyncMongoClient, MongoClient
from mongoeco.compat.base import MongoDialect70, MongoDialect80, MongoDialect90
from mongoeco.engines.memory import MemoryEngine
from mongoeco.engines.sqlite import SQLiteEngine


DOCUMENTS = (
    {"_id": 1, "kind": "keep", "score": 4},
    {"_id": 2, "kind": "keep", "score": 8},
    {"_id": 3, "kind": "keep", "score": 10},
    {"_id": 4, "kind": "drop", "score": 100},
)
FILTER = {"kind": "keep", "$expr": {"$gt": ["$score", 5]}}


def _configure_cursor(cursor):
    return cursor.sort([("score", -1)]).skip(1).limit(1)


class AsyncSQLitePushdownEquivalenceTests(unittest.IsolatedAsyncioTestCase):
    async def test_unprofitable_conjunct_shape_stays_on_exact_python_fallback(
        self,
    ) -> None:
        async with AsyncMongoClient(SQLiteEngine()) as sqlite_client:
            indexed = sqlite_client.pushdown.indexed
            reference = sqlite_client.pushdown.reference
            await indexed.insert_many(DOCUMENTS)
            await reference.insert_many(DOCUMENTS)
            await indexed.create_index([("kind", 1)])

            optimized = await _configure_cursor(indexed.find(FILTER)).to_list()
            unoptimized = await _configure_cursor(reference.find(FILTER)).to_list()
            explanation = await _configure_cursor(indexed.find(FILTER)).explain()

        async with AsyncMongoClient(MemoryEngine()) as memory_client:
            memory = memory_client.pushdown.documents
            await memory.insert_many(DOCUMENTS)
            expected = await _configure_cursor(memory.find(FILTER)).to_list()

        self.assertEqual(optimized, [{"_id": 2, "kind": "keep", "score": 8}])
        self.assertEqual(optimized, unoptimized)
        self.assertEqual(optimized, expected)
        pushdown = explanation["details"]["pushdown"]
        self.assertEqual(pushdown["contractMode"], "python")
        self.assertFalse(pushdown["residualRequired"])
        self.assertEqual(pushdown["filterOwner"], "python")
        self.assertEqual(pushdown["sortOwner"], "python")
        self.assertEqual(pushdown["windowOwner"], "python")


class SyncSQLitePushdownEquivalenceTests(unittest.TestCase):
    def test_rejected_conjunct_pushdown_matches_python_reference(self) -> None:
        with MongoClient(SQLiteEngine()) as sqlite_client:
            indexed = sqlite_client.pushdown_sync.indexed
            reference = sqlite_client.pushdown_sync.reference
            indexed.insert_many(DOCUMENTS)
            reference.insert_many(DOCUMENTS)
            indexed.create_index([("kind", 1)])

            optimized = _configure_cursor(indexed.find(FILTER)).to_list()
            unoptimized = _configure_cursor(reference.find(FILTER)).to_list()

        with MongoClient(MemoryEngine()) as memory_client:
            memory = memory_client.pushdown_sync.documents
            memory.insert_many(DOCUMENTS)
            expected = _configure_cursor(memory.find(FILTER)).to_list()

        self.assertEqual(optimized, unoptimized)
        self.assertEqual(optimized, expected)

    def test_literal_and_numeric_paths_select_and_mutate_the_same_documents(self):
        documents = [
            {"_id": 1, "a": [8], "a[0]": 4, "d": {"0": "hit"}},
            {"_id": 2, "a": [4], "a[0]": 8, "d": ["hit"]},
            {"_id": 3, "a": [], "d": {"0": "miss"}},
        ]
        for dialect in ("7.0", "8.0", "9.0"):
            for indexed in (False, True):
                with self.subTest(dialect=dialect, indexed=indexed), MongoClient(
                    SQLiteEngine(), mongodb_dialect=dialect
                ) as client:
                    coll = client.db.items
                    coll.insert_many(documents)
                    if indexed:
                        coll.create_index("a[0]")
                        coll.create_index("d.0")
                    self.assertEqual(coll.find_one({"a[0]": 4})["_id"], 1)
                    self.assertEqual(coll.count_documents({"d.0": "hit"}), 2)
                    ids = [row["_id"] for row in coll.find({"d.0": "hit"}).sort("_id")]
                    self.assertEqual(ids, [1, 2])
                    changed = coll.update_one({"a[0]": 4}, {"$set": {"a[0]": 9}})
                    self.assertEqual(changed.modified_count, 1)
                    self.assertEqual(
                        coll.find_one({"_id": 1}), {**documents[0], "a[0]": 9}
                    )
                    coll.update_one({"d.0": "miss"}, {"$unset": {"d.0": ""}})
                    self.assertEqual(coll.find_one({"_id": 3})["d"], {})
                    self.assertEqual(coll.delete_many({"a[0]": 8}).deleted_count, 1)
                    self.assertEqual(coll.find_one({"_id": 1})["a"], [8])

    def test_empty_and_large_membership_preserve_counts_windows_and_mutations(self):
        for dialect in ("7.0", "8.0", "9.0"):
            for indexed in (False, True):
                with (
                    self.subTest(dialect=dialect, indexed=indexed),
                    MongoClient(SQLiteEngine(), mongodb_dialect=dialect) as client,
                ):
                    coll = client.db.items
                    coll.insert_many(
                        [
                            {"_id": 1, "v": [18, 19]},
                            {"_id": 2, "v": 21},
                            {"_id": 3, "v": "21"},
                            {"_id": 4},
                        ]
                    )
                    if indexed:
                        coll.create_index("v")
                    large = [*range(500), 18]
                    self.assertEqual(coll.count_documents({"v": {"$in": []}}), 0)
                    self.assertEqual(coll.count_documents({"v": {"$nin": []}}), 4)
                    matches = {"v": {"$in": large}}
                    self.assertEqual(coll.count_documents(matches), 2)
                    page = coll.find(matches).sort("_id", -1).skip(1).limit(1)
                    self.assertEqual([row["_id"] for row in page], [1])
                    self.assertEqual(
                        coll.update_many(
                            matches, {"$set": {"hit": True}}
                        ).modified_count,
                        2,
                    )
                    self.assertEqual(
                        coll.delete_many({"v": {"$nin": large}}).deleted_count, 2
                    )
                    self.assertEqual(
                        coll.delete_many({"v": {"$in": []}}).deleted_count, 0
                    )
                    self.assertEqual(coll.count_documents({"hit": True}), 2)

    def test_membership_budget_observes_connection_limits_for_nested_predicates(self):
        engine = SQLiteEngine()
        with MongoClient(engine) as client:
            coll = client.db.items
            coll.insert_many([{"_id": i, "v": [i], "n": i} for i in range(10)])
            coll.create_index("v")
            conn = engine._require_connection()
            for category, budget in (
                (sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 30),
                (sqlite3.SQLITE_LIMIT_EXPR_DEPTH, 30),
            ):
                old_limit = conn.setlimit(category, budget)
                try:
                    spec = {
                        "$or": [
                            {"v": {"$in": [1, 2, 3, 4]}},
                            {"n": {"$in": [3, 4, 5, 6]}},
                        ]
                    }
                    self.assertEqual(coll.count_documents(spec), 6)
                    self.assertEqual(
                        [doc["_id"] for doc in coll.find(spec).sort("_id").limit(3)],
                        [1, 2, 3],
                    )
                finally:
                    conn.setlimit(category, old_limit)

    def test_wide_predicates_respect_sqlite_expression_depth(self):
        with MongoClient(SQLiteEngine()) as client:
            coll = client.db.items
            coll.insert_many(
                [
                    {"_id": 1, "v": 1, "tags": ["a"]},
                    {"_id": 2, "v": 2, "tags": ["b"]},
                ]
            )
            misses = [{"v": -n} for n in range(1001)]
            for spec, expected in (
                ({"$or": [*misses, {"v": 1}]}, [1]),
                ({"$nor": [*misses, {"v": 1}]}, [2]),
                ({"$and": [{"v": {"$gte": -n}} for n in range(1001)]}, [1, 2]),
                ({"tags": {"$all": list(range(1001))}}, []),
                ({f"k{n}": None for n in range(1001)}, [1, 2]),
            ):
                with self.subTest(operator=next(iter(spec))):
                    self.assertEqual(coll.count_documents(spec), len(expected))
                    self.assertEqual(
                        [r["_id"] for r in coll.find(spec).sort("_id")], expected
                    )
                    self.assertEqual(
                        coll.update_many(spec, {"$set": {"seen": True}}).matched_count,
                        len(expected),
                    )
            self.assertEqual(
                coll.delete_many({"$or": [*misses, {"v": 1}]}).deleted_count, 1
            )
            self.assertEqual([r["_id"] for r in coll.find()], [2])


def test_wide_scalar_membership_uses_one_bound_set_and_obeys_bson_types():
    for dialect in (MongoDialect70(), MongoDialect80(), MongoDialect90()):
        engine = SQLiteEngine()
        with MongoClient(engine, mongodb_dialect=dialect) as client:
            coll = client.db.membership
            coll.insert_many([{"_id": i, "v": i} for i in range(120)])
            coll.create_index("v")
            conn = engine._require_connection()
            statements = []
            conn.set_trace_callback(statements.append)
            try:
                for size in (32, 33, 400):
                    values = [*range(size), 1]
                    statements.clear()
                    rows = list(coll.find({"v": {"$in": values}}))
                    assert sorted(r["_id"] for r in rows) == list(range(min(size, 120)))
                    assert any(
                        "IN (SELECT value FROM json_each(" in sql for sql in statements
                    )
                coll.insert_many(
                    [{"_id": "bool", "v": True}, {"_id": "array", "v": [2]}]
                )
                rows = list(coll.find({"v": {"$in": list(range(33))}}))
                assert {r["_id"] for r in rows} == {*range(33), "array"}
            finally:
                conn.set_trace_callback(None)


def test_single_array_predicate_respects_connection_depth_with_window():
    engine = SQLiteEngine()
    with MongoClient(engine) as client:
        coll = client.db.arrays
        coll.insert_many([{"_id": i, "v": [i]} for i in range(5)])
        conn = engine._require_connection()
        conn.setlimit(sqlite3.SQLITE_LIMIT_EXPR_DEPTH, 10)
        selector = {"v": {"$elemMatch": {"$gte": 1}}}
        assert [r["_id"] for r in coll.find(selector).skip(1).limit(2)] == [2, 3]
        assert coll.count_documents(selector, skip=1, limit=2) == len([2, 3])


def test_filtered_window_falls_back_when_compiled_parameters_exceed_the_limit():
    engine = SQLiteEngine()
    with MongoClient(engine) as client:
        coll = client.db.rows
        coll.insert_many([{"_id": i, "v": i} for i in range(8)])
        conn = engine._require_connection()
        for budget in (4, 5, 8, 12):
            old = conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, budget)
            try:
                for spec in ({"v": {"$gte": 2}}, {"v": {"$in": list(range(2, 30))}}):
                    for sort in ([], [("_id", 1)]):
                        cursor = coll.find(spec)
                        if sort:
                            cursor.sort(sort)
                        assert [r["_id"] for r in cursor.skip(1).limit(2)] == [3, 4]
            finally:
                conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, old)


# Insertion order opposes _id order. One quarter of the rows are candidates.
_MEMBERSHIP_DOCS = [
    {"_id": 255 - n, "n": n, "keep": n % 3 != 0, "tier": "text" if n % 8 else 1}
    for n in range(256)
]
_MEMBERSHIP = {"$in": [*range(0, 1600, 4), 8]}
_CANDIDATE_COUNT = 64
_MEMBERSHIP_CASES = (
    ({"n": _MEMBERSHIP}, [("_id", 1)], 0, 0),
    ({"n": _MEMBERSHIP}, [("_id", -1)], 5, 3),
    ({"n": _MEMBERSHIP, "keep": True}, [], 0, 0),
    ({"keep": True, "n": _MEMBERSHIP}, [], 3, 5),
    ({"$and": [{"keep": True}, {"n": _MEMBERSHIP}]}, [("tier", 1), ("_id", 1)], 3, 5),
    ({"n": _MEMBERSHIP, "keep": False}, [("_id", 1)], 65, 1),
)


def _membership_cursor(coll, spec, sort, skip, limit):
    cursor = coll.find(spec, {"_id": 1, "n": 1})
    if sort:
        cursor.sort(sort)
    return cursor.skip(skip).limit(limit)


def _check_membership_page(rows, expected, decoded, case):
    _, sort, skip, limit = case
    assert rows == expected
    # Sorting or fully draining visits each of the 64 candidates exactly once.
    # A finite unsorted window may finish as soon as the residual accepts it.
    if sort or not limit:
        assert decoded == _CANDIDATE_COUNT
    else:
        assert skip + len(rows) <= decoded <= _CANDIDATE_COUNT


def test_compact_membership_sync_filters_candidates_before_sort_and_window():
    engine = SQLiteEngine()
    with (
        MongoClient(engine) as sqlite_client,
        MongoClient(MemoryEngine()) as memory_client,
    ):
        sqlite_coll = sqlite_client.db.items
        memory_coll = memory_client.db.items
        for coll in (sqlite_coll, memory_coll):
            coll.insert_many(_MEMBERSHIP_DOCS)
        for case in _MEMBERSHIP_CASES:
            expected = _membership_cursor(memory_coll, *case).to_list()
            with patch.object(
                engine, "_deserialize_document", wraps=engine._deserialize_document
            ) as decode:
                rows = _membership_cursor(sqlite_coll, *case).to_list()
            _check_membership_page(rows, expected, decode.call_count, case)


class AsyncCompactMembershipTests(unittest.IsolatedAsyncioTestCase):
    async def test_indexed_candidates_preserve_bson_order_and_residual_window(self):
        engine = SQLiteEngine()
        async with (
            AsyncMongoClient(engine) as sqlite_client,
            AsyncMongoClient(MemoryEngine()) as memory_client,
        ):
            sqlite_coll = sqlite_client.db.items
            memory_coll = memory_client.db.items
            for coll in (sqlite_coll, memory_coll):
                await coll.insert_many(_MEMBERSHIP_DOCS)
                await coll.create_index("n")
            for case in _MEMBERSHIP_CASES:
                with self.subTest(case=case):
                    expected = await _membership_cursor(memory_coll, *case).to_list()
                    with patch.object(
                        engine,
                        "_deserialize_document",
                        wraps=engine._deserialize_document,
                    ) as decode:
                        rows = await _membership_cursor(sqlite_coll, *case).to_list()
                    _check_membership_page(rows, expected, decode.call_count, case)


def test_compact_membership_keeps_or_branches_and_multikey_matches():
    with MongoClient(SQLiteEngine()) as client:
        coll = client.db.items
        coll.insert_many([{"_id": 1, "n": 0}, {"_id": 2, "n": 1}])
        assert coll.find({"$or": [{"n": _MEMBERSHIP}, {"_id": 2}]}).sort(
            "_id"
        ).to_list() == [{"_id": 1, "n": 0}, {"_id": 2, "n": 1}]
        spec = {"n": _MEMBERSHIP, "enabled": None}
        assert [doc["_id"] for doc in coll.find(spec).sort("_id")] == [1]
        coll.insert_many([{"_id": 3, "n": [8]}, {"_id": 4, "n": False}])
        assert [doc["_id"] for doc in coll.find(spec).sort("_id")] == [1, 3]
        assert coll.count_documents(spec, skip=1, limit=1) == 1
