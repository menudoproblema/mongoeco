"""Work and result equivalence of exact string lookups on a multikey field."""

from random import Random

import pytest

from mongoeco import MongoClient
from mongoeco.core.query_plan import compile_filter
from mongoeco.engines import SQLiteEngine


class ObservedSQLite(SQLiteEngine):
    def __init__(self, path):
        super().__init__(path)
        self.trace = None
        self.ticks = 0

    def _create_sqlite_connection(self):
        conn = super()._create_sqlite_connection()

        def trace(sql):
            if self.trace is not None:
                self.trace.append(sql)

        def progress():
            if self.trace is not None:
                self.ticks += 1
            return 0

        conn.set_trace_callback(trace)
        conn.set_progress_handler(progress, 100)
        return conn

    def observed(self, coll):
        self.trace = []
        self.ticks = 0
        try:
            ids = sorted(row["_id"] for row in coll.find({"tags": "u7"}))
            statements = [sql for sql in self.trace if "FROM documents" in sql]
            assert statements
            steps = [
                row[-1]
                for sql in statements
                for row in self._connection.execute("EXPLAIN QUERY PLAN " + sql)
            ]
            return ids, steps, self.ticks
        finally:
            self.trace = None


def corpus(size):
    docs = [
        {"_id": f"id{i:06d}", "tags": [f"t{i % 50}", f"u{i % 333}"]}
        for i in range(size)
    ]
    docs.extend(
        [
            {"_id": "scalar", "tags": "u7"},
            {"_id": "duplicate", "tags": ["u7", "u7"]},
            {"_id": "missing"},
            {"_id": "null", "tags": None},
            {"_id": "number", "tags": 7},
            {"_id": "different", "tags": "U7"},
        ]
    )
    Random(1).shuffle(docs)  # noqa: S311 - reproducible corpus
    return docs


@pytest.mark.parametrize("dialect", ["7.0", "8.0", "9.0"])
def test_query_returns_same_ids_with_index_without_index_and_without_pushdown(
    dialect, tmp_path, monkeypatch
):
    engine = ObservedSQLite(str(tmp_path / "lookup.sqlite"))
    with MongoClient(engine, mongodb_dialect=dialect) as client:
        coll = client.db.items
        coll.insert_many(corpus(400))
        expected = ["duplicate", "id000007", "id000340", "scalar"]
        unindexed, plain_steps, _ = engine.observed(coll)
        assert unindexed == expected
        assert not any("multikey_entries" in step for step in plain_steps)
        coll.create_index("tags")
        indexed, indexed_steps, _ = engine.observed(coll)
        assert indexed == expected
        with monkeypatch.context() as patch:
            patch.setattr(engine, "_dialect_requires_python_fallback", lambda _: True)
            reference, reference_steps, _ = engine.observed(coll)
        assert reference == expected
        assert not any("multikey_entries" in step for step in reference_steps)
        if dialect == "9.0":
            assert not any("multikey_entries" in step for step in indexed_steps)
        else:
            assert any(
                "type_score=? AND element_key=?" in step for step in indexed_steps
            )
            assert not any("CORRELATED" in step for step in indexed_steps)


def test_doubling_indexed_corpus_does_linear_sqlite_work(tmp_path):
    work = []
    for size in (400, 800):
        engine = ObservedSQLite(str(tmp_path / f"{size}.sqlite"))
        with MongoClient(engine) as client:
            coll = client.db.items
            coll.insert_many(corpus(size))
            coll.create_index("tags")
            ids, _, ticks = engine.observed(coll)
            assert len(ids) == len(range(7, size, 333)) + 2
            work.append(ticks)
    # Include startup/planning overhead and SQLite build variation.
    assert 0 < work[1] < 3 * work[0]


@pytest.mark.parametrize("needle", [None, False, True])
def test_multikey_scalar_and_array_predicate_matches_collection_result(needle):
    engine = SQLiteEngine()
    with MongoClient(engine, mongodb_dialect="7.0") as client:
        coll = client.db.tags
        values = [None, True, False, [None, True], [False], [], "x"]
        coll.insert_many(
            [{"_id": i, "v": v} for i, v in enumerate(values)] + [{"_id": "missing"}]
        )
        query = {"v": needle}
        before = {doc["_id"] for doc in coll.find(query)}
        coll.create_index("v")
        sql, params = engine._translate_query_plan_with_multikey(
            "db", "tags", compile_filter(query)
        )
        assert "multikey_entries" in sql
        rows = engine._connection.execute(
            "SELECT document FROM documents WHERE db_name=? AND coll_name=? AND " + sql,  # noqa: S608 - compiled predicate
            ["db", "tags", *params],
        )
        assert {engine._deserialize_document(raw)["_id"] for (raw,) in rows} == before
        assert {doc["_id"] for doc in coll.find(query)} == before
