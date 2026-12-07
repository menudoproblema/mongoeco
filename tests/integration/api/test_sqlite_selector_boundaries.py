import sqlite3

import pytest

from mongoeco import MongoClient, SearchIndexModel
from mongoeco.compat.base import MongoDialect70
from mongoeco.engines import SQLiteEngine


@pytest.mark.parametrize(
    ["pattern", "options", "expected"],
    [
        ("^foo.*$", "", [0, 2, 4]),
        ("^foo.*$", "s", [0, 1, 2, 4]),
        ("^foo$", "m", [0, 1, 2]),
        ("^FOO$", "i", [0, 2]),
        ("^foo$", "", [0, 2]),
        ("foo$", "", [0, 2]),
        (r"^foo\.$", "", [4]),
        ("^absent.*$", "", []),
    ],
)
def test_regex_selection_and_mutation_share_multiline_semantics(
    pattern, options, expected
):
    with MongoClient(SQLiteEngine()) as client:
        coll = client.db.items
        coll.insert_many(
            [
                {"_id": i, "arr": [value]}
                for i, value in enumerate(["foo", "foo\nbar", "foo\n", "other", "foo."])
            ]
        )
        query = {"arr": {"$elemMatch": {"$regex": pattern, "$options": options}}}
        assert [row["_id"] for row in coll.find(query).sort("_id")] == expected
        assert coll.update_many(
            query, {"$set": {"checked": True}}
        ).modified_count == len(expected)
        assert [
            row["_id"] for row in coll.find({"checked": True}).sort("_id")
        ] == expected
        assert coll.delete_many(query).deleted_count == len(expected)
        assert [row["_id"] for row in coll.find().sort("_id")] == [
            i for i in range(5) if i not in expected
        ]


def test_custom_dialect_controls_first_match_and_mutations():
    class FoldedDialect(MongoDialect70):
        def values_equal(self, left, right):
            if type(left) is str and type(right) is str:
                return left.casefold() == right.casefold()
            return super().values_equal(left, right)

    with MongoClient(SQLiteEngine(), mongodb_dialect=FoldedDialect()) as client:
        coll = client.db.items
        coll.insert_many([{"_id": 0, "k": "a"}, {"_id": 1, "k": "A"}])
        coll.create_index("k")
        query = {"k": "A"}
        assert (
            coll.find(query).limit(1).explain()["details"]["pushdown"]["mode"]
            == "python"
        )
        assert [r["_id"] for r in coll.find(query).sort("_id").limit(1)] == [0]
        assert coll.find_one({"k": "a"})["k"].lower() == "a"
        assert coll.update_many(query, {"$set": {"hit": True}}).modified_count == len(
            ["a", "A"]
        )
        assert coll.delete_many(query).deleted_count == len(["a", "A"])


def test_search_loads_all_matching_storage_keys_with_a_small_sql_variable_budget():
    engine = SQLiteEngine()
    with MongoClient(engine) as client:
        coll = client.db.items
        count = 60
        coll.insert_many([{"_id": i, "title": "Ada"} for i in range(count)])
        coll.create_search_index(
            SearchIndexModel(
                {
                    "mappings": {
                        "dynamic": False,
                        "fields": {"title": {"type": "string"}},
                    }
                },
                name="titles",
            )
        )
        stage = {
            "$search": {"index": "titles", "text": {"path": "title", "query": "ada"}}
        }
        conn = engine._connection
        old = conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 18)
        try:
            assert [
                r["_id"] for r in coll.aggregate([stage, {"$sort": {"_id": 1}}])
            ] == list(range(count))
        finally:
            conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, old)


@pytest.mark.parametrize("dialect", ["7.0", "8.0", "9.0"])
def test_first_match_respects_budget_and_explicit_order(dialect):
    engine = SQLiteEngine()
    with MongoClient(engine, mongodb_dialect=dialect) as client:
        coll = client.db.items
        coll.insert_many(
            [
                {"_id": 3, "k": [3, 10], "name": "a"},
                {"_id": 10, "k": 10, "name": "A"},
                {"_id": 50, "k": -1, "name": "z"},
            ]
        )
        coll.create_index("k")
        conn = engine._connection
        old = conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 18)
        try:
            for width in [15, 16, 20, 400]:
                query = {"k": {"$in": [*range(width), 3, 10]}}
                assert coll.find_one(query)["_id"] in {3, 10}
                assert coll.find_one(query, sort=[("_id", -1)])["_id"] == max(3, 10)
                assert coll.update_one(query, {"$inc": {"n": 1}}).matched_count == 1
            query = {"_id": {"$in": [3, 10, 3]}, "name": "A"}
            docs = coll.find(query, collation={"locale": "en", "strength": 1})
            assert [r["_id"] for r in docs.sort("_id")] == [3, 10]
            assert coll.delete_one({"k": {"$in": list(range(20))}}).deleted_count == 1
            assert coll.count_documents({"k": 10}) == 1
            assert coll.find_one(50)["k"] == -1
        finally:
            conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, old)


@pytest.mark.parametrize("array", [False, True])
def test_regex_suffix_checks_bytes_after_embedded_nul(array):
    values = ["foo\0tail", "foo\n\0tail", "\0foo", "\0foo\n", "foo\n"]
    with MongoClient(SQLiteEngine()) as client:
        coll = client.db.items
        coll.insert_many(
            [
                {"_id": i, "v": [value] if array else value}
                for i, value in enumerate(values)
            ]
        )
        regex = {"$regex": "foo$"}
        query = {"v": {"$elemMatch": regex} if array else regex}
        expected = [2, 3, 4]
        assert [row["_id"] for row in coll.find(query).sort("_id")] == expected
        assert coll.update_many(query, {"$set": {"seen": True}}).modified_count == len(
            expected
        )
        assert coll.delete_many(query).deleted_count == len(expected)
        assert [row["_id"] for row in coll.find().sort("_id")] == [0, 1]


@pytest.mark.parametrize(
    ["budget", "query"],
    [(5, {"k": "alpha"}), (8, {"k": {"$regex": "ha$"}})],
)
def test_cold_selector_and_explain_respect_the_complete_statement_budget(budget, query):
    engine = SQLiteEngine()
    with MongoClient(engine) as client:
        coll = client.db.items
        coll.insert_many([{"_id": 1, "k": "alpha"}, {"_id": 2, "k": "beta"}])
        coll.create_index("k")
        conn = engine._connection
        old = conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, budget)
        try:
            plan = coll.find(query).explain()["details"]["pushdown"]
            assert plan["mode"] == "python"
            assert plan["usesSqlRuntime"] is False
            assert coll.find_one(query) == {"_id": 1, "k": "alpha"}
            assert coll.find_one({"k": "missing"}) is None
            assert list(coll.find(query)) == [{"_id": 1, "k": "alpha"}]
        finally:
            conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, old)
