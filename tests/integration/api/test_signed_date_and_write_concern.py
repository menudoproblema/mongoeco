"""Public date and write-concern contracts, including the CI standalone oracle."""

import copy
import os

from contextlib import contextmanager
from datetime import UTC, datetime
from uuid import uuid4

import pytest

from bson.decimal128 import Decimal128
from bson.errors import InvalidBSON
from pymongo import DeleteOne, InsertOne, MongoClient as DriverClient
from pymongo.errors import ConfigurationError, InvalidOperation, OperationFailure

from mongoeco import MongoClient
from mongoeco.api import bson_input
from mongoeco.api._async import _collection_insert
from mongoeco.engines import MemoryEngine, SQLiteEngine
from mongoeco.errors import ConnectionFailure, OperationFailure as LocalOperationFailure
from mongoeco.types import TransactionOptions, WriteConcern


_REAL_URI = os.getenv("MONGOECO_REAL_MONGODB_URI")
_BACKENDS = ["memory", "sqlite"] + (["server"] if _REAL_URI else [])
_DATE_STRING_RANGE_ERROR = 18537
_MIN = -(2**63)
_MAX = 2**63 - 1


@contextmanager
def _database(backend, path):
    if backend == "server":
        with DriverClient(_REAL_URI, maxPoolSize=1) as client:
            name = f"mongoeco_phase3_{uuid4().hex}"
            try:
                yield client[name]
            finally:
                client.drop_database(name)
    else:
        with MongoClient(
            MemoryEngine() if backend == "memory" else SQLiteEngine(path)
        ) as client:
            yield client.test


def _insert_dates(collection):
    milliseconds = [_MIN, 0, 900000000000000, 1000000000000000, _MAX]
    collection.insert_many(
        [{"_id": i, "ms": Decimal128(str(n))} for i, n in enumerate(milliseconds)]
    )
    collection.update_many({}, [{"$set": {"when": {"$toDate": "$ms"}}}])
    return milliseconds


@pytest.mark.parametrize("backend", _BACKENDS)
def test_signed_dates_in_sort_group_conversion_and_type(backend, tmp_path):
    with _database(backend, str(tmp_path / "dates.sqlite")) as db:
        coll = db.dates
        values = _insert_dates(coll)
        assert [
            row["_id"]
            for row in coll.find({"when": {"$type": "date"}}, {"_id": 1}).sort(
                "when", 1
            )
        ] == list(range(len(values)))
        assert [
            row["_id"]
            for row in coll.find(
                {"when": {"$lt": datetime(1970, 1, 1, tzinfo=UTC)}}, {"_id": 1}
            )
        ] == [0]
        assert list(
            coll.aggregate(
                [
                    {"$sort": {"when": 1}},
                    {
                        "$group": {
                            "_id": None,
                            "lo": {"$min": "$when"},
                            "hi": {"$max": "$when"},
                            "ordered": {"$push": {"$toLong": "$when"}},
                        }
                    },
                    {
                        "$project": {
                            "_id": 0,
                            "lo": {"$toLong": "$lo"},
                            "hi": {"$toLong": "$hi"},
                            "ordered": 1,
                        }
                    },
                ]
            )
        ) == [{"lo": _MIN, "hi": _MAX, "ordered": values}]
        for i, expected in ((0, _MIN), (len(values) - 1, _MAX)):
            project = {
                "cmp": {"$cmp": ["$when", datetime(1970, 1, 1, tzinfo=UTC)]},
                "type": {"$type": "$when"},
                "sum": {
                    "$toLong": {
                        "$dateAdd": {
                            "startDate": "$when",
                            "unit": "millisecond",
                            "amount": 0,
                        }
                    }
                },
                "diff": {
                    "$dateDiff": {
                        "startDate": "$when",
                        "endDate": "$when",
                        "unit": "millisecond",
                    }
                },
            }
            assert list(
                coll.aggregate([{"$match": {"_id": i}}, {"$project": project}])
            ) == [
                {
                    "_id": i,
                    "cmp": -1 if expected < 0 else 1,
                    "type": "date",
                    "sum": expected,
                    "diff": 0,
                }
            ]
            for expr in (
                {"$toString": "$when"},
                {"$convert": {"input": "$when", "to": "string", "onError": "outside"}},
            ):
                with pytest.raises(OperationFailure) as error:
                    list(
                        coll.aggregate(
                            [{"$match": {"_id": i}}, {"$project": {"s": expr}}]
                        )
                    )
                assert error.value.code == _DATE_STRING_RANGE_ERROR
            with pytest.raises(InvalidBSON):
                coll.find_one(i)


@pytest.mark.parametrize("backend", _BACKENDS)
def test_four_digit_years_across_python_datetime_boundary(backend, tmp_path):
    with _database(backend, str(tmp_path / "calendar.sqlite")) as db:
        coll = db.calendar
        coll.insert_one({"_id": 0})
        year_zero = -62167219200000
        day_millis = 86_400_000
        for ms, iso in (
            (year_zero, "0000-01-01T00:00:00.000Z"),
            (year_zero + 59 * day_millis, "0000-02-29T00:00:00.000Z"),
            (-62135596800001, "0000-12-31T23:59:59.999Z"),
            (-62135596800000, "0001-01-01T00:00:00.000Z"),
        ):
            expression = {"$toString": {"$toDate": Decimal128(str(ms))}}
            assert list(coll.aggregate([{"$project": {"text": expression}}])) == [
                {"_id": 0, "text": iso}
            ]
        for ms in (year_zero - 1, 253402300800000):
            expression = {"$toString": {"$toDate": Decimal128(str(ms))}}
            with pytest.raises(OperationFailure) as error:
                list(coll.aggregate([{"$project": {"text": expression}}]))
            assert error.value.code == _DATE_STRING_RANGE_ERROR


def test_reopened_extreme_dates_project_to_original_signed_integer(tmp_path):
    path = str(tmp_path / "dates.sqlite")
    with _database("sqlite", path) as db:
        values = _insert_dates(db.dates)
    with _database("sqlite", path) as reopened:
        rows = reopened.dates.aggregate(
            [{"$sort": {"when": 1}}, {"$project": {"ms": {"$toLong": "$when"}}}]
        )
        assert [row["ms"] for row in rows] == values


@pytest.mark.parametrize("backend", _BACKENDS)
def test_unacknowledged_frames_preserve_effects_and_python_result_protocol(
    backend, tmp_path
):
    with _database(backend, str(tmp_path / "writes.sqlite")) as db:
        coll = db.create_collection("items", validator={"valid": True})
        concern = type(coll.write_concern)(w=0)
        assert not concern.acknowledged
        unack = coll.with_options(write_concern=concern)
        for ordered in (True, False):
            ids = [f"{ordered}-{i}" for i in range(3)]
            result = unack.insert_many(
                [{"_id": k, "valid": i != 1} for i, k in enumerate(ids)],
                ordered=ordered,
            )
            assert result.inserted_ids == ids
            assert not result.acknowledged
            persisted = sorted(row["_id"] for row in coll.find({"_id": {"$in": ids}}))
            assert persisted == ([ids[0]] if ordered else [ids[0], ids[2]])

        results = (
            (unack.update_one({}, {"$inc": {"v": "text"}}), "matched_count"),
            (unack.delete_one({"_id": "absent"}), "deleted_count"),
            (unack.bulk_write([InsertOne({"_id": "invalid"})]), "inserted_count"),
        )
        for result, counter in results:
            other = copy.copy(result)
            assert result is not other
            assert result != other
            alias = result
            assert result == alias
            assert {result: 1}[result] == 1
            assert "acknowledged=False" in repr(result)
            with pytest.raises(InvalidOperation):
                getattr(result, counter)
        assert not unack.insert_one({"_id": "invalid"}).acknowledged
        assert coll.find_one("invalid") is None
        with pytest.raises(TypeError):
            unack.update_one([], {"$set": {"valid": True}})


def test_unacknowledged_transaction_option_rejected():
    with pytest.raises(ConfigurationError):
        TransactionOptions(write_concern=WriteConcern(w=0))


@pytest.mark.parametrize("backend", ["memory", "sqlite"])
def test_unacknowledged_server_execution_failure_without_numeric_code(
    backend, tmp_path
):
    with _database(backend, str(tmp_path / "writes.sqlite")) as db:
        coll = db.items
        coll.insert_one({"_id": 1, "x": "text"})
        query = {"$where": "this.x < 5"}
        with pytest.raises(OperationFailure) as err:
            coll.update_one(query, {"$set": {"touched": True}})
        assert err.value.code is None
        result = coll.with_options(write_concern=WriteConcern(w=0)).update_one(
            query, {"$set": {"touched": True}}
        )
        assert not result.acknowledged
        assert coll.find_one(1) == {"_id": 1, "x": "text"}


def test_extended_date_arithmetic_preserves_boundaries_and_errors():
    with MongoClient(MemoryEngine()) as client:
        coll = client.test.bounds
        coll.insert_one({"_id": 0})
        start = {"$toDate": Decimal128(str(_MIN))}
        end = {"$toDate": Decimal128(str(_MAX))}

        def evaluate(expression):
            (row,) = coll.aggregate([{"$project": {"value": expression}}])
            return row["value"]

        def add(value, unit, amount):
            return {"$dateAdd": {"startDate": value, "unit": unit, "amount": amount}}

        def diff(unit, **options):
            return {
                "$dateDiff": {
                    "startDate": start,
                    "endDate": end,
                    "unit": unit,
                    **options,
                }
            }

        assert evaluate({"$toLong": add(start, "millisecond", _MAX)}) == -1
        assert evaluate({"$toLong": add(start, "second", 1)}) == _MIN + 1000
        for expression, code in (
            (add(end, "millisecond", 1), 159),
            (add(end, "month", 1), 241),
            (diff("millisecond"), 5166308),
            (diff("year"), 241),
            (diff("hour", timezone="America/New_York"), 241),
            ({"$year": end}, 241),
        ):
            with pytest.raises(OperationFailure) as error:
                evaluate(expression)
            assert error.value.code == code


def test_unacknowledged_server_errors_and_transport_failures_across_frames(monkeypatch):
    class RejectMiddle(MemoryEngine):
        async def insert_document(self, db_name, coll_name, document, **options):
            if document["_id"] == "network":
                message = "connection lost"
                raise ConnectionFailure(message)
            if document["_id"] == "bad":
                message = "server rejected insert"
                raise LocalOperationFailure(message)
            return await super().insert_document(
                db_name, coll_name, document, **options
            )

        async def insert_documents(self, db_name, coll_name, documents, **options):
            if documents[0]["_id"] == "bad":
                message = "server rejected frame"
                raise LocalOperationFailure(message)
            return await super().insert_documents(
                db_name, coll_name, documents, **options
            )

    monkeypatch.setattr(_collection_insert, "MAX_WRITE_BATCH_COUNT", 1)
    with MongoClient(RejectMiddle()) as client:
        for ordered in (True, False):
            coll = client.test[str(ordered)]
            w0 = coll.with_options(write_concern=WriteConcern(w=0))
            result = w0.insert_many(
                [{"_id": i} for i in ("first", "bad", "last")], ordered=ordered
            )
            assert not result.acknowledged
            assert sorted(row["_id"] for row in coll.find({})) == (
                ["first"] if ordered else ["first", "last"]
            )
            assert not w0.insert_one({"_id": "bad"}).acknowledged
            with pytest.raises(ConnectionFailure):
                w0.insert_one({"_id": "network"})
            with pytest.raises(LocalOperationFailure):
                coll.insert_one({"_id": "bad"})


def test_client_copy_failure_is_not_an_unacknowledged_server_reply():
    class CannotCopy(dict):
        def __deepcopy__(self, memo):
            message = "consumer copy hook failed"
            raise LocalOperationFailure(message)

    with MongoClient(MemoryEngine()) as client:
        coll = client.test.rows.with_options(write_concern=WriteConcern(w=0))
        with pytest.raises(LocalOperationFailure, match="consumer copy hook failed"):
            coll.insert_many([CannotCopy(_id=1)])
        assert list(coll.find({})) == []


@pytest.mark.parametrize("route", ["insert_many", "bulk"])
def test_ordered_unacknowledged_intermediate_frame_rejection_stops_later_families(
    monkeypatch, route
):
    # Force the server's envelope rejection on a small in-memory batch.
    monkeypatch.setattr(bson_input, "MAX_INTERNAL_DOCUMENT_BYTES", 255)
    with MongoClient(MemoryEngine()) as client:
        coll = client.test.rows
        coll.insert_one({"_id": "keep"})
        w0 = coll.with_options(write_concern=WriteConcern(w=0))
        docs = [{"_id": "small"}, {"_id": "large", "v": "x" * 512}]
        if route == "insert_many":
            result = w0.insert_many(docs)
        else:
            result = w0.bulk_write(
                [*(InsertOne(doc) for doc in docs), DeleteOne({"_id": "keep"})]
            )
        assert not result.acknowledged
        assert list(coll.find({})) == [{"_id": "keep"}]
