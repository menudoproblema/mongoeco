"""Public Decimal128 conversion and numeric width, checked with MongoDB 7/8/9."""

import datetime

import pytest

from mongoeco import MongoClient
from mongoeco.engines import MemoryEngine, SQLiteEngine
from mongoeco.errors import OperationFailure
from mongoeco.types import Decimal128


@pytest.mark.parametrize("engine_cls", [MemoryEngine, SQLiteEngine])
@pytest.mark.parametrize("dialect", ["7.0", "8.0", "9.0"])
def test_decimal_conversion_limits(engine_cls, dialect):
    with MongoClient(engine_cls(), mongodb_dialect=dialect) as client:
        coll = client.db.docs
        coll.insert_one({"_id": 0})
        for target, operation, text, expected in (
            ("int", "$toInt", "12", 12),
            ("int", "$toInt", "-2147483648.9", -(2**31)),
            ("int", "$toInt", "2147483647.9", 2**31 - 1),
            ("long", "$toLong", "9223372036854775807.9", 2**63 - 1),
            ("long", "$toLong", "-9223372036854775808.9", -(2**63)),
            ("double", "$toDouble", "-0.25", -0.25),
        ):
            value = Decimal128(text)
            for expr in (
                {operation: value},
                {"$convert": {"input": value, "to": target}},
            ):
                (row,) = coll.aggregate(
                    [{"$project": {"v": expr, "type": {"$type": expr}}}]
                )
                assert (row["v"], row["type"]) == (expected, target)
        for operator, text in [
            ("$toInt", "2147483648"),
            ("$toInt", "NaN"),
            ("$toLong", "Infinity"),
            ("$toLong", "9223372036854775808"),
            ("$toDouble", "1E-320"),
            ("$toDouble", "1E+500"),
        ]:
            with pytest.raises(OperationFailure) as error:
                list(
                    coll.aggregate([{"$project": {"v": {operator: Decimal128(text)}}}])
                )
            assert error.value.code == _CONVERSION_FAILURE


_CONVERSION_FAILURE = 241


@pytest.mark.parametrize("engine_cls", [MemoryEngine, SQLiteEngine])
def test_decimal_date_and_signaling_nan_take_the_conversion_boundary(engine_cls):
    with MongoClient(engine_cls()) as client:
        coll = client.db.docs
        coll.insert_one({"_id": 0})
        (row,) = coll.aggregate(
            [
                {
                    "$project": {
                        "date": {"$toDate": Decimal128("-1.9")},
                        "number": {
                            "$convert": {
                                "input": Decimal128("sNaN"),
                                "to": "double",
                                "onError": "invalid",
                            }
                        },
                    }
                }
            ]
        )
        assert row["date"] == datetime.datetime.fromtimestamp(
            -0.001, datetime.UTC
        ).replace(tzinfo=None)
        assert row["number"] == "invalid"


@pytest.mark.parametrize("engine_cls", [MemoryEngine, SQLiteEngine])
def test_date_conversion_preserves_extreme_milliseconds_and_rejects_overflow(
    engine_cls,
):
    with MongoClient(engine_cls()) as client:
        coll = client.db.dates
        coll.insert_one({"_id": 0})
        for millis in (-(2**63), 2**63 - 1):
            date = {"$toDate": Decimal128(str(millis))}
            repeat = {"$toDate": date}
            (row,) = coll.aggregate(
                [{"$project": {"_id": 0, "millis": {"$toLong": repeat}}}]
            )
            assert row == {"millis": millis}
        overflow = float(2**64)
        with pytest.raises(OperationFailure) as error:
            list(coll.aggregate([{"$project": {"v": {"$toDate": overflow}}}]))
        assert error.value.code == _CONVERSION_FAILURE
        (row,) = coll.aggregate(
            [
                {
                    "$project": {
                        "v": {
                            "$convert": {
                                "input": overflow,
                                "to": "date",
                                "onError": "outside",
                            }
                        }
                    }
                }
            ]
        )
        assert row["v"] == "outside"
