"""Linear fill uses the sort coordinate, including Date and Decimal128 axes."""

from datetime import UTC, datetime, timedelta

import pytest

from mongoeco import MongoClient
from mongoeco.engines import MemoryEngine, SQLiteEngine
from mongoeco.errors import OperationFailure
from mongoeco.types import Decimal128


_DUPLICATE_SORT_COORDINATE = 6050106


@pytest.mark.parametrize("engine_cls", [MemoryEngine, SQLiteEngine])
@pytest.mark.parametrize("dialect", ["7.0", "8.0", "9.0"])
def test_fill_by_position_and_type(engine_cls, dialect):
    with MongoClient(engine_cls(), mongodb_dialect=dialect) as client:
        coll = client.db.docs
        date = datetime(2026, 1, 1, tzinfo=UTC)
        for coords, vals, expected, typ in (
            ([0, 1, 10], [0, None, 10], "1.0", "double"),
            (
                [date + timedelta(days=n) for n in (0, 1, 10)],
                [0, None, 10],
                "1.0",
                "double",
            ),
            ([Decimal128("0"), 1, 10], [0, None, 10], "1", "decimal"),
            ([0, 1, 10], [5, None, Decimal128("9")], "5.4", "decimal"),
        ):
            coll.delete_many({})
            coll.insert_many(
                [
                    {"_id": i, "x": x, "y": y}
                    for i, (x, y) in enumerate(zip(coords, vals, strict=True))
                ]
            )
            for direction in (1, -1):
                sort = {"x": direction}
                for stage in (
                    {"$fill": {"sortBy": sort, "output": {"y": {"method": "linear"}}}},
                    {
                        "$setWindowFields": {
                            "sortBy": sort,
                            "output": {"y": {"$linearFill": "$y"}},
                        }
                    },
                ):
                    (row,) = coll.aggregate(
                        [
                            stage,
                            {"$match": {"_id": 1}},
                            {"$set": {"t": {"$type": "$y"}}},
                        ]
                    )
                    assert row["t"] == typ
                    assert str(row["y"]) == expected


@pytest.mark.parametrize("engine_cls", [MemoryEngine, SQLiteEngine])
def test_fill_partition_duplicates_missing_and_value_expressions(engine_cls):
    with MongoClient(engine_cls()) as client:
        coll = client.db.docs
        coll.insert_many([{"_id": 1, "x": 1, "p": "a"}, {"_id": 2, "x": 1, "p": "b"}])
        stage = {"sortBy": {"x": 1}, "output": {"y": {"method": "linear"}}}
        with pytest.raises(OperationFailure) as error:
            list(coll.aggregate([{"$fill": stage}]))
        assert error.value.code == _DUPLICATE_SORT_COORDINATE
        stage["partitionByFields"] = ["p"]
        assert [r["y"] for r in coll.aggregate([{"$fill": stage}])] == [None, None]
        assert [
            r["y"]
            for r in coll.aggregate([{"$fill": {"output": {"y": {"value": "$p"}}}}])
        ] == ["a", "b"]


def test_moving_average_retains_decimal_precision_and_ignores_nonnumeric_inputs():
    with MongoClient(MemoryEngine()) as client:
        coll = client.db.docs
        values = [None, 1, 1.1, "ignored", Decimal128("2"), 3.1]
        coll.insert_many([{"_id": i, "v": v} for i, v in enumerate(values)])
        rows = list(
            coll.aggregate(
                [
                    {
                        "$setWindowFields": {
                            "sortBy": {"_id": 1},
                            "output": {"a": {"$expMovingAvg": {"input": "$v", "N": 2}}},
                        }
                    }
                ]
            )
        )
        assert [row["a"] for row in rows[:4]] == [
            None,
            1.0,
            1.0666666666666667,
            1.0666666666666667,
        ]
        assert [str(row["a"]) for row in rows[4:]] == [
            "1.688888888888888888888888888888889",
            "2.629629629629629629629629629629630",
        ]
