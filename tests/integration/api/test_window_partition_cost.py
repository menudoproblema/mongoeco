"""Cumulative window operators process each partition once per output."""

from collections import Counter
from functools import wraps

import pytest

from mongoeco import MongoClient
from mongoeco.core.aggregation import grouping_stages
from mongoeco.engines import MemoryEngine, SQLiteEngine


@pytest.mark.parametrize("engine_cls", [MemoryEngine, SQLiteEngine])
@pytest.mark.parametrize("size", [80, 160, 320])
def test_window_kernels_visit_each_partition_once(engine_cls, size, monkeypatch):
    visits = Counter()
    calls = Counter()

    def measured(function):
        @wraps(function)
        def run(rows, *args, **kwargs):
            calls[function.__name__] += 1
            visits[function.__name__] += len(rows)
            return function(rows, *args, **kwargs)

        return run

    names = ("_apply_locf_fill", "_apply_linear_fill", "_apply_exp_moving_avg")
    for name in names:
        monkeypatch.setattr(
            grouping_stages, name, measured(getattr(grouping_stages, name))
        )
    with MongoClient(engine_cls()) as client:
        coll = client.db.docs
        coll.insert_many([{"_id": i, "p": i % 2, "v": i} for i in range(size)])
        rows = list(
            coll.aggregate(
                [
                    {
                        "$setWindowFields": {
                            "partitionBy": "$p",
                            "sortBy": {"_id": 1},
                            "output": {
                                "carry": {"$locf": "$v"},
                                "linear": {"$linearFill": "$v"},
                                "avg": {"$expMovingAvg": {"input": "$v", "N": 3}},
                            },
                        }
                    }
                ]
            )
        )
        assert len(rows) == size
        assert all(r["carry"] == r["linear"] == r["v"] for r in rows)
    assert calls == dict.fromkeys(names, 2)
    assert visits == dict.fromkeys(names, size)
