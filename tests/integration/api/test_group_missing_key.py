"""Grouping materializes an absent scalar key before hashing or spilling it."""

import pytest

from mongoeco import MongoClient
from mongoeco.engines import MemoryEngine, SQLiteEngine


@pytest.mark.parametrize("engine_cls", [MemoryEngine, SQLiteEngine])
@pytest.mark.parametrize("dialect", ["7.0", "8.0", "9.0"])
@pytest.mark.parametrize("spill", [False, True])
def test_group_materializes_missing_at_the_key_boundary(engine_cls, dialect, spill):
    engine = engine_cls(aggregation_spill_threshold=1) if spill else engine_cls()
    with MongoClient(engine, mongodb_dialect=dialect) as client:
        coll = client.db.docs
        coll.insert_many([{"_id": 0}, {"_id": 1, "v": None}, {"_id": 2, "v": 0}])
        for expr, expected in (
            ("$v", [(None, [0, 1]), (0, [2])]),
            ("$$REMOVE", [(None, [0, 1, 2])]),
            ({"k": "$v"}, [({"k": None}, [0, 1]), ({"k": 0}, [2])]),
            (
                {"k": "$v", "x": "$absent"},
                [({}, [0]), ({"k": None}, [1]), ({"k": 0}, [2])],
            ),
            (["$v"], [([None], [0, 1]), ([0], [2])]),
            ({"$literal": {}}, [({}, [0, 1, 2])]),
        ):
            groups = coll.aggregate(
                [{"$group": {"_id": expr, "ids": {"$push": "$_id"}}}],
                allowDiskUse=spill,
            )
            assert sorted(
                ((row["_id"], row["ids"]) for row in groups), key=lambda row: row[1][0]
            ) == expected
