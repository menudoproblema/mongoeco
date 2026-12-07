"""Public behavior of the bounded local predicate language."""

import pytest

from mongoeco import MongoClient
from mongoeco.engines import MemoryEngine, SQLiteEngine
from mongoeco.errors import OperationFailure
from mongoeco.types import Decimal128


@pytest.mark.parametrize("engine", [MemoryEngine, SQLiteEngine])
def test_local_scalar_truth_table(engine):
    with MongoClient(engine()) as client:
        c = client.db.docs
        c.insert_many(
            [
                {"_id": 1, "n": 3000000000, "a": 0, "b": 5, "flag": True},
                {"_id": 2, "n": -5, "a": None, "items": [None]},
                {"_id": 3, "n": Decimal128("9007199254740993"), "items": []},
            ]
        )
        for expression, expected in (
            ("this.n == 3000000000", [1]),
            ("this.n == -5", [2]),
            ("this.n == +9007199254740993", [3]),
            ("this.n == 9007199254740992", []),
            ("(this.a or this.b) == 5", [1]),
            ("(this.flag and this.n) == 3000000000", [1]),
            ("this.flag == 1", [1]),
            ("this.items[0] == None", [2]),
            ("this.missing != None", []),
            ("not this.missing.nested", [1, 2, 3]),
        ):
            assert (
                sorted(doc["_id"] for doc in c.find({"$where": expression})) == expected
            ), expression
        for rejected in (
            "this.items[-1]",
            "this.n + 1",
            "-this.n",
            "this.n ==",
            " or ".join(["this.flag"] * 64),
        ):
            with pytest.raises(ValueError, match=r"\$where"):
                list(c.find({"$where": rejected}))

        for expression, message in (
            ("this.items", "requires a scalar operand"),
            ("this.n[0]", "does not address a document field or array element"),
        ):
            with pytest.raises(OperationFailure, match=message):
                list(c.find({"$where": expression}))
