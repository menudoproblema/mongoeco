"""Measure ANN index rebuilds before expiry, during expiry and after a purge."""

import functools
import json
import statistics
import tempfile
import time

from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

from mongoeco import MongoClient, SearchIndexModel
from mongoeco.engines import SQLiteEngine, _sqlite_search_runtime as search


expired = 16
sample_size = 512
now = [datetime(2025, 1, 1, tzinfo=UTC)]
with (
    tempfile.TemporaryDirectory() as tmp,
    MongoClient(
        SQLiteEngine(str(Path(tmp) / "cost.db")), now_factory=lambda: now[0]
    ) as client,
):
    coll = client.test.cost
    coll.insert_many(
        [
            {
                "_id": i,
                "vector": [1.0, (i + 1) / 1000.0],
                "expire": now[0] + timedelta(days=(1 if i < expired else 5)),
            }
            for i in range(sample_size)
        ]
    )
    coll.create_index("expire", expireAfterSeconds=0)
    coll.create_search_index(
        SearchIndexModel(
            {
                "fields": [
                    {
                        "type": "vector",
                        "path": "vector",
                        "numDimensions": 2,
                        "similarity": "cosine",
                    }
                ]
            },
            name="vector",
            type="vectorSearch",
        )
    )
    pipeline = [
        {
            "$vectorSearch": {
                "index": "vector",
                "path": "vector",
                "queryVector": [1.0, 0.0],
                "numCandidates": 16,
                "limit": 1,
            }
        }
    ]
    call = search.build_sqlite_vector_backend
    history = []

    @functools.wraps(call)
    def measured(*a, **kw):
        history.append(len(kw["documents"]))
        return call(*a, **kw)

    with patch.object(search, "build_sqlite_vector_backend", measured):
        for name in ["no-vencidos", "16-vencidos", "tras-purga"]:
            if name == "16-vencidos":
                now[0] += timedelta(days=2)
            if (
                name == "tras-purga"
                and coll.count_documents({}) != sample_size - expired
            ):
                msg = "Incorrect number of eligible vectors"
                raise ValueError(msg)
            sample = []
            history.clear()
            for _ in range(8):
                t = time.perf_counter_ns()
                result = list(coll.aggregate(pipeline))
                sample.append(round((time.perf_counter_ns() - t) / 1e6, 3))
                if [doc["_id"] for doc in result] != [
                    0 if name == "no-vencidos" else expired
                ]:
                    msg = f"Unexpected top result for {name}: {result}"
                    raise ValueError(msg)
            print(  # noqa: T201 - JSON Lines output
                json.dumps(
                    {
                        "scenario": name,
                        "queries": 8,
                        "index_build_rows": history,
                        "first_ms": sample[0],
                        "later_median_ms": statistics.median(sample[1:]),
                        "later_p95_nearest_rank_ms": max(sample[1:]),
                    }
                )
            )
