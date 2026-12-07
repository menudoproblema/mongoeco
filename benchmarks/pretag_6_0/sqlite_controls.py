"""Check 10,000-document inserts and range/count reads against known results."""

import argparse
import csv
import shutil
import sys
import time

from pathlib import Path
from tempfile import TemporaryDirectory

from sqlite_pre_release import seed

from mongoeco import MongoClient
from mongoeco.engines import SQLiteEngine


def reads(coll, case):
    start = time.perf_counter_ns()
    if case == "estimated_count":
        result = coll.estimated_document_count()
        return result, None, (time.perf_counter_ns() - start) / 1e6
    end = 4200
    cursor = coll.find({"k": {"$gte": 4000, "$lt": end}})
    if case == "range_sort_limit":
        cursor = cursor.sort("k", -1).limit(10)
    it = iter(cursor)
    first = next(it)
    first_ms = (time.perf_counter_ns() - start) / 1e6
    keys = [first["k"], *(row["k"] for row in it)]
    total_ms = (time.perf_counter_ns() - start) / 1e6
    expected = (
        list(range(end - 1, end - 11, -1))
        if case == "range_sort_limit"
        else list(range(4000, end))
    )
    if (keys if case == "range_sort_limit" else sorted(keys)) != expected:
        msg = f"{case} returned incorrect keys"
        raise ValueError(msg)
    return len(keys), first_ms, total_ms


def check(label, trial, output):
    base = Path(f"seed-{label}.db")
    seed(base)
    fixture_size = 8000
    batch_size = 10000
    with TemporaryDirectory() as temp_dir:
        path = Path(temp_dir)
        with MongoClient(SQLiteEngine(path / "batch.db")) as client:
            coll = client.db.rows
            docs = [
                {"_id": i, "value": i, "tags": [i, i + 1]} for i in range(batch_size)
            ]
            start = time.perf_counter_ns()
            ids = coll.insert_many(docs).inserted_ids
            duration = (time.perf_counter_ns() - start) / 1e6
            count = coll.count_documents({})
            if count != batch_size or ids != list(range(batch_size)):
                msg = "Batch response or persisted count differs"
                raise ValueError(msg)
            output.writerow(
                (
                    label,
                    trial,
                    "insert_many_10000",
                    "new_file",
                    count,
                    "",
                    f"{duration:.3f}",
                )
            )
        for case in ("range", "range_sort_limit", "estimated_count"):
            shutil.copyfile(base, path / "reads.db")
            with MongoClient(SQLiteEngine(path / "reads.db")) as client:
                for phase in ("cold", "warm"):
                    count, first, full = reads(client.db.rows, case)
                    if case == "estimated_count" and count != fixture_size:
                        msg = f"Estimated {count} rows, expected {fixture_size}"
                        raise ValueError(msg)
                    output.writerow(
                        (
                            label,
                            trial,
                            case,
                            phase,
                            count,
                            f"{first:.3f}" if first is not None else "",
                            f"{full:.3f}",
                        )
                    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("label")
    parser.add_argument("trial", type=int, choices=range(1, 8))
    args = parser.parse_args()
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(
        ("revision", "trial", "case", "phase", "size", "first_ms", "total_ms")
    )
    check(args.label, args.trial, writer)
