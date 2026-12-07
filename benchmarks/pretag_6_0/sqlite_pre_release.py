"""Measure public SQLite selectors and the first FTS query after reopening.

Run in an empty scratch directory with PYTHONPATH pointing at one checkout's src.
Each invocation of 'sample LABEL ROUND' writes 33 JSON lines to stdout.
'summarize' reads those files and emits CSV with seven samples per scenario.
"""

from __future__ import annotations

import argparse
import csv
import json
import shutil
import sqlite3
import sys
import time

from collections import defaultdict
from contextlib import closing
from pathlib import Path
from statistics import median
from unittest.mock import patch

from mongoeco import MongoClient, SearchIndexModel
from mongoeco.engines import SQLiteEngine


_HIT_ID = 7
_PLAN_QUERY_LIMIT = 8


def scenarios():
    """Yield the selectors without depending on a particular engine revision."""
    for key in (7, -1):
        for op in ("find", "find_one", "count", "update", "replace", "delete"):
            yield f"{op}_id_{key}", op, {"_id": key}, False
    for length in (15, 16, 20, 400):
        for kind in ("int", "sort", "conjunct", "float", "missing"):
            field = {"float": "f", "missing": "sparse"}.get(kind, "k")
            values = (
                [i / 2 for i in range(length)]
                if kind == "float"
                else list(range(length))
            )
            query = {field: {"$in": values}}
            if kind == "conjunct":
                query["text"] = "hay"
            yield f"in_{length}_{kind}", "find", query, kind == "sort"
    search = {"index": "textidx", "text": {"query": "needle", "path": "text"}}
    yield "first_fts", "search", {"$search": search}, False


def seed(path):
    if path.exists():
        return
    with MongoClient(SQLiteEngine(path)) as client:
        rows = client.db.rows
        rows.insert_many(
            [
                {
                    "_id": i,
                    "k": i,
                    "f": i / 2,
                    "text": "needle" if i == _HIT_ID else "hay",
                    **({"sparse": i} if i % 100 else {}),
                }
                for i in range(8000)
            ]
        )
        rows.create_search_index(
            SearchIndexModel(
                {
                    "mappings": {
                        "dynamic": False,
                        "fields": {"text": {"type": "string"}},
                    }
                },
                name="textidx",
            )
        )


def operate(coll, op, query, sort):
    tic = time.perf_counter_ns()
    first_ms = None
    if op in ("find", "search"):
        cursor = coll.aggregate([query]) if op == "search" else coll.find(query)
        if sort:
            cursor = cursor.sort("_id", -1)
        iterator = iter(cursor)
        first = next(iterator, None)
        first_ms = (time.perf_counter_ns() - tic) / 1e6
        size = int(first is not None) + sum(1 for _ in iterator)
    elif op == "find_one":
        size = int(coll.find_one(query) is not None)
    elif op == "count":
        size = coll.count_documents(query)
    elif op == "update":
        size = coll.update_one(query, {"$set": {"k": 7}}).matched_count
    elif op == "replace":
        size = coll.replace_one(
            query, {"_id": 7, "k": 7, "f": 3.5, "text": "needle", "sparse": 7}
        ).matched_count
    else:
        size = coll.delete_one(query).deleted_count
    ms = (time.perf_counter_ns() - tic) / 1e6
    if op == "search" and (first is None or first["_id"] != _HIT_ID):
        msg = f"Expected text match at ID {_HIT_ID}"
        raise ValueError(msg)
    if op == "delete" and size:
        coll.insert_one({"_id": 7, "k": 7, "f": 3.5, "text": "needle", "sparse": 7})
    return {"first_ms": first_ms, "ms": ms, "size": size}


def measure_work(path, op, query, sort):
    work = dict.fromkeys(("steps100", "decoded", "statements"), 0)
    queries = []
    connect = sqlite3.connect
    deserialize = SQLiteEngine._deserialize_document

    def trace(sql):
        work["statements"] += 1
        if (
            sql.lstrip().upper().startswith("SELECT")
            and "documents" in sql
            and len(queries) < _PLAN_QUERY_LIMIT
        ):
            queries.append(sql)

    def progress():
        work["steps100"] += 1
        return 0

    def open_connection(*args, **kwargs):
        conn = connect(*args, **kwargs)
        conn.set_trace_callback(trace)
        conn.set_progress_handler(progress, 100)
        return conn

    def decode(engine, *args, **kwargs):
        work["decoded"] += 1
        return deserialize(engine, *args, **kwargs)

    counters = []
    cold_queries = []
    with (
        patch.object(sqlite3, "connect", open_connection),
        patch.object(SQLiteEngine, "_deserialize_document", decode),
        MongoClient(SQLiteEngine(path)) as client,
    ):
        for iteration in range(2):
            work.update(steps100=0, decoded=0, statements=0)
            queries.clear()
            operate(client.db.rows, op, query, sort)
            counters.append(work.copy())
            if iteration == 0:
                cold_queries = queries.copy()
    plans = set()
    with closing(connect(path)) as observer:
        for sql in cold_queries:
            plans.update(
                row[3] for row in observer.execute("EXPLAIN QUERY PLAN " + sql)
            )
    return {"cold_work": counters[0], "warm_work": counters[1], "plans": sorted(plans)}


def sample(label, trial, selected):
    base = Path(f"seed-{label}.db")
    path = Path(f"sample-{label}.db")
    seed(base)
    for case, op, query, sort in scenarios():
        if selected and case not in selected:
            continue
        shutil.copyfile(base, path)
        with MongoClient(SQLiteEngine(path)) as client:
            cold, warm = (operate(client.db.rows, op, query, sort) for _ in range(2))
        result = measure_work(path, op, query, sort)
        print(  # noqa: T201 - JSON Lines output of the benchmark CLI
            json.dumps(
                dict(
                    label=label, trial=trial, case=case, cold=cold, warm=warm, **result
                )
            ),
            flush=True,
        )


def expected_size(case):
    if case == "first_fts" or case.endswith("_id_7"):
        return 1
    if case.endswith("_id_-1"):
        return 0
    _, number, variant = case.split("_")
    size = int(number)
    if variant == "conjunct":
        return size - 1
    if variant == "missing":
        return size - (size + 99) // 100
    return size


def compact_plan(lines):
    """Preserve distinct plan details, abbreviating long numbered SQL subqueries."""
    prefix = "CORRELATED SCALAR SUBQUERY "
    ids = sorted(
        int(line.removeprefix(prefix)) for line in lines if line.startswith(prefix)
    )
    other = [line for line in lines if not line.startswith(prefix)]
    if ids:
        if ids == list(range(ids[0], ids[-1] + 1)):
            other.append(f"{prefix}{ids[0]}..{ids[-1]}")
        else:
            other.extend(f"{prefix}{number}" for number in ids)
    return " | ".join(sorted(other))


def summarize(files, selected):
    groups = defaultdict(list)
    for path in files:
        for line in path.read_text().splitlines():
            row = json.loads(line)
            for phase in ("cold", "warm"):
                groups[row["label"], row["case"], phase].append(
                    (int(row["trial"]), row)
                )
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(
        (
            "revision",
            "case",
            "phase",
            "size",
            "samples",
            "first_median_ms",
            "first_p95_ms",
            "total_median_ms",
            "total_p95_ms",
            "decoded",
            "statements",
            "vm_callbacks_100",
            "first_ms_by_round",
            "total_ms_by_round",
            "cold_plan_details",
        )
    )
    valid_cases = set(selected) if selected else {case for case, *_ in scenarios()}
    for label in {key[0] for key in groups}:
        observed = {case for item_label, case, _ in groups if item_label == label}
        if observed != valid_cases:
            msg = f"{label} scenario mismatch: {observed ^ valid_cases}"
            raise ValueError(msg)
    for (label, case, phase), trials in sorted(groups.items()):
        trials.sort(key=lambda pair: pair[0])
        if [trial for trial, _ in trials] != list(range(1, 8)):
            msg = f"{label}/{case} requires rounds 1 through 7"
            raise ValueError(msg)
        rows = [row for _, row in trials]
        if any(row[phase]["size"] != expected_size(case) for row in rows):
            msg = f"{label}/{case} cardinality mismatch"
            raise ValueError(msg)
        plans = {compact_plan(row["plans"]) for row in rows}
        if len(plans) != 1:
            msg = f"{label}/{case} plans differ by round"
            raise ValueError(msg)
        first = [
            row[phase]["first_ms"] for row in rows if row[phase]["first_ms"] is not None
        ]
        total = [row[phase]["ms"] for row in rows]
        metrics = (
            [f"{value:.3f}" for value in (median(first), max(first))]
            if first
            else ["", ""]
        )
        metrics.extend(f"{value:.3f}" for value in (median(total), max(total)))
        counters = []
        for field in ("decoded", "statements", "steps100"):
            values = [row[f"{phase}_work"][field] for row in rows]
            counters.append(
                str(values[0]) if len(set(values)) == 1 else "/".join(map(str, values))
            )
        durations = [
            "/".join(f"{value:.3f}" for value in series) for series in (first, total)
        ]
        writer.writerow(
            (
                label,
                case,
                phase,
                expected_size(case),
                len(rows),
                *metrics,
                *counters,
                *durations,
                plans.pop() if phase == "cold" else "",
            )
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    measure = commands.add_parser("sample")
    measure.add_argument("label")
    measure.add_argument("trial", type=int, choices=range(1, 8))
    collect = commands.add_parser("summarize")
    collect.add_argument("files", nargs="+", type=Path)
    for command in (measure, collect):
        command.add_argument(
            "--case", action="append", choices=[case for case, *_ in scenarios()]
        )
    args = parser.parse_args()
    if args.action == "sample":
        sample(args.label, args.trial, args.case)
    else:
        summarize(args.files, args.case)


if __name__ == "__main__":
    main()
