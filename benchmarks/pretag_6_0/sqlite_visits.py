"""Count SQLite scan-loop visits in a separate diagnostic run."""

import argparse
import csv
import ctypes
import shutil
import sqlite3
import sys

from pathlib import Path

from sqlite_pre_release import expected_size, operate, scenarios, seed

from mongoeco import MongoClient
from mongoeco.engines import SQLiteEngine


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("label")
    parser.add_argument("library", type=Path)
    args = parser.parse_args()
    lib = ctypes.CDLL(str(args.library.resolve()))
    lib.sqlite3_bench_docs.restype = ctypes.c_int64
    lib.sqlite3_bench_all.restype = ctypes.c_int64
    if lib.sqlite3_bench_install():
        msg = "SQLite refused the benchmark extension"
        raise RuntimeError(msg)
    with sqlite3.connect(":memory:") as check:
        check.execute("CREATE TABLE documents (value INTEGER)")
        check.execute("INSERT INTO documents VALUES (1), (2)")
        lib.sqlite3_bench_begin()
        check.execute("SELECT value FROM documents WHERE value = 2").fetchall()
        lib.sqlite3_bench_end()
    expected_visits = 2
    if lib.sqlite3_bench_docs() != expected_visits:
        msg = "Python must use the diagnostic SQLite library"
        raise RuntimeError(msg)
    label = args.label
    base = Path(f"seed-{label}.db")
    path = Path(f"visits-{label}.db")
    seed(base)
    output = csv.writer(sys.stdout, lineterminator="\n")
    output.writerow(
        ("revision", "case", "phase", "size", "document_loop_visits", "all_loop_visits")
    )
    for case, op, query, sort in scenarios():
        shutil.copyfile(base, path)
        with MongoClient(SQLiteEngine(path)) as client:
            for phase in ("cold", "warm"):
                lib.sqlite3_bench_begin()
                result = operate(client.db.rows, op, query, sort)
                lib.sqlite3_bench_end()
                if result["size"] != expected_size(case):
                    msg = f"{label}/{case} cardinality mismatch"
                    raise ValueError(msg)
                output.writerow(
                    (
                        label,
                        case,
                        phase,
                        result["size"],
                        lib.sqlite3_bench_docs(),
                        lib.sqlite3_bench_all(),
                    )
                )


if __name__ == "__main__":
    main()
