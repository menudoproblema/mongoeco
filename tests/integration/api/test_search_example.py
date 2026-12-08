import ast
import subprocess
import sys

from pathlib import Path


def test_search_example_displays_collectors_and_projected_passages(tmp_path):
    example = (
        Path(__file__).resolve().parents[3] / "examples/search_and_vector_local.py"
    )
    run = subprocess.run(  # noqa: S603 - installed interpreter and repository example
        [sys.executable, str(example)],
        cwd=tmp_path,
        check=True,
        text=True,
        capture_output=True,
    )
    lines = dict(
        line.split(": ", 1) for line in run.stdout.splitlines() if ": " in line
    )
    meta = ast.literal_eval(lines["$searchMeta total and buckets"])
    assert meta["count"] == {"total": 2, "exact": True}
    assert meta["facet"]["buckets"] == [{"value": "analysis", "count": 2}]
    hits = ast.literal_eval(lines["$search highlight passages"])
    assert [row["_id"] for row in hits] == [1, 3]
    for row in hits:
        assert any(
            segment["type"] == "hit" and segment["value"] == "Ada"
            for passage in row["highlights"]
            for segment in passage["segments"]
        )
    vectors = ast.literal_eval(lines["$vectorSearch results"])
    assert [row["_id"] for row in vectors] == [1, 3]
