#!/usr/bin/env python3

from __future__ import annotations

import argparse
import os
import subprocess
import sys


_MIB = 1024 * 1024
_BLOB_LIMIT = 1 * _MIB
_CHANGE_LIMIT = 5 * _MIB
# Lower this to 70 MiB after the BSON evidence cleanup.
_EVIDENCE_LIMIT = 116 * _MIB
_BLOB_EXCEPTIONS: dict[str, int] = {}


def _git(*args: str, stdin: bytes | None = None) -> bytes:
    return subprocess.run(  # noqa: S603 - fixed Git executable and explicit arguments
        ["git", *args],  # noqa: S607 - use the checkout's Git
        input=stdin,
        stdout=subprocess.PIPE,
        check=True,
    ).stdout


def _new_blobs(revisions: str) -> dict[bytes, int]:
    objects = _git("rev-list", "--objects", "--no-object-names", revisions)
    if not objects:
        return {}
    metadata = _git("cat-file", "--batch-check", stdin=objects)
    blobs = {}
    for row in metadata.splitlines():
        oid, kind, size = row.split()
        if kind == b"blob":
            blobs[oid] = int(size)
    return blobs


def _introduced_paths(revisions: str, blobs: set[bytes]) -> dict[bytes, set[str]]:
    raw = _git(
        "log",
        "--format=",
        "--raw",
        "--no-abbrev",
        "--no-renames",
        "--diff-merges=separate",
        "--diff-filter=AMT",
        "-z",
        revisions,
    )
    fields = raw.split(b"\0")[:-1]
    paths: dict[bytes, set[str]] = {}
    for change, path in zip(fields[::2], fields[1::2], strict=True):
        oid = change.split()[3]
        if oid in blobs:
            paths.setdefault(oid, set()).add(os.fsdecode(path))
    return paths


def _evidence_size(head: str) -> int:
    entries = _git("ls-tree", "-rlz", head, "--", "docs/evidence")
    total = 0
    for entry in entries.split(b"\0")[:-1]:
        _mode, kind, _oid, size = entry.split(b"\t", 1)[0].split()
        if kind == b"blob":
            total += int(size)
    return total


def main() -> int:
    parser = argparse.ArgumentParser(description="Check Git blob and evidence sizes.")
    parser.add_argument(
        "--base", required=True, help="Previous branch or PR base commit."
    )
    parser.add_argument(
        "--head", default="HEAD", help="Candidate commit (default: HEAD)."
    )
    args = parser.parse_args()
    base = (
        _git("rev-parse", "--verify", "--end-of-options", f"{args.base}^{{commit}}")
        .decode()
        .strip()
    )
    head = (
        _git("rev-parse", "--verify", "--end-of-options", f"{args.head}^{{commit}}")
        .decode()
        .strip()
    )
    revisions = f"{base}..{head}"

    blobs = _new_blobs(revisions)
    oversized = {oid for oid, size in blobs.items() if size > _BLOB_LIMIT}
    paths = _introduced_paths(revisions, oversized) if oversized else {}
    errors = []
    for oid in sorted(oversized):
        if not paths.get(oid):
            errors.append(f"Blob {oid.decode()} exceeds {_BLOB_LIMIT} bytes.")
        for path in sorted(paths.get(oid, ())):
            limit = _BLOB_EXCEPTIONS.get(path, _BLOB_LIMIT)
            if blobs[oid] > limit:
                errors.append(f"{path!r} is {blobs[oid]} bytes (limit: {limit} bytes).")

    added = sum(blobs.values())
    if added > _CHANGE_LIMIT:
        errors.append(
            f"New Git blobs total {added} bytes (limit: {_CHANGE_LIMIT} bytes)."
        )
    evidence = _evidence_size(head)
    if evidence > _EVIDENCE_LIMIT:
        errors.append(
            f"docs/evidence is {evidence} bytes (limit: {_EVIDENCE_LIMIT} bytes)."
        )
    if errors:
        sys.stderr.write("\n".join(errors) + "\n")
        return 1
    sys.stdout.write(
        f"New Git blobs: {added} bytes. docs/evidence: {evidence} bytes.\n"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
