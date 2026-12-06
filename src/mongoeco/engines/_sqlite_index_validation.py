"""Read the catalog, records and auxiliary index entries in a single SQLite view."""

from __future__ import annotations

from collections import Counter
from itertools import groupby
from operator import itemgetter
from typing import TYPE_CHECKING

from mongoeco.core.paths import get_document_value
from mongoeco.core.server_errors import server_error
from mongoeco.engines._index_validation import IndexValidation
from mongoeco.engines.virtual_indexes import document_in_virtual_index
from mongoeco.types import is_ordered_index_spec


if TYPE_CHECKING:
    import sqlite3

    from mongoeco.engines.sqlite import SQLiteEngine
    from mongoeco.types import CollectionValidationSnapshot, Document, EngineIndexRecord


def _expected_entries(
    engine: SQLiteEngine, document: Document, indexes: list[EngineIndexRecord]
):
    entries: Counter[tuple[str, str, str, int, str]] = Counter()
    for index in indexes:
        if not engine._supports_scalar_index(index) or not document_in_virtual_index(
            document, index
        ):
            continue
        found, value = get_document_value(document, index.fields[0])
        if not found or isinstance(value, dict):
            continue
        if isinstance(value, list):
            if not index.multikey:
                continue
            family = "multikey"
            values = value
        else:
            family = "scalar"
            values = [value]
        for element in values:
            signature = engine._multikey_value_signature(element)
            if signature is not None:
                kind, key = signature
                entries[
                    family, index.name, kind, engine._multikey_type_score(kind), key
                ] = 1
    return entries


def _missing_physical_indexes(
    conn: sqlite3.Connection, indexes: list[EngineIndexRecord]
):
    names = {
        row[0]: row[1]
        for row in conn.execute(
            "SELECT name, tbl_name FROM sqlite_schema WHERE type='index'"
        )
    }
    errors = []
    for index in indexes:
        if not is_ordered_index_spec(index.key):
            continue
        required = [(index.physical_name, "documents")]
        if len(index.fields) == 1:
            required.append((index.scalar_physical_name, "scalar_index_entries"))
        if index.multikey:
            required.append((index.multikey_physical_name, "multikey_entries"))
        for name, table in required:
            if names.get(name) != table:
                errors.append(
                    f"Index '{index.name}' is missing physical index "
                    f"'{name}' on {table}"
                )
    return errors


def verify_indexes(
    engine: SQLiteEngine, conn: sqlite3.Connection, db_name: str, coll_name: str
) -> CollectionValidationSnapshot:
    row = conn.execute(
        "SELECT coalesce(nullif(collection_id, 0), rowid) FROM collections "
        "WHERE db_name = ? AND coll_name = ?",
        (db_name, coll_name),
    ).fetchone()
    if row is None:
        message = f"Collection '{db_name}.{coll_name}' does not exist to validate."
        raise server_error(message, code=26)
    indexes = engine._parse_index_rows(
        engine._read_index_rows(conn, db_name, coll_name), db_name, coll_name
    )
    logical = IndexValidation([engine._builtin_id_hint_index(), *indexes])
    rows = conn.execute(
        """
        SELECT storage_key, 'document' AS family, '', '', 0, document
          FROM documents WHERE db_name = ? AND coll_name = ?
        UNION ALL
        SELECT storage_key, 'scalar', index_name, element_type, type_score, element_key
          FROM scalar_index_entries WHERE collection_id = ?
        UNION ALL
        SELECT storage_key, 'multikey', index_name, element_type,
               type_score, element_key
          FROM multikey_entries WHERE collection_id = ?
        ORDER BY storage_key
        """,
        (db_name, coll_name, row[0], row[0]),
    )
    discrepancies: Counter[tuple[str, str, str]] = Counter()
    examples: dict[tuple[str, str, str], str] = {}
    for locator, group in groupby(rows, key=itemgetter(0)):
        expected: Counter[tuple[str, str, str, int, str]] = Counter()
        actual: Counter[tuple[str, str, str, int, str]] = Counter()
        for _, family, name, kind, score, value in group:
            if family == "document":
                document = engine._deserialize_document(value)
                logical.add_document(document)
                expected = _expected_entries(engine, document, indexes)
            else:
                actual[family, name, kind, score, value] += 1
        for direction, difference in (
            ("missing", expected - actual),
            ("extra", actual - expected),
        ):
            for (family, name, *_), count in difference.items():
                key = (name, family, direction)
                discrepancies[key] += count
                examples.setdefault(key, locator)
    errors = [
        f"Index '{name}' has {count} {direction} {family} entries "
        f"(first record: {examples[name, family, direction]})"
        for (name, family, direction), count in sorted(discrepancies.items())
    ]
    errors.extend(_missing_physical_indexes(conn, indexes))
    return logical.snapshot(db_name, coll_name, errors)
