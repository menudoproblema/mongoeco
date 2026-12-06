from __future__ import annotations

import sqlite3

from typing import TYPE_CHECKING, Protocol

from mongoeco.engines.virtual_indexes import document_in_virtual_index


if TYPE_CHECKING:
    from mongoeco.types import Document, EngineIndexRecord


class _SQLiteIndexRuntimeEngine(Protocol):
    _ensured_multikey_physical_indexes: set[str]

    def _quote_identifier(self, identifier: str) -> str: ...
    def _supports_scalar_index(self, index: EngineIndexRecord) -> bool: ...
    def _lookup_collection_id(self, conn: sqlite3.Connection, db_name: str, coll_name: str, *, create: bool = False) -> int | None: ...
    def _build_multikey_rows_for_document(self, storage_key: str, document: Document, indexes: list[EngineIndexRecord]) -> list[tuple[str, str, int, str]]: ...
    def _build_scalar_rows_for_document(self, storage_key: str, document: Document, indexes: list[EngineIndexRecord]) -> list[tuple[str, str, int, str]]: ...
    def _scalar_value_signature_for_document(self, document: Document, field: str): ...
    def _multikey_type_score(self, element_type: str) -> int: ...
    def _read_index_rows(
        self, conn: sqlite3.Connection, db_name: str, coll_name: str
    ): ...
    def _parse_index_rows(
        self, rows, db_name: str, coll_name: str
    ) -> list[EngineIndexRecord]: ...
    def _load_documents(self, db_name: str, coll_name: str): ...
    def _delete_multikey_entries_for_storage_key(self, conn: sqlite3.Connection, db_name: str, coll_name: str, storage_key: str) -> None: ...
    def _delete_scalar_entries_for_storage_key(self, conn: sqlite3.Connection, db_name: str, coll_name: str, storage_key: str) -> None: ...


def ensure_multikey_physical_indexes_sync(
    engine: _SQLiteIndexRuntimeEngine,
    conn: sqlite3.Connection,
    indexes: list[EngineIndexRecord],
) -> None:
    had_transaction = conn.in_transaction
    ensured_names: set[str] = set()
    for index in indexes:
        if not index.get("multikey"):
            continue
        physical_name = str(index["multikey_physical_name"])
        if physical_name in engine._ensured_multikey_physical_indexes or physical_name in ensured_names:
            continue
        conn.execute(
            f"CREATE INDEX IF NOT EXISTS {engine._quote_identifier(physical_name)} "
            "ON multikey_entries (collection_id, index_name, type_score, element_key, storage_key)"
        )
        ensured_names.add(physical_name)
    if ensured_names and not had_transaction and conn.in_transaction:
        conn.commit()
    engine._ensured_multikey_physical_indexes.update(ensured_names)


def ensure_scalar_physical_indexes_sync(
    engine: _SQLiteIndexRuntimeEngine,
    conn: sqlite3.Connection,
    indexes: list[EngineIndexRecord],
) -> None:
    had_transaction = conn.in_transaction
    created_any = False
    for index in indexes:
        if not engine._supports_scalar_index(index):
            continue
        physical_name = index.get("scalar_physical_name")
        if not physical_name:
            continue
        conn.execute(
            f"CREATE INDEX IF NOT EXISTS {engine._quote_identifier(str(physical_name))} "
            "ON scalar_index_entries (collection_id, index_name, type_score, element_key, storage_key)"
        )
        created_any = True
    if created_any and not had_transaction and conn.in_transaction:
        conn.commit()


def rebuild_multikey_entries_for_document(
    engine: _SQLiteIndexRuntimeEngine,
    conn: sqlite3.Connection,
    db_name: str,
    coll_name: str,
    storage_key: str,
    document: Document,
    indexes: list[EngineIndexRecord],
) -> None:
    engine._delete_multikey_entries_for_storage_key(conn, db_name, coll_name, storage_key)
    collection_id = engine._lookup_collection_id(conn, db_name, coll_name, create=True)
    if collection_id is None:
        return
    rows = [
        (collection_id, index_name, storage_key, element_type, type_score, element_key)
        for index_name, element_type, type_score, element_key in engine._build_multikey_rows_for_document(
            storage_key,
            document,
            indexes,
        )
    ]
    if rows:
        ensure_multikey_physical_indexes_sync(engine, conn, indexes)
        conn.executemany(
            """
            INSERT OR IGNORE INTO multikey_entries (
                collection_id, index_name, storage_key, element_type, type_score, element_key
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            rows,
        )


def rebuild_scalar_entries_for_document(
    engine: _SQLiteIndexRuntimeEngine,
    conn: sqlite3.Connection,
    db_name: str,
    coll_name: str,
    storage_key: str,
    document: Document,
    indexes: list[EngineIndexRecord],
) -> None:
    engine._delete_scalar_entries_for_storage_key(conn, db_name, coll_name, storage_key)
    collection_id = engine._lookup_collection_id(conn, db_name, coll_name, create=True)
    if collection_id is None:
        return
    rows = [
        (collection_id, index_name, storage_key, element_type, type_score, element_key)
        for index_name, element_type, type_score, element_key in engine._build_scalar_rows_for_document(
            storage_key,
            document,
            indexes,
        )
    ]
    if rows:
        ensure_scalar_physical_indexes_sync(engine, conn, indexes)
        conn.executemany(
            """
            INSERT OR IGNORE INTO scalar_index_entries (
                collection_id, index_name, storage_key, element_type, type_score, element_key
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            rows,
        )


def replace_multikey_entries_for_index_for_document(
    engine: _SQLiteIndexRuntimeEngine,
    conn: sqlite3.Connection,
    db_name: str,
    coll_name: str,
    storage_key: str,
    document: Document,
    index: EngineIndexRecord,
) -> None:
    collection_id = engine._lookup_collection_id(conn, db_name, coll_name, create=True)
    if collection_id is None:
        return
    conn.execute(
        """
        DELETE FROM multikey_entries
        WHERE collection_id = ? AND storage_key = ? AND index_name = ?
        """,
        (collection_id, storage_key, index["name"]),
    )
    if not document_in_virtual_index(document, index):
        return
    if not index.get("multikey"):
        return
    rows = [
        (collection_id, index_name, storage_key, element_type, type_score, element_key)
        for index_name, element_type, type_score, element_key in engine._build_multikey_rows_for_document(
            storage_key,
            document,
            [index],
        )
    ]
    if rows:
        ensure_multikey_physical_indexes_sync(engine, conn, [index])
        conn.executemany(
            """
            INSERT OR IGNORE INTO multikey_entries (
                collection_id, index_name, storage_key, element_type, type_score, element_key
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            rows,
        )


def replace_scalar_entries_for_index_for_document(
    engine: _SQLiteIndexRuntimeEngine,
    conn: sqlite3.Connection,
    db_name: str,
    coll_name: str,
    storage_key: str,
    document: Document,
    index: EngineIndexRecord,
) -> None:
    collection_id = engine._lookup_collection_id(conn, db_name, coll_name, create=True)
    if collection_id is None:
        return
    conn.execute(
        """
        DELETE FROM scalar_index_entries
        WHERE collection_id = ? AND storage_key = ? AND index_name = ?
        """,
        (collection_id, storage_key, index["name"]),
    )
    if not engine._supports_scalar_index(index):
        return
    if not document_in_virtual_index(document, index):
        return
    signature = engine._scalar_value_signature_for_document(document, index["fields"][0])
    if signature is None:
        return
    ensure_scalar_physical_indexes_sync(engine, conn, [index])
    conn.execute(
        """
        INSERT OR IGNORE INTO scalar_index_entries (
            collection_id, index_name, storage_key, element_type, type_score, element_key
        ) VALUES (?, ?, ?, ?, ?, ?)
        """,
        (
            collection_id,
            index["name"],
            storage_key,
            signature[0],
            engine._multikey_type_score(signature[0]),
            signature[1],
        ),
    )


def backfill_secondary_indexes(
    engine: _SQLiteIndexRuntimeEngine, conn: sqlite3.Connection
) -> None:
    namespaces = conn.execute("SELECT DISTINCT db_name, coll_name FROM indexes")
    for db_name, coll_name in namespaces.fetchall():
        cid = engine._lookup_collection_id(conn, db_name, coll_name)
        if cid is None:
            continue
        records = engine._parse_index_rows(
            engine._read_index_rows(conn, db_name, coll_name), db_name, coll_name
        )
        indexes = [index for index in records if engine._supports_scalar_index(index)]
        multikey = [index for index in indexes if index.multikey]
        # Capture legacy derived names while the original namespace is available.
        for index in records:
            conn.execute(
                """
                UPDATE indexes SET physical_name=:main, multikey_physical_name=:multi,
                    scalar_physical_name=:scalar
                WHERE db_name=:db AND coll_name=:coll AND name=:name AND (
                    physical_name IS NOT :main OR multikey_physical_name IS NOT :multi
                    OR scalar_physical_name IS NOT :scalar)
                """,
                {
                    "main": index.physical_name,
                    "multi": index.multikey_physical_name if index.multikey else None,
                    "scalar": index.scalar_physical_name,
                    "db": db_name,
                    "coll": coll_name,
                    "name": index.name,
                },
            )
        if not indexes:
            continue
        ensure_scalar_physical_indexes_sync(engine, conn, indexes)
        conn.execute("DELETE FROM scalar_index_entries WHERE collection_id=?", (cid,))
        ensure_multikey_physical_indexes_sync(engine, conn, multikey)
        conn.execute("DELETE FROM multikey_entries WHERE collection_id=?", (cid,))
        for locator, document in engine._load_documents(db_name, coll_name):
            for table, rows in (
                (
                    "scalar_index_entries",
                    engine._build_scalar_rows_for_document(locator, document, indexes),
                ),
                (
                    "multikey_entries",
                    engine._build_multikey_rows_for_document(
                        locator, document, multikey
                    ),
                ),
            ):
                if rows:
                    conn.executemany(
                        f"INSERT INTO {table} "  # noqa: S608 - fixed tables above
                        "(collection_id,index_name,storage_key,element_type,"
                        "type_score,element_key) VALUES (?,?,?,?,?,?)",
                        (
                            (cid, name, locator, kind, score, key)
                            for name, kind, score, key in rows
                        ),
                    )
