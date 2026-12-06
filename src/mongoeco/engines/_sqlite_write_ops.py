from __future__ import annotations

import sqlite3

from typing import TYPE_CHECKING

from mongoeco.core.bson_ordering import bson_equality_key
from mongoeco.core.identity import (
    assert_valid_root_document_id,
    root_id_needs_semantic_lookup,
)
from mongoeco.engines._sqlite_identity import (
    candidate_documents,
    indexed,
    store_identity,
)
from mongoeco.engines._sqlite_write_scope import sqlite_write_scope
from mongoeco.engines.semantic_core import (
    insert_batch_preflight,
    compile_collection_validation_semantics,
    enforce_collection_document_validation,
)
from mongoeco.engines.virtual_indexes import (
    document_in_virtual_index,
    validate_index_document,
)
from mongoeco.errors import DuplicateKeyError


if TYPE_CHECKING:
    from collections.abc import Callable

    from mongoeco.compat import MongoDialect
    from mongoeco.types import Document, EngineIndexRecord


def insert_document_record(  # noqa: PLR0913 - SQLite write transaction boundary
    conn: sqlite3.Connection,
    *,
    db_name: str,
    coll_name: str,
    document: Document,
    overwrite: bool,
    bypass_document_validation: bool,
    dialect: MongoDialect,
    storage_key: str,
    serialized_document: str,
    purge_expired_documents: Callable[[sqlite3.Connection, str, str], None],
    begin_write: Callable[[sqlite3.Connection], None],
    rollback_write: Callable[[sqlite3.Connection], None],
    commit_write: Callable[[sqlite3.Connection], None],
    collection_options_or_empty: Callable[
        [sqlite3.Connection, str, str], dict[str, object]
    ],
    load_existing_document_for_storage_key: Callable[
        [sqlite3.Connection, str, str, str], Document | None
    ],
    ensure_collection_row: Callable[..., None],
    validate_document_against_unique_indexes: Callable[..., None],
    load_indexes: Callable[[str, str], list[EngineIndexRecord]],
    rebuild_multikey_entries_for_document: Callable[
        [sqlite3.Connection, str, str, str, Document, list[EngineIndexRecord]], None
    ],
    supports_scalar_index: Callable[[EngineIndexRecord], bool],
    rebuild_scalar_entries_for_document: Callable[
        [sqlite3.Connection, str, str, str, Document, list[EngineIndexRecord]], None
    ],
    load_search_index_rows: Callable[
        [str, str], list[tuple[object, str | None, float | None]]
    ],
    replace_search_entries_for_document: Callable[
        [
            sqlite3.Connection,
            str,
            str,
            str,
            Document,
            list[tuple[object, str | None, float | None]],
        ],
        None,
    ],
    invalidate_collection_features_cache: Callable[[str, str], None],
) -> bool:
    if "_id" in document:
        assert_valid_root_document_id(document["_id"])
    purge_expired_documents(conn, db_name, coll_name)
    with sqlite_write_scope(
        conn,
        begin_write=begin_write,
        commit_write=commit_write,
        rollback_write=rollback_write,
    ) as write:
        collection_options = collection_options_or_empty(conn, db_name, coll_name)
        original_document = None
        if not bypass_document_validation or not overwrite:
            original_document = load_existing_document_for_storage_key(
                conn, db_name, coll_name, storage_key
            )

        if not bypass_document_validation:
            enforce_collection_document_validation(
                document,
                options=collection_options,
                original_document=original_document if overwrite else None,
                dialect=dialect,
            )

        if not overwrite and original_document is not None:
            write.rollback()
            return False

        ensure_collection_row(conn, db_name, coll_name, options=collection_options)
        validate_document_against_unique_indexes(
            db_name,
            coll_name,
            document,
            storage_key if overwrite else None,
            False,  # noqa: FBT003 - callback protocol uses positional flags
            True,  # noqa: FBT003 - callback protocol uses positional flags
        )

        try:
            if overwrite:
                conn.execute(
                    """
                    INSERT INTO documents (db_name, coll_name, storage_key, document)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT(db_name, coll_name, storage_key)
                    DO UPDATE SET document = excluded.document
                    """,
                    (db_name, coll_name, storage_key, serialized_document),
                )
            else:
                conn.execute(
                    """
                    INSERT INTO documents (db_name, coll_name, storage_key, document)
                    VALUES (?, ?, ?, ?)
                    """,
                    (db_name, coll_name, storage_key, serialized_document),
                )
        except sqlite3.IntegrityError as exc:
            message = f"Duplicate key error: {exc}"
            raise DuplicateKeyError(message) from exc

        store_identity(
            conn, (db_name, coll_name), storage_key, document, collection_options
        )
        indexes = load_indexes(db_name, coll_name)
        if any(idx.get("multikey") for idx in indexes):
            rebuild_multikey_entries_for_document(
                conn, db_name, coll_name, storage_key, document, indexes
            )
        if any(supports_scalar_index(idx) for idx in indexes):
            rebuild_scalar_entries_for_document(
                conn, db_name, coll_name, storage_key, document, indexes
            )

        search_indexes = load_search_index_rows(db_name, coll_name)
        if search_indexes:
            replace_search_entries_for_document(
                conn,
                db_name,
                coll_name,
                storage_key,
                document,
                search_indexes,
            )

        invalidate_collection_features_cache(db_name, coll_name)
        return True


def _batch_id_equality_keys(
    conn: sqlite3.Connection,
    db_name: str,
    coll_name: str,
    documents: list[Document],
    deserialize_document: Callable[[str], Document],
) -> set[object] | None:
    if not indexed(conn) and not any(
        root_id_needs_semantic_lookup(document.get("_id")) for document in documents
    ):
        return None
    if not indexed(conn):
        candidates = candidate_documents(
            conn, (db_name, coll_name), (), deserialize_document
        )
        return {bson_equality_key(doc["_id"]) for _, doc in candidates if "_id" in doc}
    existing = set()
    budget = max(1, conn.getlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER) - 6)
    for offset in range(0, len(documents), budget):
        values = [doc.get("_id") for doc in documents[offset : offset + budget]]
        for _, doc in candidate_documents(
            conn, (db_name, coll_name), values, deserialize_document
        ):
            if "_id" in doc:
                existing.add(bson_equality_key(doc["_id"]))
    return existing


def insert_document_batch(  # noqa: PLR0912, PLR0913, PLR0915 - SQLite batch transaction boundary
    conn: sqlite3.Connection,
    *,
    rejections: dict | None = None,
    db_name: str,
    coll_name: str,
    documents: list[Document],
    prepared_documents: list[tuple[str, str, list[tuple[str, str, int, str]]]],
    snapshot_indexes: list[EngineIndexRecord],
    bypass_document_validation: bool,
    dialect: MongoDialect,
    snapshot_options: dict[str, object] | None,
    deserialize_document: Callable[[str], Document],
    purge_expired_documents: Callable[[sqlite3.Connection, str, str], None],
    collection_options_or_empty: Callable[
        [sqlite3.Connection, str, str], dict[str, object]
    ],
    load_indexes: Callable[[str, str], list[EngineIndexRecord]],
    load_search_index_rows: Callable[
        [str, str], list[tuple[object, str | None, float | None]]
    ],
    begin_write: Callable[[sqlite3.Connection], None],
    ensure_collection_row: Callable[..., None],
    lookup_collection_id: Callable[[sqlite3.Connection, str, str, bool], int | None],
    validate_document_against_unique_indexes: Callable[..., None],
    delete_multikey_entries_for_storage_key: Callable[
        [sqlite3.Connection, str, str, str], None
    ],
    delete_scalar_entries_for_storage_key: Callable[
        [sqlite3.Connection, str, str, str], None
    ],
    build_multikey_rows_for_document: Callable[
        [str, Document, list[EngineIndexRecord]], list[tuple[str, str, int, str]]
    ],
    ensure_multikey_physical_indexes: Callable[
        [sqlite3.Connection, list[EngineIndexRecord]], None
    ],
    build_scalar_rows_for_document: Callable[
        [str, Document, list[EngineIndexRecord]], list[tuple[str, str, int, str]]
    ],
    ensure_scalar_physical_indexes: Callable[
        [sqlite3.Connection, list[EngineIndexRecord]], None
    ],
    replace_search_entries_for_document: Callable[
        [
            sqlite3.Connection,
            str,
            str,
            str,
            Document,
            list[tuple[object, str | None, float | None]],
        ],
        None,
    ],
    commit_write: Callable[[sqlite3.Connection], None],
    rollback_write: Callable[[sqlite3.Connection], None],
    invalidate_collection_features_cache: Callable[[str, str], None],
) -> list[bool]:
    purge_expired_documents(conn, db_name, coll_name)
    collection_options = collection_options_or_empty(conn, db_name, coll_name)
    with insert_batch_preflight(documents):
        if (
            not bypass_document_validation
            and snapshot_options is not None
            and collection_options != snapshot_options
        ):
            collection_validation = compile_collection_validation_semantics(
                collection_options, dialect=dialect
            )
            for document in documents:
                enforce_collection_document_validation(
                    document,
                    options=collection_validation,
                    original_document=None,
                    dialect=dialect,
                )
        indexes = load_indexes(db_name, coll_name)
        for document in documents:
            for index in indexes:
                if document_in_virtual_index(document, index):
                    validate_index_document(document, index)

    search_indexes = load_search_index_rows(db_name, coll_name)
    results: list[bool] = []
    with sqlite_write_scope(
        conn,
        begin_write=begin_write,
        commit_write=commit_write,
        rollback_write=rollback_write,
    ):
        ensure_collection_row(conn, db_name, coll_name)
        collection_id = lookup_collection_id(
            conn,
            db_name,
            coll_name,
            True,  # noqa: FBT003 - callback protocol uses a positional create flag
        )
        storage_keys = [
            storage_key for storage_key, _serialized, _rows in prepared_documents
        ]
        existing_storage_keys: set[str] = set()
        for offset in range(0, len(storage_keys), 900):
            chunk = storage_keys[offset : offset + 900]
            placeholders = ", ".join("?" for _ in chunk)
            query = (
                "SELECT storage_key FROM documents "  # noqa: S608
                "WHERE db_name = ? AND coll_name = ? "
                f"AND storage_key IN ({placeholders})"
            )
            rows = conn.execute(
                query,
                (db_name, coll_name, *chunk),
            ).fetchall()
            existing_storage_keys.update(row[0] for row in rows)
        seen_storage_keys: set[str] = set()
        id_equality_keys = _batch_id_equality_keys(
            conn, db_name, coll_name, documents, deserialize_document
        )
        for document, (storage_key, serialized_document, prepared_multikey_rows) in zip(
            documents,
            prepared_documents,
            strict=False,
        ):
            try:
                if "_id" in document:
                    assert_valid_root_document_id(document["_id"])
                if (
                    storage_key in seen_storage_keys
                    or storage_key in existing_storage_keys
                    or (
                        id_equality_keys is not None
                        and bson_equality_key(document.get("_id")) in id_equality_keys
                    )
                ):
                    results.append(False)
                    break
                validate_document_against_unique_indexes(
                    db_name,
                    coll_name,
                    document,
                    storage_key,
                    True,  # noqa: FBT003 - callback protocol uses positional flags
                    False,  # noqa: FBT003 - callback protocol uses positional flags
                )
                cursor = conn.execute(
                    """
                    INSERT INTO documents (db_name, coll_name, storage_key, document)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT(db_name, coll_name, storage_key) DO NOTHING
                    """,
                    (db_name, coll_name, storage_key, serialized_document),
                )
                if cursor.rowcount == 0:
                    results.append(False)
                    break
                store_identity(
                    conn,
                    (db_name, coll_name),
                    storage_key,
                    document,
                    collection_options,
                )
                if id_equality_keys is not None and "_id" in document:
                    id_equality_keys.add(bson_equality_key(document["_id"]))
                delete_multikey_entries_for_storage_key(
                    conn, db_name, coll_name, storage_key
                )
                delete_scalar_entries_for_storage_key(
                    conn, db_name, coll_name, storage_key
                )
                effective_rows = prepared_multikey_rows
                if indexes != snapshot_indexes:
                    effective_rows = build_multikey_rows_for_document(
                        storage_key, document, indexes
                    )
                if collection_id is not None and effective_rows:
                    ensure_multikey_physical_indexes(conn, indexes)
                    conn.executemany(
                        """
                        INSERT OR IGNORE INTO multikey_entries (
                            collection_id, index_name, storage_key,
                            element_type, type_score, element_key
                        ) VALUES (?, ?, ?, ?, ?, ?)
                        """,
                        [
                            (
                                collection_id,
                                index_name,
                                storage_key,
                                element_type,
                                type_score,
                                element_key,
                            )
                            for (
                                index_name,
                                element_type,
                                type_score,
                                element_key,
                            ) in effective_rows
                        ],
                    )
                scalar_rows = build_scalar_rows_for_document(
                    storage_key, document, indexes
                )
                if collection_id is not None and scalar_rows:
                    ensure_scalar_physical_indexes(conn, indexes)
                    conn.executemany(
                        """
                        INSERT OR IGNORE INTO scalar_index_entries (
                            collection_id, index_name, storage_key,
                            element_type, type_score, element_key
                        ) VALUES (?, ?, ?, ?, ?, ?)
                        """,
                        [
                            (
                                collection_id,
                                index_name,
                                storage_key,
                                element_type,
                                type_score,
                                element_key,
                            )
                            for (
                                index_name,
                                element_type,
                                type_score,
                                element_key,
                            ) in scalar_rows
                        ],
                    )
                replace_search_entries_for_document(
                    conn,
                    db_name,
                    coll_name,
                    storage_key,
                    document,
                    search_indexes,
                )
                results.append(True)
                seen_storage_keys.add(storage_key)
            except (DuplicateKeyError, sqlite3.IntegrityError) as error:
                if rejections is not None and isinstance(error, DuplicateKeyError):
                    rejections[len(results)] = getattr(
                        error, "_duplicate_key_context", None
                    )
                results.append(False)
                break
        invalidate_collection_features_cache(db_name, coll_name)
        return results


def delete_document(
    conn: sqlite3.Connection,
    *,
    db_name: str,
    coll_name: str,
    storage_key: str,
    begin_write: Callable[[sqlite3.Connection], None],
    commit_write: Callable[[sqlite3.Connection], None],
    rollback_write: Callable[[sqlite3.Connection], None],
    delete_multikey_entries_for_storage_key: Callable[
        [sqlite3.Connection, str, str, str], None
    ],
    delete_scalar_entries_for_storage_key: Callable[
        [sqlite3.Connection, str, str, str], None
    ],
    delete_search_entries_for_storage_key: Callable[
        [sqlite3.Connection, str, str, str], None
    ],
    invalidate_collection_features_cache: Callable[[str, str], None],
) -> bool:
    with sqlite_write_scope(
        conn,
        begin_write=begin_write,
        commit_write=commit_write,
        rollback_write=rollback_write,
    ):
        cursor = conn.execute(
            """
            DELETE FROM documents
            WHERE db_name = ? AND coll_name = ? AND storage_key = ?
            """,
            (db_name, coll_name, storage_key),
        )
        delete_multikey_entries_for_storage_key(conn, db_name, coll_name, storage_key)
        delete_scalar_entries_for_storage_key(conn, db_name, coll_name, storage_key)
        delete_search_entries_for_storage_key(conn, db_name, coll_name, storage_key)
        invalidate_collection_features_cache(db_name, coll_name)
        return cursor.rowcount > 0
