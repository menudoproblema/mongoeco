"""Transactional lookup of logical BSON identities, independent of storage_key."""

from __future__ import annotations

import hashlib
import json

from functools import lru_cache
from typing import TYPE_CHECKING, Any

from mongoeco.compat import MongoDialect70, MongoDialect80, MongoDialect90
from mongoeco.core.codec import DocumentCodec
from mongoeco.core.collation import (
    collation_key_version,
    index_value_equality_key,
    normalize_collation,
)
from mongoeco.core.identity import is_valid_root_document_id
from mongoeco.core.json_compat import json_loads
from mongoeco.engines._sqlite_connection import SQLiteConnection
from mongoeco.errors import OperationFailure


if TYPE_CHECKING:
    import sqlite3

    from collections.abc import Callable, Iterable, Iterator, Mapping

    from mongoeco._types.aliases import Document
    from mongoeco.compat import MongoDialect
    from mongoeco.core.collation import CollationSpec

    type CollectionOptions = Callable[[sqlite3.Connection, str, str], Mapping[str, Any]]


def _encode_atom(value: Any) -> Any:
    # The fallback BSON scalar equality key includes its runtime class. Its
    # portable codec tag identifies it independently of the optional SDK.
    if isinstance(value, type):
        return "scalar"
    return DocumentCodec.encode(value)


def _digest(value: Any, spec: CollationSpec | None) -> bytes:
    key = index_value_equality_key(value, spec)
    payload = json.dumps(key, default=_encode_atom, separators=(",", ":"))
    return hashlib.sha256(payload.encode("ascii")).digest()


@lru_cache(maxsize=128)
def _profile(spec: CollationSpec) -> str:
    return json.dumps((collation_key_version(), spec.to_document()), sort_keys=True)


def _keys(
    document: Document, collation: object
) -> tuple[bytes | None, str, bytes | None]:
    if "_id" not in document or not is_valid_root_document_id(document["_id"]):
        return None, "", None
    value = document["_id"]
    simple = _digest(value, None)
    if not collation:
        return simple, "", None
    spec = normalize_collation(collation)
    if spec is None or spec.locale == "simple":
        return simple, "", None
    return simple, _profile(spec), _digest(value, spec)


def indexed(conn: sqlite3.Connection) -> bool:
    return isinstance(conn, SQLiteConnection) and conn.index_bson_identities


def store_identity(
    conn: sqlite3.Connection,
    namespace: tuple[str, str],
    locator: str,
    document: Document,
    options: Mapping[str, Any],
) -> None:
    if indexed(conn):
        conn.execute(
            "UPDATE document_identities SET simple_key=?, profile=?, collated_key=? "
            "WHERE db_name=? AND coll_name=? AND storage_key=?",
            (*_keys(document, options.get("collation")), *namespace, locator),
        )


def _backfill_identities(
    conn: sqlite3.Connection, collection_options: CollectionOptions
) -> None:
    for db, coll in conn.execute("SELECT DISTINCT db_name,coll_name FROM documents"):
        options = collection_options(conn, db, coll)
        for key, raw in conn.execute(
            "SELECT storage_key,document FROM documents "
            "WHERE db_name=? AND coll_name=?",
            (db, coll),
        ):
            # A legacy document may contain values unavailable without the SDK.
            # Only decode its _id. Leave opaque or missing identities as candidates.
            encoded = json_loads(raw)
            if DocumentCodec._is_tagged_value(encoded):
                tag = encoded[DocumentCodec._MARKER]
                if tag[DocumentCodec._TYPE] == "son":
                    encoded = dict(tag[DocumentCodec._VALUE])
            if not isinstance(encoded, dict) or "_id" not in encoded:
                continue
            try:
                value = DocumentCodec.decode(
                    encoded["_id"], preserve_bson_wrappers=True
                )
                store_identity(conn, (db, coll), key, {"_id": value}, options)
            except ValueError:
                # The optional BSON or collation backend may be absent on reopen.
                continue


def ensure_identity_schema(
    conn: sqlite3.Connection, collection_options: CollectionOptions
) -> None:
    version = conn.execute(
        "SELECT version FROM mongoeco_schema_migrations "
        "WHERE component='document_identities'"
    ).fetchone()
    if version is not None:
        if version[0] != 1:
            message = f"unsupported document identity schema version {version[0]}"
            raise OperationFailure(message)
        return
    # The caller owns the startup transaction. All DDL, population and the
    # version record must roll back together. Raw and older writers can use
    # these triggers without installing a Python SQL function.
    conn.execute(
        """CREATE TABLE document_identities (
            db_name TEXT NOT NULL, coll_name TEXT NOT NULL, storage_key TEXT NOT NULL,
            simple_key BLOB, profile TEXT NOT NULL DEFAULT '', collated_key BLOB,
            PRIMARY KEY (db_name, coll_name, storage_key)
        ) WITHOUT ROWID"""
    )
    conn.execute(
        "CREATE INDEX document_identity_simple "
        "ON document_identities (db_name, coll_name, simple_key)"
    )
    conn.execute(
        "CREATE INDEX document_identity_collated "
        "ON document_identities (db_name, coll_name, profile, collated_key)"
    )
    conn.execute(
        """CREATE TRIGGER document_identity_insert AFTER INSERT ON documents BEGIN
            INSERT OR REPLACE INTO document_identities (db_name, coll_name, storage_key)
            VALUES (new.db_name, new.coll_name, new.storage_key);
        END"""
    )
    conn.execute(
        """CREATE TRIGGER document_identity_delete AFTER DELETE ON documents BEGIN
            DELETE FROM document_identities WHERE db_name=old.db_name
                AND coll_name=old.coll_name AND storage_key=old.storage_key;
        END"""
    )
    conn.execute(
        """CREATE TRIGGER document_identity_update AFTER UPDATE ON documents BEGIN
            UPDATE document_identities SET db_name=new.db_name, coll_name=new.coll_name,
                storage_key=new.storage_key,
                simple_key=CASE WHEN old.document=new.document THEN simple_key END,
                collated_key=CASE WHEN old.document=new.document THEN collated_key END
            WHERE db_name=old.db_name AND coll_name=old.coll_name
                AND storage_key=old.storage_key;
        END"""
    )
    conn.execute(
        "INSERT INTO document_identities (db_name,coll_name,storage_key) "
        "SELECT db_name,coll_name,storage_key FROM documents"
    )
    if indexed(conn):
        _backfill_identities(conn, collection_options)
    conn.execute(
        "INSERT INTO mongoeco_schema_migrations(component,version) "
        "VALUES('document_identities',1)"
    )


def candidate_rows_sql(
    db: str,
    coll: str,
    values: Iterable[Any],
    collation: object = None,
) -> tuple[str, tuple[Any, ...]]:
    """Return a superset. Raw rows and mismatched collation backends need a residual."""
    spec = normalize_collation(collation)
    keys = tuple(dict.fromkeys(_digest(value, spec) for value in values))
    if not keys:
        return "SELECT storage_key,document FROM documents WHERE 0", ()
    marks = ",".join("?" for _ in keys)
    base = (
        "SELECT storage_key FROM document_identities "
        "WHERE db_name=? AND coll_name=? AND "
    )
    if spec is None or spec.locale == "simple":
        terms = [
            (f"simple_key IN ({marks})", (db, coll, *keys)),
            ("simple_key IS NULL", (db, coll)),
        ]
    else:
        profile = _profile(spec)
        terms = [
            (f"profile=? AND collated_key IN ({marks})", (db, coll, profile, *keys)),
            ("profile=? AND collated_key IS NULL", (db, coll, profile)),
            ("profile<?", (db, coll, profile)),
            ("profile>?", (db, coll, profile)),
        ]
    candidates = " UNION ALL ".join(base + term for term, _ in terms)
    sql = (
        "SELECT documents.storage_key,documents.document FROM ("  # noqa: S608 - bound values
        + candidates
        + ") AS ids CROSS JOIN documents "
        "WHERE documents.db_name=? AND documents.coll_name=? "
        "AND documents.storage_key=ids.storage_key ORDER BY documents.rowid"
    )
    params = tuple(value for _, group in terms for value in group)
    return sql, (*params, db, coll)


def supports_identity_dialect(dialect: MongoDialect) -> bool:
    return type(dialect) in (MongoDialect70, MongoDialect80, MongoDialect90)


def candidate_documents(  # noqa: PLR0913 - query semantics and row decoder
    conn: sqlite3.Connection,
    namespace: tuple[str, str],
    values: Iterable[Any],
    decode: Callable[[str], Document],
    *,
    collation: object = None,
    dialect: MongoDialect | None = None,
) -> Iterator[tuple[str, Document]]:
    db, coll = namespace
    if indexed(conn) and (dialect is None or supports_identity_dialect(dialect)):
        sql, params = candidate_rows_sql(db, coll, values, collation)
    else:
        sql = (
            "SELECT storage_key,document FROM documents WHERE db_name=? AND coll_name=?"
        )
        params = (db, coll)
    cursor = conn.execute(sql, params)
    try:
        for locator, raw in cursor:
            yield locator, decode(raw)
    finally:
        cursor.close()
