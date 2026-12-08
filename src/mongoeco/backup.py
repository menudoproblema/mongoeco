"""Transactional logical archives for native Memory and SQLite databases."""

from __future__ import annotations

import json

from copy import deepcopy
from operator import itemgetter
from typing import TYPE_CHECKING, Any

from mongoeco import MongoClient
from mongoeco.api._async._collection_insert import execute_insert_batch
from mongoeco.core.codec import DocumentCodec
from mongoeco.engines.memory import MemoryEngine
from mongoeco.engines.sqlite import SQLiteEngine
from mongoeco.errors import OperationFailure
from mongoeco.types import CodecOptions


if TYPE_CHECKING:
    from mongoeco.api._sync.client import Database


__all__ = ["export_database", "restore_database"]


def _index_spec(index):
    return {key: value for key, value in index.items() if key not in {"ns", "v"}}


async def _export_documents(collection, session):
    cursor = collection.find({}, session=session)
    # Archive stored BSON values before user codecs materialize Python values.
    cursor._apply_codec_options = False
    try:
        return [DocumentCodec.encode(doc) async for doc in cursor]
    finally:
        await cursor.close()


def export_database(database: Database) -> dict[str, Any]:
    """Capture the catalog and its tagged BSON documents in one transaction."""
    db = database.client.get_database(database.name, codec_options=CodecOptions())

    def capture(session):
        collections = {}
        for listing in db.list_collections(session=session):
            if listing["type"] != "collection":
                msg = f"Unsupported namespace type: {listing['type']}"
                raise ValueError(msg)
            name = listing["name"]
            collection = db[name]
            definitions = [
                _index_spec(index)
                for index in collection.list_indexes(session=session)
                if index["name"] != "_id_"
            ]
            search = [
                {
                    "name": idx["name"],
                    "type": idx["type"],
                    "definition": idx["latestDefinition"],
                }
                for idx in collection.list_search_indexes(session=session)
            ]
            collections[name] = {
                "options": DocumentCodec.encode(listing["options"]),
                "indexes": DocumentCodec.encode(
                    sorted(definitions, key=itemgetter("name"))
                ),
                "search_indexes": DocumentCodec.encode(
                    sorted(search, key=itemgetter("name"))
                ),
                "documents": db.client._run(
                    _export_documents(collection._async_collection(), session)
                ),
            }
        return {"version": 1, "collections": collections}

    return db.client.with_transaction(capture)


async def _restore_documents(collection, documents, session):
    decoded = []
    for value in documents:
        document = DocumentCodec.decode(value, preserve_bson_wrappers=True)
        if not isinstance(document, dict) or "_id" not in document:
            msg = "Archived documents must contain _id"
            raise ValueError(msg)
        decoded.append(document)
    if decoded:
        result = await execute_insert_batch(
            collection,
            decoded,
            ordered=True,
            bypass_document_validation=True,
            session=session,
        )
        if result.write_errors:
            error = result.write_errors[0]
            raise OperationFailure(error.errmsg, code=error.code)


def _install(db, collections, session):
    existing = set(db.list_collection_names(session=session)).intersection(collections)
    if existing:
        msg = f"Destination collections already exist: {sorted(existing)}"
        raise ValueError(msg)
    for name, payload in collections.items():
        if (
            not isinstance(name, str)
            or not name
            or not isinstance(payload, dict)
            or (set(payload) != {"options", "indexes", "search_indexes", "documents"})
        ):
            msg = "Invalid collection archive"
            raise ValueError(msg)
        options = DocumentCodec.decode_catalog_value(payload["options"])
        indexes = DocumentCodec.decode_catalog_value(payload["indexes"])
        search_indexes = DocumentCodec.decode_catalog_value(payload["search_indexes"])
        if not isinstance(options, dict) or not all(
            isinstance(seq, list)
            for seq in (indexes, search_indexes, payload["documents"])
        ):
            msg = "Invalid collection options, indexes or documents"
            raise ValueError(msg)
        collection = db.create_collection(name, session=session, **options)
        if indexes:
            db.command({"createIndexes": name, "indexes": indexes}, session=session)
        if search_indexes:
            collection.create_search_indexes(search_indexes, session=session)
        db.client._run(
            _restore_documents(
                collection._async_collection(), payload["documents"], session
            )
        )


def restore_database(database: Database, archive: dict[str, Any]) -> None:
    """Preflight on an isolated local engine, then commit all namespaces together."""
    if (
        not isinstance(archive, dict)
        or set(archive) != {"version", "collections"}
        or type(archive["version"]) is not int
        or archive["version"] != 1
        or not isinstance(archive["collections"], dict)
    ):
        msg = "Unsupported database archive"
        raise ValueError(msg)
    collections = deepcopy(archive["collections"])
    engine_type = type(database.client._async_client._engine)
    if engine_type not in (MemoryEngine, SQLiteEngine):
        msg = "Database restoration requires a native Memory or SQLite engine"
        raise ValueError(msg)
    db = database.client.get_database(database.name, codec_options=CodecOptions())
    with MongoClient(
        engine_type(),
        mongodb_dialect=db.mongodb_dialect,
        pymongo_profile=db.pymongo_profile,
        now_factory=db.client.now_factory,
    ) as scratch:
        trial = scratch.get_database(db.name)
        scratch.with_transaction(lambda session: _install(trial, collections, session))
        verified = export_database(trial)["collections"]
        for name, original in collections.items():
            captured = verified[name]
            for key in ("options", "indexes", "search_indexes"):
                if json.dumps(captured[key], sort_keys=True) != json.dumps(
                    original[key], sort_keys=True
                ):
                    msg = f"Destination changes {key} for collection {name!r}"
                    raise ValueError(msg)
            # BSON field order and numeric kinds matter even when Python
            # mapping equality would treat the two documents as equivalent.
            if len(captured["documents"]) != len(original["documents"]) or any(
                json.dumps(found) != json.dumps(expected)
                for found, expected in zip(
                    captured["documents"], original["documents"], strict=True
                )
            ):
                msg = f"Destination changes documents for collection {name!r}"
                raise ValueError(msg)
    db.client.with_transaction(lambda session: _install(db, collections, session))
