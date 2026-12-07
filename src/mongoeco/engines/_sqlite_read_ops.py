from __future__ import annotations

import sqlite3

from collections.abc import Callable
from typing import TYPE_CHECKING

from mongoeco.compat import MONGODB_DIALECT_70, MongoDialect
from mongoeco.compat.base import uses_builtin_comparison
from mongoeco.core.identity import (
    document_matches_root_id_lookup,
    root_id_needs_semantic_lookup,
)
from mongoeco.core.projections import apply_projection
from mongoeco.core.search import (
    SearchQuery,
    SearchVectorQuery,
    attach_search_highlights,
    compile_search_stage,
    is_text_search_query,
    search_query_explain_details,
    vector_field_paths,
)
from mongoeco.engines._sqlite_identity import candidate_documents
from mongoeco.errors import OperationFailure


if TYPE_CHECKING:
    from mongoeco.engines.sqlite_planner import SQLiteReadExecutionPlan
    from mongoeco.types import Document, DocumentId, Projection


def get_document(
    conn: sqlite3.Connection,
    *,
    db_name: str,
    coll_name: str,
    doc_id: DocumentId,
    projection: Projection | None,
    dialect: MongoDialect | None,
    storage_key: str,
    deserialize_document: Callable[[str], Document],
    variables=None,
    collation=None,
    hidden_keys: set[str] | None = None,
) -> Document | None:
    effective_dialect = dialect or MONGODB_DIALECT_70
    record = find_identity_record(
        conn,
        (db_name, coll_name),
        doc_id,
        storage_key,
        deserialize_document,
        dialect=effective_dialect,
    )
    if record is None or (hidden_keys is not None and record[0] in hidden_keys):
        return None
    _, document = record
    return apply_projection(
        document,
        projection,
        dialect=effective_dialect,
        variables=variables,
        collation=collation,
    )


def find_identity_record(  # noqa: PLR0913 - physical and logical lookup inputs
    conn: sqlite3.Connection,
    namespace: tuple[str, str],
    doc_id: DocumentId,
    storage_key: str,
    deserialize_document: Callable[[str], Document],
    *,
    dialect: MongoDialect,
) -> tuple[str, Document] | None:
    row = conn.execute(
        "SELECT document FROM documents "
        "WHERE db_name=? AND coll_name=? AND storage_key=?",
        (*namespace, storage_key),
    ).fetchone()
    if row is not None:
        document = deserialize_document(row[0])
        if document_matches_root_id_lookup(document, doc_id, dialect=dialect):
            return storage_key, document
    if not uses_builtin_comparison(dialect) or root_id_needs_semantic_lookup(doc_id):
        for locator, candidate in candidate_documents(
            conn, namespace, [doc_id], deserialize_document, dialect=dialect
        ):
            if document_matches_root_id_lookup(candidate, doc_id, dialect=dialect):
                return locator, candidate
    return None


def search_documents(
    *,
    db_name: str,
    coll_name: str,
    operator: str,
    spec: object,
    deadline: float | None,
    load_search_index_rows: Callable[
        [str, str, str | None],
        list[tuple[object, str | None, float | None]],
    ],
    search_index_is_ready: Callable[[float | None], bool],
    load_documents: Callable[[str, str], list[tuple[str, Document]]],
    search_sql: Callable[
        [str, str, object, object, str | None, int | None],
        list[Document],
    ],
    result_limit_hint: int | None = None,
    query: SearchQuery | None = None,
) -> list[Document]:
    query = query or compile_search_stage(operator, spec)
    rows = load_search_index_rows(db_name, coll_name, query.index_name)
    if not rows:
        raise OperationFailure(
            f"search index not found with name [{query.index_name}]",
        )
    definition, physical_name, ready_at_epoch = rows[0]
    if not search_index_is_ready(ready_at_epoch):
        raise OperationFailure(
            f"search index [{query.index_name}] is not ready yet",
        )
    if is_text_search_query(query) and definition.index_type != "search":
        raise OperationFailure(
            f"search index [{query.index_name}] does not support $search",
        )
    if isinstance(query, SearchVectorQuery) and definition.index_type != "vectorSearch":
        raise OperationFailure(
            f"search index [{query.index_name}] does not support $vectorSearch",
        )
    result = search_sql(
        db_name,
        coll_name,
        definition,
        query,
        physical_name,
        result_limit_hint,
    )
    if is_text_search_query(query):
        return [
            attach_search_highlights(
                document,
                definition=definition,
                query=query,
            )
            for document in result
        ]
    return result


def build_search_explain(
    *,
    operator: str,
    spec: object,
    definition: object,
    physical_name: str | None,
    fts5_match: str | None,
) -> dict[str, object]:
    query: SearchQuery = compile_search_stage(operator, spec)
    return {
        "operator": operator,
        "index": query.index_name,
        "indexType": definition.index_type,
        "physicalName": physical_name,
        "fts5_match": fts5_match,
        **search_query_explain_details(query, definition=definition),
        "vector_paths": (
            list(vector_field_paths(definition))
            if definition.index_type == "vectorSearch"
            else None
        ),
    }


def require_sql_execution_plan(
    plan: SQLiteReadExecutionPlan,
) -> tuple[str, tuple[object, ...]]:
    return plan.require_sql()
