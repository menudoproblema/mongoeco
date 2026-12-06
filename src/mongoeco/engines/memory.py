from __future__ import annotations

import asyncio
import datetime
import inspect
import sys
import threading
import time

from contextlib import AsyncExitStack, contextmanager
from copy import deepcopy
from dataclasses import dataclass, field as dataclass_field, replace
from typing import (
    TYPE_CHECKING,
    Any,
    override,
)

import numpy as np

from mongoeco.compat import MONGODB_DIALECT_70, MongoDialect
from mongoeco.compat.base import uses_builtin_comparison
from mongoeco.core.aggregation import AggregationSpillPolicy
from mongoeco.core.aggregation.cost import AggregationCostPolicy
from mongoeco.core.bson_ordering import bson_engine_key, bson_equality_key
from mongoeco.core.bson_scalars import utc_bson_now
from mongoeco.core.change_events import (
    build_change_payload,
    captures_changes,
    committed_change_content,
    namespace_change_payloads,
    post_image_enabled,
)
from mongoeco.core.codec import DocumentCodec
from mongoeco.core.collation import (
    normalize_collation,
)
from mongoeco.core.duplicate_keys import duplicate_key_context
from mongoeco.core.expression_context import (
    current_execution_now,
    ensure_expression_context,
)
from mongoeco.core.filtering import QueryEngine
from mongoeco.core.identity import (
    assert_document_kept_storage_key,
    assert_document_matches_storage_key,
    assert_valid_replacement_fields,
    assert_valid_root_document_id,
    assert_valid_upsert_document_id,
    document_matches_root_id_lookup,
    document_with_id_first,
    materialize_merge_insert_document,
    materialize_replacement_document,
    preserve_and_validate_pipeline_id,
    replacement_document_changed,
    root_id_needs_semantic_lookup,
    substitute_empty_root_timestamps,
    updated_document_storage_key,
)
from mongoeco.core.operation_context import (
    ChangePublicationPolicy,
    OperationContext,
)
from mongoeco.core.operation_limits import enforce_deadline, operation_deadline
from mongoeco.core.operators import (
    CompiledUpdatePlan,
    apply_matched_merge,
    apply_update_with_change,
)
from mongoeco.core.projections import apply_projection
from mongoeco.core.query_plan import (
    AndCondition,
    EqualsCondition,
    SelectedDocumentId,
    QueryNode,
    ensure_query_plan,
)
from mongoeco.core.runtime_metadata import _RuntimeReadDocument
from mongoeco.core.search import (
    MaterializedSearchDocument,
    SearchVectorQuery,
    attach_text_score,
    classic_text_score,
    collect_search_metadata,
    materialize_search_document,
    resolve_classic_text_index_for_hint,
    validate_search_index_definition,
)
from mongoeco.core.search_filter_prefilter import (
    collect_filterable_values as _shared_collect_filterable_values,
    filter_value_key as _shared_filter_value_key,
    value_key_matches_range as _shared_value_key_matches_range,
)
from mongoeco.core.search_models import (
    SearchCollectorPlan,
    SearchExecutionMode,
    SearchExecutionOutcome,
    SearchExecutionTrace,
    SearchExplainVerbosity,
)
from mongoeco.core.server_errors import ErrorScope, server_error
from mongoeco.core.sorting import natural_scan_direction, sort_documents
from mongoeco.engines._active_operations import LocalActiveOperationRegistry
from mongoeco.engines._change_dispatch import ConsumerDispatchCoordinator
from mongoeco.engines._memory_collection import MemoryCollection, MemoryIndexMap
from mongoeco.engines._memory_documents import MemoryDocuments, StoredDocument
from mongoeco.engines._memory_search_runtime import (
    execute_search_documents as _execute_memory_search_documents,
    explain_search_documents as _explain_memory_search_documents,
    plan_search_documents as _plan_memory_search_documents,
)
from mongoeco.engines._memory_vector_runtime import (
    MaterializedVectorIndex as _RuntimeMaterializedVectorIndex,
    build_materialized_vector_index as _build_memory_vector_index,
    candidate_positions_for_vector_filter as _memory_candidate_positions_for_vector_filter,
    vector_scores_for_positions as _memory_vector_scores_for_positions,
    vector_scores_for_rows as _memory_vector_scores_for_rows,
)
from mongoeco.engines._runtime_metrics import LocalRuntimeMetrics
from mongoeco.engines._shared_namespace_admin import (
    merge_profile_collection_names,
    merge_profile_database_names,
    namespace_collection_names,
    namespace_collection_options,
    namespace_database_names,
    namespace_exists,
)
from mongoeco.engines._shared_search_admin import (
    build_search_index_documents,
    normalize_search_index_definition,
)
from mongoeco.engines._shared_ttl import (
    coerce_ttl_datetime,
    document_expired_by_ttl,
    ttl_expiration_datetime,
)
from mongoeco.engines._vector_index_cache import (
    VectorIndexCache,
    estimate_materialized_index_bytes,
)
from mongoeco.engines._vector_query_cache import VectorQueryCacheBudget
from mongoeco.engines.base import AsyncStorageEngine
from mongoeco.engines.capabilities import (
    EngineCapabilities,
    SearchEngineCapabilities,
)
from mongoeco.engines.mvcc import MemoryMvccState, MemoryRecordWrite
from mongoeco.engines.profiling import EngineProfiler
from mongoeco.engines.results import (
    CommittedChange,
    DeleteOutcome,
    InsertOutcome,
    MergeOutcome,
    MutationOutcome,
    _RejectedInsertOutcome,
)
from mongoeco.engines.semantic_core import (
    insert_batch_preflight,
    EngineFindSemantics,
    EngineReadExecutionPlan,
    build_query_plan_explanation,
    compile_collection_validation_semantics,
    compile_find_semantics_from_operation,
    compile_update_semantics,
    enforce_collection_document_validation,
    validate_insert_size,
    validate_updated_size,
    iter_filtered_documents,
    iter_find_documents,
    python_find_filter_sort_phases,
)
from mongoeco.engines.snapshots import (
    ReadSnapshot,
    SnapshotPolicy,
    _ImmediateOwnedReadSnapshot,
)
from mongoeco.engines.virtual_indexes import (
    UniqueIndexBuild,
    array_paths_for_index_field,
    collated_id_conflict,
    compound_multikey_array_paths,
    describe_virtual_index_usage,
    document_in_virtual_index,
    existing_index_for_definition,
    normalize_partial_filter_expression,
    query_can_use_index,
    unique_index_conflict,
    unique_index_keys,
    unique_index_values,
    validate_index_definition,
    validate_index_document,
    values_at_index_path,
)
from mongoeco.errors import (
    CollectionInvalid,
    DuplicateKeyError,
    InvalidOperation,
    OperationFailure,
)
from mongoeco.session import ClientSession, EngineTransactionContext
from mongoeco.types import (
    CollationDocument,
    DeleteResult,
    Document,
    DocumentId,
    EngineIndexRecord,
    ExecutionLineageStep,
    Filter,
    IndexDefinition,
    IndexDocument,
    IndexInformation,
    IndexKeySpec,
    ObjectId,
    PhysicalPlanStep,
    ProfilingCommandResult,
    Projection,
    QueryPlanExplanation,
    SearchIndexDefinition,
    SearchIndexDocument,
    UpdateResult,
    default_id_index_definition,
    default_id_index_information,
    default_index_name,
    index_fields,
    is_ordered_index_spec,
    normalize_index_keys,
    special_index_directions,
)


if TYPE_CHECKING:
    from collections.abc import AsyncIterable, Callable, Iterable, Iterator

    from mongoeco.api.operations import FindOperation, UpdateOperation
    from mongoeco.core.search_execution import SearchRequest


class _AsyncLock:
    """Lock compatible con asyncio para uso dentro del motor."""

    def __init__(self) -> None:
        self._lock = asyncio.Lock()

    async def __aenter__(self) -> _AsyncLock:
        await self._lock.acquire()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> bool:
        self._lock.release()
        return False


def _documents_for_write(database, name, options):
    if name not in database:
        database[name] = MemoryDocuments(options.get("collation"))
    return database[name]


def _estimate_retained_python_bytes(*roots: object) -> int:
    """Return a de-duplicated lower bound for retained Python-owned objects.

    Persistent HAMT/native allocations and opaque codec payload referents are
    intentionally not guessed. Their shallow Python owner is still counted,
    while diagnostics label the result as a lower bound rather than a hard
    capacity measurement.
    """
    pending = list(roots)
    visited: set[int] = set()
    total = 0
    while pending:
        item = pending.pop()
        identity = id(item)
        if identity in visited:
            continue
        visited.add(identity)
        total += sys.getsizeof(item)
        if isinstance(item, StoredDocument):
            pending.extend((item.payload, item.identity))
            if item.decoded_wrapped is not None:
                pending.append(item.decoded_wrapped)
            if item.decoded_public is not None:
                pending.append(item.decoded_public)
        elif isinstance(item, dict):
            pending.extend(item.keys())
            pending.extend(item.values())
        elif isinstance(item, (tuple, list, set, frozenset)):
            pending.extend(item)
    return total


_MISSING = object()
_WRITE_CONFLICT = 112


@dataclass(slots=True)
class _MemoryCollectionSnapshot:
    storage: object
    indexes: object
    index_data: object
    search_indexes: object
    collection_registered: bool
    options: object


@dataclass(slots=True)
class _MemoryDocumentUndo:
    db_name: str
    coll_name: str
    storage: dict[str, dict[str, dict[Any, Any]]]
    index_data: dict[
        str,
        dict[str, dict[str, dict[tuple[Any, ...], set[Any]]]],
    ]
    collections: dict[str, set[str]]
    options: dict[str, dict[str, Document]]
    initial_collection: object
    initial_index_data: object
    collection_registered: bool
    initial_options: object
    collection: dict[Any, Any] | None = None
    storage_changes: dict[Any, tuple[object, object]] = dataclass_field(
        default_factory=dict,
    )
    index_changes: dict[
        tuple[str, tuple[Any, ...], Any],
        tuple[bool, bool, bool, int | None],
    ] = dataclass_field(default_factory=dict)
    index_states: dict[
        int, tuple[str, MemoryIndexMap[Any], tuple[object, ...], bool]
    ] = dataclass_field(default_factory=dict)
    initial_collection_state: tuple[object, ...] | None = None


@dataclass(slots=True)
class _MemoryPublication:
    storage: object
    state: MemoryMvccState | None
    changes: list[Document | None] = dataclass_field(default_factory=list)
    touched_namespaces: set[tuple[str, str]] = dataclass_field(default_factory=set)
    touched_databases: set[str] = dataclass_field(default_factory=set)
    catalog_namespaces: set[tuple[str, str]] = dataclass_field(default_factory=set)
    record_keys: set[tuple[tuple[str, str], Any]] = dataclass_field(default_factory=set)
    record_writes: list[MemoryRecordWrite] = dataclass_field(default_factory=list)


@dataclass(slots=True)
class _MemorySearchRuntimeSnapshot:
    ready_at: dict[tuple[str, str, str], object]
    search_cache: dict[tuple[str, str, str], object]
    vector_cache: dict[tuple[str, str, str], object]


type _FilterValueKey = tuple[str, object]


def _add_index_membership(
    index_map: dict[tuple[Any, ...], set[Any]] | MemoryIndexMap[Any],
    key: tuple[Any, ...],
    storage_key: Any,
    *,
    ordinal: int | None = None,
) -> None:
    if isinstance(index_map, MemoryIndexMap):
        index_map.add(key, storage_key, ordinal=ordinal)
        return
    index_map.setdefault(key, set()).add(storage_key)


def _discard_index_membership(
    index_map: dict[tuple[Any, ...], set[Any]] | MemoryIndexMap[Any],
    key: tuple[Any, ...],
    storage_key: Any,
) -> None:
    if isinstance(index_map, MemoryIndexMap):
        index_map.discard(key, storage_key)
        return
    bucket = index_map.get(key)
    if bucket is None:
        return
    bucket.discard(storage_key)
    if not bucket:
        del index_map[key]


@dataclass(frozen=True, slots=True)
class _MaterializedVectorDocument:
    document: Document
    vectors_by_path: dict[str, tuple[float, ...]]
    exists_paths: frozenset[str]
    scalar_values: dict[str, tuple[_FilterValueKey, ...]]


@dataclass(frozen=True, slots=True)
class _MemoryIndexedCandidates:
    storage_keys: Any
    index_map: MemoryIndexMap[Any] | None = None
    index_key: tuple[Any, ...] | None = None

    def ordered_keys(self, *, limit: int | None = None):
        if self.index_map is not None and self.index_key is not None:
            return self.index_map.ordered_storage_keys(
                self.index_key,
                limit=limit,
            )
        return None


@dataclass(frozen=True, slots=True)
class _MaterializedVectorIndex:
    documents: tuple[_MaterializedVectorDocument, ...]
    vector_paths: tuple[str, ...]
    vector_specs: dict[str, dict[str, object]]
    valid_vector_counts: dict[str, int]
    vector_matrices: dict[str, np.ndarray]
    vector_row_positions: dict[str, tuple[int, ...]]
    vector_row_index_by_position: dict[str, dict[int, int]]
    exists_filter_index: dict[str, frozenset[int]]
    scalar_filter_index: dict[str, dict[_FilterValueKey, frozenset[int]]]
    scalar_values_by_path: dict[str, tuple[tuple[int, _FilterValueKey], ...]]


def _filter_value_key(value: object) -> _FilterValueKey | None:
    return _shared_filter_value_key(value)


def _collect_filterable_values(
    value: object,
    *,
    prefix: str = "",
) -> list[tuple[str, set[_FilterValueKey]]]:
    return _shared_collect_filterable_values(value, prefix=prefix)


def _build_materialized_vector_index(
    documents: list[Document],
    definition: SearchIndexDefinition,
) -> _MaterializedVectorIndex:
    return _build_memory_vector_index(documents, definition)


def _value_key_matches_range(
    value_key: _FilterValueKey,
    clause: dict[str, object],
) -> bool:
    return _shared_value_key_matches_range(value_key, clause)


def _candidate_positions_for_vector_filter(
    vector_index: _MaterializedVectorIndex,
    *,
    filter_spec: dict[str, object] | None,
    candidate_positions: tuple[int, ...] | list[int] | None = None,
) -> tuple[list[int] | None, dict[str, object] | None]:
    return _memory_candidate_positions_for_vector_filter(
        vector_index,
        filter_spec=filter_spec,
        candidate_positions=candidate_positions,
    )



def _vector_scores_for_positions(
    vector_index: _MaterializedVectorIndex,
    *,
    query: SearchVectorQuery,
    candidate_positions: list[int],
    limit: int | None,
) -> list[tuple[float, int]]:
    return _memory_vector_scores_for_positions(
        vector_index,
        query=query,
        candidate_positions=candidate_positions,
        limit=limit,
    )


def _vector_scores_for_rows(
    vector_index: _MaterializedVectorIndex,
    *,
    query: SearchVectorQuery,
    candidate_rows: list[int],
    limit: int | None,
) -> list[tuple[float, int]]:
    return _memory_vector_scores_for_rows(
        vector_index,
        query=query,
        candidate_rows=candidate_rows,
        limit=limit,
    )


class MemoryEngine(AsyncStorageEngine):
    capabilities = EngineCapabilities(
        injected_clock=True,
        explicit_read_snapshots=True,
        change_delivery="commit-sequence",
        search=SearchEngineCapabilities(
            metadata_collectors=True,
            highlight=True,
            explain_verbosity=True,
            operators=frozenset({"$search", "$vectorSearch"}),
            vector_similarities=frozenset({"cosine", "dotProduct", "euclidean"}),
        ),
    )
    """Motor de almacenamiento en memoria ultra-rápido."""

    _PROFILE_COLLECTION_NAME = "system.profile"
    sync_inline_collection_operations = frozenset(
        {
            "insert_one",
            "insert_many",
            "find_one",
            "update_one",
            "update_many",
            "replace_one",
            "delete_one",
            "delete_many",
            "count_documents",
            "estimated_document_count",
        },
    )

    def __init__(
        self,
        codec: type[DocumentCodec] = DocumentCodec,
        *,
        aggregation_spill_threshold: int | None = None,
        aggregation_materialization_limit: int | None = 50_000,
        simulate_search_index_latency: float = 0.0,
        change_log_max_entries: int = 10_000,
    ):
        self._storage: dict[str, dict[str, dict[Any, Any]]] = {}
        self._locks: dict[str, _AsyncLock] = {}
        self._indexes: dict[str, dict[str, list[EngineIndexRecord]]] = {}
        self._index_data: dict[
            str,
            dict[str, dict[str, dict[tuple[Any, ...], set[Any]]]],
        ] = {}
        self._search_indexes: dict[
            str,
            dict[str, list[SearchIndexDefinition]],
        ] = {}
        self._search_index_ready_at: dict[tuple[str, str, str], float] = {}
        self._search_document_cache: dict[
            tuple[str, str, str],
            tuple[
                SearchIndexDefinition,
                list[tuple[Document, MaterializedSearchDocument]],
            ],
        ] = {}
        self._vector_document_cache: VectorIndexCache[
            tuple[str, str, str],
            tuple[SearchIndexDefinition, _MaterializedVectorIndex],
        ] = VectorIndexCache(
            size_of=lambda value, limit: estimate_materialized_index_bytes(
                value[1],
                limit,
            ),
        )
        self._vector_query_cache_budget = VectorQueryCacheBudget()
        self._collections: dict[str, set[str]] = {}
        self._collection_options: dict[str, dict[str, Document]] = {}
        self._meta_lock = threading.RLock()
        self._publication_stack: list[_MemoryPublication] = []
        self._document_undo_stack: list[_MemoryDocumentUndo] = []
        self._connection_count = 0
        self._codec = codec
        self._decode_signature_cache: tuple[object, object, bool] | None = None
        self._profiler = EngineProfiler("memory")
        self._runtime_metrics = LocalRuntimeMetrics()
        self._active_operations = LocalActiveOperationRegistry()
        self._mvcc_version = 0
        self._mvcc_states: dict[str, MemoryMvccState] = {}
        self._active_read_views: dict[object, list[tuple[Any, Any]]] = {}
        self._commit_sequence = 0
        self._committed_changes: list[CommittedChange] = []
        self._change_checkpoints: dict[str, int] = {}
        self._change_dispatch = ConsumerDispatchCoordinator()
        if (
            not isinstance(change_log_max_entries, int)
            or isinstance(change_log_max_entries, bool)
            or change_log_max_entries < 1
        ):
            raise ValueError("change_log_max_entries must be positive")
        self._change_log_max_entries = change_log_max_entries
        self._change_pruned_through = 0
        self.aggregation_spill_policy = (
            None
            if aggregation_spill_threshold is None
            else AggregationSpillPolicy(
                threshold=aggregation_spill_threshold,
                codec=codec,
            )
        )
        self.aggregation_cost_policy = (
            None
            if aggregation_materialization_limit is None
            else AggregationCostPolicy(
                max_materialized_documents=aggregation_materialization_limit,
                require_spill_for_blocking_stages=True,
            )
        )
        self._simulate_search_index_latency = max(
            0.0,
            float(simulate_search_index_latency),
        )

    def _mark_search_index_pending(
        self,
        db_name: str,
        coll_name: str,
        index_name: str,
    ) -> None:
        if self._simulate_search_index_latency <= 0:
            self._search_index_ready_at.pop(
                (db_name, coll_name, index_name),
                None,
            )
            return
        self._search_index_ready_at[(db_name, coll_name, index_name)] = (
            time.time() + self._simulate_search_index_latency
        )

    def _search_index_is_ready(
        self,
        db_name: str,
        coll_name: str,
        index_name: str,
    ) -> bool:
        ready_at = self._search_index_ready_at.get(
            (db_name, coll_name, index_name),
        )
        if ready_at is None:
            return True
        if time.time() >= ready_at:
            self._search_index_ready_at.pop(
                (db_name, coll_name, index_name),
                None,
            )
            return True
        return False

    def _clear_search_runtime_cache(self) -> None:
        self._search_document_cache.clear()
        self._vector_document_cache.clear()

    def _invalidate_search_runtime_cache(
        self,
        db_name: str,
        coll_name: str,
        *,
        index_name: str | None = None,
    ) -> None:
        if index_name is not None:
            self._search_document_cache.pop(
                (db_name, coll_name, index_name),
                None,
            )
            self._vector_document_cache.pop(
                (db_name, coll_name, index_name),
                None,
            )
            return
        stale_keys = [
            key
            for key in self._search_document_cache
            if key[0] == db_name and key[1] == coll_name
        ]
        for key in stale_keys:
            self._search_document_cache.pop(key, None)
        stale_vector_keys = [
            key
            for key in self._vector_document_cache
            if key[0] == db_name and key[1] == coll_name
        ]
        for key in stale_vector_keys:
            self._vector_document_cache.pop(key, None)

    def _materialized_search_documents(
        self,
        db_name: str,
        coll_name: str,
        definition: SearchIndexDefinition,
        *,
        context: ClientSession | None,
    ) -> list[tuple[Document, MaterializedSearchDocument]]:
        if context is not None:
            return [
                (document, materialize_search_document(document, definition))
                for document in [
                    self._decode_storage_document(payload)
                    for payload in self._storage_view(context)
                    .get(db_name, {})
                    .get(coll_name, {})
                    .values()
                ]
            ]
        cache_key = (db_name, coll_name, definition.name)
        cached = self._search_document_cache.get(cache_key)
        if cached is not None and cached[0] == definition:
            return cached[1]
        materialized = [
            (document, materialize_search_document(document, definition))
            for document in [
                self._decode_storage_document(payload)
                for payload in self._storage_view(None)
                .get(db_name, {})
                .get(coll_name, {})
                .values()
            ]
        ]
        self._search_document_cache[cache_key] = (definition, materialized)
        return materialized

    def _materialized_vector_index(
        self,
        db_name: str,
        coll_name: str,
        definition: SearchIndexDefinition,
        *,
        context: ClientSession | None,
    ) -> _RuntimeMaterializedVectorIndex:
        cache_key = (db_name, coll_name, definition.name)
        if context is None:
            cached = self._vector_document_cache.get(cache_key)
            if cached is not None and cached[0] == definition:
                return cached[1]
        documents = [
            self._decode_storage_document(payload)
            for payload in self._storage_view(context)
            .get(db_name, {})
            .get(coll_name, {})
            .values()
        ]
        materialized = _build_memory_vector_index(
            documents,
            definition,
            query_cache_budget=self._vector_query_cache_budget,
        )
        if context is None:
            self._vector_document_cache[cache_key] = (definition, materialized)
        return materialized

    def _runtime_diagnostics_info(self) -> dict[str, object]:
        with self._meta_lock:
            mvcc_snapshots = tuple(self._mvcc_states.values())
            read_views = tuple(self._active_read_views.values())
            live_collections = tuple(
                collection
                for collections in self._storage.values()
                for collection in collections.values()
            )
        declared_search_index_count = sum(
            len(indexes)
            for collections in self._search_indexes.values()
            for indexes in collections.values()
        )
        tracked_collection_count = sum(
            len(collections) for collections in self._collections.values()
        )
        collection_option_namespace_count = sum(
            len(collections) for collections in self._collection_options.values()
        )
        index_data_collection_count = sum(
            len(collections) for collections in self._index_data.values()
        )
        transaction_collection_roots = sum(
            len(collections)
            for snapshot in mvcc_snapshots
            for collections in snapshot.storage.values()
        )
        transaction_index_roots = sum(
            len(indexes)
            for snapshot in mvcc_snapshots
            for collections in snapshot.index_data.values()
            for indexes in collections.values()
        )
        retained_roots: list[object] = []
        retained_document_ids: set[int] = set()
        retained_reference_count = 0
        for snapshot in mvcc_snapshots:
            retained_roots.extend(
                (
                    snapshot.storage,
                    snapshot.indexes,
                    snapshot.index_data,
                    snapshot.search_indexes,
                    snapshot.collections,
                    snapshot.collection_options,
                )
            )
            for collections in snapshot.storage.values():
                for collection in collections.values():
                    retained_reference_count += len(collection)
                    retained_document_ids.update(map(id, collection.values()))
        for candidate_items in read_views:
            retained_roots.append(candidate_items)
            retained_reference_count += len(candidate_items)
            retained_document_ids.update(id(data) for _key, data in candidate_items)

        live_document_ids = {
            id(data) for collection in live_collections for data in collection.values()
        }
        return {
            "planner": {
                "engine": "python",
                "pushdownModes": ["python"],
                "hybridSortFallback": False,
            },
            "search": {
                "backend": "python",
                "declaredIndexCount": declared_search_index_count,
                "pendingIndexCount": len(self._search_index_ready_at),
                "simulatedIndexLatencySeconds": self._simulate_search_index_latency,
                "fts5Available": None,
            },
            "caches": {
                "trackedCollections": tracked_collection_count,
                "collectionOptionNamespaces": collection_option_namespace_count,
                "indexDataCollections": index_data_collection_count,
                "vectorQueries": self._vector_query_cache_budget.stats(),
                "vectorIndexes": self._vector_document_cache.stats(),
            },
            "mvcc": {
                "activeSnapshots": len(mvcc_snapshots),
                "activeReadSnapshots": len(read_views),
                "writeSnapshots": sum(
                    snapshot.has_writes for snapshot in mvcc_snapshots
                ),
                "retainedCollectionRoots": transaction_collection_roots,
                "retainedIndexRoots": transaction_index_roots,
                "retainedReferences": retained_reference_count,
                "retainedDocumentVersions": len(retained_document_ids),
                "supersededDocumentVersions": len(
                    retained_document_ids - live_document_ids
                ),
                "retainedBytes": _estimate_retained_python_bytes(*retained_roots),
                "retainedBytesEstimateKind": "python-lower-bound",
            },
            "changeDelivery": {
                "maxEntries": self._change_log_max_entries,
                "pendingEntries": len(self._committed_changes),
                "consumerCount": len(self._change_checkpoints),
                "newestSequence": self._commit_sequence,
                "prunedThrough": self._change_pruned_through,
                "minimumCheckpoint": min(
                    self._change_checkpoints.values(),
                    default=self._commit_sequence,
                ),
            },
        }

    _coerce_ttl_datetime = staticmethod(coerce_ttl_datetime)

    def _document_expired_by_ttl(
        self,
        document: Document,
        index: EngineIndexRecord,
        *,
        now: datetime.datetime,
    ) -> bool:
        if not document_in_virtual_index(document, index):
            return False
        return document_expired_by_ttl(
            document,
            index,
            now=now,
            extract_values=QueryEngine.extract_values,
        )

    @staticmethod
    def _ttl_now() -> datetime.datetime:
        return (current_execution_now() or utc_bson_now()).replace(
            tzinfo=datetime.UTC,
        )

    def _purge_expired_documents_locked(
        self,
        db_name: str,
        coll_name: str,
        *,
        context: ClientSession | None = None,
        indexes_view: dict[str, dict[str, list[EngineIndexRecord]]] | None = None,
        index_data_view: (
            dict[
                str,
                dict[str, dict[str, dict[tuple[Any, ...], set[Any]]]],
            ]
            | None
        ) = None,
        storage_view: dict[str, dict[str, dict[Any, Any]]] | None = None,
        now: datetime.datetime,
    ) -> int:
        indexes_source = (
            indexes_view if indexes_view is not None else self._indexes_view(context)
        )
        storage_source = (
            storage_view if storage_view is not None else self._storage_view(context)
        )
        index_data_source = (
            index_data_view
            if index_data_view is not None
            else self._index_data_view(context)
        )
        coll_indexes = indexes_source.get(db_name, {}).get(coll_name, [])
        ttl_indexes = [
            index for index in coll_indexes if index.expire_after_seconds is not None
        ]
        if not ttl_indexes:
            return 0
        coll = storage_source.get(db_name, {}).get(coll_name, {})
        if not coll:
            return 0
        candidate_storage_keys: set[Any] = set()
        proportional_candidates = True
        coll_index_data = index_data_source.get(db_name, {}).get(coll_name, {})
        for index in ttl_indexes:
            index_map = coll_index_data.get(str(index.name))
            if not isinstance(index_map, MemoryIndexMap):
                proportional_candidates = False
                break
            candidate_storage_keys.update(index_map.expired_storage_keys(now))
        candidates = (
            coll.ordered_keys(candidate_storage_keys)
            if proportional_candidates and isinstance(coll, MemoryCollection)
            else list(coll)
        )
        expired_storage_keys: list[Any] = []
        for storage_key in candidates:
            data = coll.get(storage_key, _MISSING)
            if data is _MISSING:
                continue
            document = self._borrow_storage_document(data)
            if any(
                self._document_expired_by_ttl(document, index, now=now)
                for index in ttl_indexes
            ):
                assert_document_matches_storage_key(
                    document,
                    storage_key,
                    storage_key_for_id=self._storage_key,
                )
                expired_storage_keys.append(storage_key)
        if not expired_storage_keys:
            return 0
        with self._document_state_rollback_locked(
            db_name,
            coll_name,
            context=context,
            storage=storage_source,
            indexes=indexes_source,
            index_data=index_data_source,
            search_indexes=self._search_indexes_view(context),
            collections=self._collections_view(context),
            options=self._collection_options_view(context),
        ):
            for storage_key in expired_storage_keys:
                document = self._borrow_storage_document(coll[storage_key])
                self._update_indexes_locked(
                    db_name,
                    coll_name,
                    storage_key,
                    document,
                    action="delete",
                    index_data_view=index_data_source,
                    indexes_view=indexes_source,
                )
                self._delete_storage_document_locked(coll, storage_key)
                self._record_committed_payload(
                    context,
                    self._change_payload(
                        operation_type="delete",
                        db_name=db_name,
                        coll_name=coll_name,
                        document_key={"_id": document["_id"]},
                    ) if "_id" in document else None,
                )
        return len(expired_storage_keys)

    def _assert_expired_documents_have_stable_identity_locked(
        self,
        db_name: str,
        coll_name: str,
        ttl_indexes: list[EngineIndexRecord],
        *,
        context: ClientSession | None = None,
        storage_view: dict[str, dict[str, dict[Any, Any]]] | None = None,
    ) -> None:
        effective_ttl_indexes = [
            index for index in ttl_indexes if index.expire_after_seconds is not None
        ]
        if not effective_ttl_indexes:
            return
        storage_source = (
            storage_view if storage_view is not None else self._storage_view(context)
        )
        coll = storage_source.get(db_name, {}).get(coll_name, {})
        if not coll:
            return
        now = self._ttl_now()
        for storage_key, data in coll.items():
            document = self._borrow_storage_document(data)
            if not any(
                self._document_expired_by_ttl(document, index, now=now)
                for index in effective_ttl_indexes
            ):
                continue
            assert_document_matches_storage_key(
                document,
                storage_key,
                storage_key_for_id=self._storage_key,
            )

    def _decode_storage_document(
        self,
        payload: object,
        *,
        preserve_bson_wrappers: bool = True,
    ) -> Document:
        if isinstance(payload, StoredDocument):
            if preserve_bson_wrappers:
                return self._copy_document_containers(
                    self._borrow_storage_document(payload),
                )
            payload = payload.payload
        return self._decode_codec_payload(
            payload,
            preserve_bson_wrappers=preserve_bson_wrappers,
        )

    def _borrow_storage_document(
        self,
        payload: object,
        *,
        preserve_bson_wrappers: bool = True,
    ) -> Document:
        if isinstance(payload, StoredDocument):
            if preserve_bson_wrappers and payload.decoded_wrapped is not None:
                return payload.decoded_wrapped
            raw_payload = payload.payload
        else:
            raw_payload = payload
        decoded = self._decode_codec_payload(
            raw_payload,
            preserve_bson_wrappers=preserve_bson_wrappers,
        )
        if isinstance(payload, StoredDocument) and preserve_bson_wrappers:
            # A custom decoder may reuse its output buffer on the next call.
            # Cached versions must own that output before another decode runs.
            if self._codec is not DocumentCodec:
                decoded = deepcopy(decoded)
            payload.decoded_wrapped = decoded
        return decoded

    def _decode_codec_payload(
        self,
        payload: object,
        *,
        preserve_bson_wrappers: bool,
    ) -> Document:
        decode = self._codec.decode
        if not self._decode_accepts_preserve_bson_wrappers(decode):
            return decode(payload)
        return decode(payload, preserve_bson_wrappers=preserve_bson_wrappers)

    def _decode_accepts_preserve_bson_wrappers(self, decode: object) -> bool:
        decode_identity = getattr(decode, "__func__", decode)
        cached = self._decode_signature_cache
        if (
            cached is not None
            and cached[0] is self._codec
            and cached[1] is decode_identity
        ):
            return cached[2]
        try:
            parameters = inspect.signature(decode).parameters
        except (TypeError, ValueError):
            accepts_preserve = False
        else:
            accepts_preserve = "preserve_bson_wrappers" in parameters
        self._decode_signature_cache = (
            self._codec,
            decode_identity,
            accepts_preserve,
        )
        return accepts_preserve

    def _borrow_public_storage_document(self, payload: object) -> Document:
        if isinstance(payload, StoredDocument):
            if payload.decoded_public is not None:
                return payload.decoded_public
            public_document = DocumentCodec.to_public(
                self._borrow_storage_document(payload),
            )
            payload.decoded_public = public_document
            return public_document
        return DocumentCodec.to_public(
            self._borrow_storage_document(
                payload,
                preserve_bson_wrappers=False,
            ),
        )

    def _encode_storage_document(
        self, document: Document, collation=None
    ) -> StoredDocument:
        # External codecs own their stored representation, including legacy rows.
        return StoredDocument(
            self._codec.encode(document),
            document if self._codec is DocumentCodec else None,
            collation,
        )

    def _copy_document_containers(self, value: object) -> object:

        if isinstance(value, _RuntimeReadDocument):
            return _RuntimeReadDocument(
                self._copy_document_containers(dict(value)), value.runtime_metadata
            )
        if isinstance(value, dict):
            return {
                key: self._copy_document_containers(item) for key, item in value.items()
            }
        if isinstance(value, list):
            return [self._copy_document_containers(item) for item in value]
        return value

    @override
    def create_session_state(self, session: ClientSession) -> None:
        engine_key = f"memory:{id(self)}"
        session.bind_engine_context(
            EngineTransactionContext(
                engine_key=engine_key,
                connected=self._connection_count > 0,
                supports_transactions=True,
                transaction_active=False,
                metadata={"snapshot_version": self._mvcc_version},
            ),
        )
        session.register_transaction_hooks(
            engine_key,
            start=self._start_session_transaction,
            commit=self._commit_session_transaction,
            abort=self._abort_session_transaction,
        )

    def _engine_key(self) -> str:
        return f"memory:{id(self)}"

    def _sync_session_state(
        self,
        session: ClientSession,
        *,
        transaction_active: bool | None = None,
        snapshot_version: int | None = None,
    ) -> None:
        state = session.get_engine_context(self._engine_key())
        if state is None:
            return
        state.connected = self._connection_count > 0
        if transaction_active is not None:
            state.transaction_active = transaction_active
        if snapshot_version is not None:
            state.metadata["snapshot_version"] = snapshot_version

    def _start_session_transaction(self, session: ClientSession) -> None:
        with self._meta_lock:
            self._ensure_publication_boundary()
            snapshot = MemoryMvccState.capture(
                snapshot_version=self._mvcc_version,
                storage=self._storage,
                indexes=self._indexes,
                index_data=self._index_data,
                search_indexes=self._search_indexes,
                collections=self._collections,
                collection_options=self._collection_options,
            )
            self._mvcc_states[session.session_id] = snapshot
        self._sync_session_state(
            session,
            transaction_active=True,
            snapshot_version=snapshot.snapshot_version,
        )

    @staticmethod
    def _write_conflict():
        return server_error(
            "Write conflict during transaction",
            code=_WRITE_CONFLICT,
            scope=ErrorScope.COMMAND,
            context={"errorLabels": ["TransientTransactionError"]},
        )

    def _commit_session_transaction(self, session: ClientSession) -> None:
        with self._meta_lock:
            self._ensure_publication_boundary()
            snapshot = self._mvcc_states.get(session.session_id)
            if snapshot is not None:
                if not snapshot.has_writes:
                    self._mvcc_states.pop(session.session_id)
                    self._sync_session_state(
                        session,
                        transaction_active=False,
                        snapshot_version=self._mvcc_version,
                    )
                    return
                if snapshot.has_write_conflict():
                    raise self._write_conflict()
                sequence, changes, pruned_through = (
                    self._prepare_committed_changes_locked(
                        snapshot.pending_changes,
                    )
                )
                roots = self._prepare_transaction_write_set_locked(snapshot)
                (
                    self._storage,
                    self._indexes,
                    self._index_data,
                    self._search_indexes,
                    self._collections,
                    self._collection_options,
                ) = roots
                self._mvcc_states.pop(session.session_id, None)
                self._commit_sequence = sequence
                self._committed_changes = changes
                self._change_pruned_through = pruned_through
                self._publish_write_scopes(
                    snapshot.touched_namespaces, snapshot.touched_databases,
                    snapshot.catalog_namespaces,
                    {
                        (write.namespace, key) for write in snapshot.record_writes
                        for key in (write.source, write.target)
                    } if self._mvcc_states else (),
                )
                self._invalidate_transaction_search_runtime_cache(snapshot)
        self._sync_session_state(
            session,
            transaction_active=False,
            snapshot_version=self._mvcc_version,
        )

    @staticmethod
    def _prepare_transaction_nested_root[V](
        live: dict[str, dict[str, V]],
        transaction: dict[str, dict[str, V]],
        *,
        touched_namespaces: set[tuple[str, str]],
        touched_databases: set[str],
    ) -> dict[str, dict[str, V]]:
        prepared = live.copy()
        for db_name in touched_databases:
            if db_name in transaction:
                prepared[db_name] = transaction[db_name]
            else:
                prepared.pop(db_name, None)
        namespaces_by_database: dict[str, set[str]] = {}
        for db_name, coll_name in touched_namespaces:
            if db_name in touched_databases:
                continue
            namespaces_by_database.setdefault(db_name, set()).add(coll_name)
        for db_name, coll_names in namespaces_by_database.items():
            prepared_db = live.get(db_name, {}).copy()
            transaction_db = transaction.get(db_name)
            for coll_name in coll_names:
                if transaction_db is not None and coll_name in transaction_db:
                    prepared_db[coll_name] = transaction_db[coll_name]
                else:
                    prepared_db.pop(coll_name, None)
            if prepared_db:
                prepared[db_name] = prepared_db
            else:
                prepared.pop(db_name, None)
        return prepared

    @staticmethod
    def _prepare_transaction_collection_root(
        live: dict[str, set[str]],
        transaction: dict[str, set[str]],
        *,
        touched_namespaces: set[tuple[str, str]],
        touched_databases: set[str],
    ) -> dict[str, set[str]]:
        prepared = live.copy()
        for db_name in touched_databases:
            if db_name in transaction:
                prepared[db_name] = transaction[db_name]
            else:
                prepared.pop(db_name, None)
        namespaces_by_database: dict[str, set[str]] = {}
        for db_name, coll_name in touched_namespaces:
            if db_name in touched_databases:
                continue
            namespaces_by_database.setdefault(db_name, set()).add(coll_name)
        for db_name, coll_names in namespaces_by_database.items():
            prepared_db = live.get(db_name, set()).copy()
            transaction_db = transaction.get(db_name, set())
            for coll_name in coll_names:
                if coll_name in transaction_db:
                    prepared_db.add(coll_name)
                else:
                    prepared_db.discard(coll_name)
            if prepared_db:
                prepared[db_name] = prepared_db
            else:
                prepared.pop(db_name, None)
        return prepared

    def _prepare_transaction_write_set_locked(
        self,
        snapshot: MemoryMvccState,
    ) -> tuple[
        dict[str, dict[str, dict[Any, Any]]],
        dict[str, dict[str, list[EngineIndexRecord]]],
        dict[str, dict[str, dict[str, dict[tuple[Any, ...], set[Any]]]]],
        dict[str, dict[str, list[SearchIndexDefinition]]],
        dict[str, set[str]],
        dict[str, dict[str, Document]],
    ]:
        scope = {
            "touched_namespaces": snapshot.touched_namespaces,
            "touched_databases": snapshot.touched_databases,
        }
        roots = (
            self._prepare_transaction_nested_root(
                self._storage,
                snapshot.storage,
                **scope,
            ),
            self._prepare_transaction_nested_root(
                self._indexes,
                snapshot.indexes,
                **scope,
            ),
            self._prepare_transaction_nested_root(
                self._index_data,
                snapshot.index_data,
                **scope,
            ),
            self._prepare_transaction_nested_root(
                self._search_indexes,
                snapshot.search_indexes,
                **scope,
            ),
            self._prepare_transaction_collection_root(
                self._collections,
                snapshot.collections,
                **scope,
            ),
            self._prepare_transaction_nested_root(
                self._collection_options,
                snapshot.collection_options,
                **scope,
            ),
        )

        overlapping = snapshot.touched_namespaces & snapshot.concurrent_namespaces
        if overlapping:
            self._merge_transaction_records(snapshot, overlapping, roots[0], roots[2])
        return roots

    def _merge_transaction_records(self, snapshot, namespaces, storage, index_data):
        # Both roots belong to the candidate commit. Clone live per-collection
        # structures before replay so a conflict cannot expose half a transaction.
        for db, coll in namespaces:
            live = self._storage.get(db, {}).get(coll)
            if live is None:
                live = MemoryDocuments(
                    self._collection_options.get(db, {}).get(coll, {}).get("collation")
                )
            storage.setdefault(db, {})[coll] = live.copy()
            indexes = self._index_data.get(db, {}).get(coll, {})
            index_data.setdefault(db, {})[coll] = {
                name: entries.copy()
                if isinstance(entries, MemoryIndexMap)
                else deepcopy(entries)
                for name, entries in indexes.items()
            }

        for write in snapshot.record_writes:
            if write.namespace not in namespaces:
                continue
            db, coll = write.namespace
            records = storage[db][coll]
            if (
                (write.namespace, write.source) in snapshot.concurrent_records
                or (write.namespace, write.target) in snapshot.concurrent_records
                or records.get(write.source, _MISSING) is not write.before
                or (write.source != write.target and write.target in records)
            ):
                raise self._write_conflict()
            index_views = {
                "index_data_view": index_data,
                "publication_collection": records,
            }
            if write.before is not _MISSING:
                self._update_indexes_locked(
                    db,
                    coll,
                    write.source,
                    self._borrow_storage_document(write.before),
                    action="delete",
                    **index_views,
                )
            if write.after is _MISSING:
                del records[write.source]
                continue
            document = self._borrow_storage_document(write.after)
            try:
                self._ensure_unique_indexes(
                    db,
                    coll,
                    document,
                    storage_view=storage,
                    index_data_view=index_data,
                    exclude_storage_key=write.source
                    if write.before is not _MISSING
                    else None,
                    check_id_storage=True,
                    scan_payload_id=True,
                )
            except DuplicateKeyError as exc:
                raise self._write_conflict() from exc
            if write.source != write.target:
                if isinstance(records, MemoryCollection):
                    records.replace_key(write.source, write.target)
                else:
                    del records[write.source]
            records[write.target] = write.after
            self._update_indexes_locked(db, coll, write.target, document, **index_views)

    def _invalidate_transaction_search_runtime_cache(
        self,
        snapshot: MemoryMvccState,
    ) -> None:
        for db_name in snapshot.touched_databases:
            for cache in (
                self._search_document_cache,
                self._vector_document_cache,
            ):
                for key in [key for key in cache if key[0] == db_name]:
                    cache.pop(key, None)
        for db_name, coll_name in snapshot.touched_namespaces:
            if db_name not in snapshot.touched_databases:
                self._invalidate_search_runtime_cache(db_name, coll_name)

    def register_change_consumer(
        self,
        consumer_id: str,
        *,
        initial_checkpoint: int | None = None,
        durable: bool = False,
    ) -> int:
        with self._meta_lock:
            requested = (
                self._commit_sequence
                if initial_checkpoint is None
                else initial_checkpoint
            )
            if (
                durable
                and isinstance(requested, int)
                and not isinstance(requested, bool)
                and requested > 0
                and self._commit_sequence == 0
                and not self._change_checkpoints
                and not self._storage
                and not self._collections
                and not self._indexes
                and not self._search_indexes
            ):
                # A pristine Memory engine may resume its durable local history.
                # Documents remain volatile; only the already journaled sequence
                # is adopted. Other consumers cannot read the missing engine log.
                self._commit_sequence = requested
                self._change_pruned_through = requested
            if requested > self._commit_sequence:
                raise OperationFailure(
                    "change consumer checkpoint is ahead of committed history",
                )
            if requested < self._change_pruned_through:
                raise OperationFailure(
                    "change consumer checkpoint is behind retained history",
                )
            checkpoint = self._change_checkpoints.setdefault(
                consumer_id,
                requested,
            )
            return checkpoint

    def dispatch_committed_changes(
        self,
        consumer_id: str,
        consumer: Callable[[CommittedChange], None],
    ) -> None:
        with self._change_dispatch.hold(consumer_id):
            with self._meta_lock:
                if consumer_id not in self._change_checkpoints:
                    message = "change consumer must be registered before writes"
                    raise RuntimeError(message)
                checkpoint = self._change_checkpoints[consumer_id]
                if checkpoint < self._change_pruned_through:
                    raise OperationFailure(
                        "change consumer checkpoint is behind retained history",
                    )
                changes = tuple(
                    change
                    for change in self._committed_changes
                    if change.sequence > checkpoint
                )
            for change in changes:
                consumer(change.for_delivery())
                with self._meta_lock:
                    self._change_checkpoints[consumer_id] = max(
                        self._change_checkpoints[consumer_id],
                        change.sequence,
                    )
                    self._prune_committed_changes_locked()

    def unregister_change_consumer(self, consumer_id: str) -> None:
        with self._meta_lock:
            self._change_checkpoints.pop(consumer_id, None)
            self._prune_committed_changes_locked()
        self._change_dispatch.retire(consumer_id)

    def _prune_committed_changes_locked(self) -> None:
        acknowledged_floor = min(
            self._change_checkpoints.values(),
            default=self._commit_sequence,
        )
        capacity_floor = max(
            0,
            self._commit_sequence - self._change_log_max_entries,
        )
        target = max(
            self._change_pruned_through,
            acknowledged_floor,
            capacity_floor,
        )
        if target <= self._change_pruned_through:
            return
        self._committed_changes = [
            change for change in self._committed_changes if change.sequence > target
        ]
        self._change_pruned_through = target

    def _record_committed_change(
        self,
        context: OperationContext | None,
        payload: Document,
    ) -> int | None:
        if context is None or context.publication is ChangePublicationPolicy.DISABLED:
            return None
        committed_payload = (
            None
            if context.publication is ChangePublicationPolicy.RECORD_GAP
            else deepcopy(payload)
        )
        return self._record_committed_payload(context.session, committed_payload)

    def _record_namespace_changes(self, context, payloads):
        for payload in payloads:
            self._record_committed_payload(context, payload)

    def _record_committed_payload(
        self,
        session: ClientSession | None,
        committed_payload: Document | None,
    ) -> int | None:
        """Record request or maintenance effects inside the same atomic scope."""
        with self._meta_lock:
            if not self._publication_stack:
                message = "change recording requires an active publication scope"
                raise InvalidOperation(message)
            publication = self._publication_stack[-1]
            if publication.state is not self._active_mvcc_state(session):
                message = "change publication belongs to another storage view"
                raise InvalidOperation(message)
            publication.changes.append(committed_payload)
            if publication.state is not None:
                return None
            return self._commit_sequence + sum(
                len(frame.changes) for frame in self._publication_stack
            )

    def _prepare_committed_changes_locked(
        self,
        payloads: list[Document | None],
    ) -> tuple[int, list[CommittedChange], int]:
        """Build the complete outbox successor before installing any state."""
        if not payloads:
            return (
                self._commit_sequence,
                self._committed_changes,
                self._change_pruned_through,
            )
        sequence = self._commit_sequence + len(payloads)
        changes = self._committed_changes + [
            CommittedChange(
                sequence=self._commit_sequence + ordinal,
                payload=deepcopy(payload),
            )
            for ordinal, payload in enumerate(payloads, start=1)
        ]
        floor = max(
            self._change_pruned_through,
            min(self._change_checkpoints.values(), default=sequence),
            0,
            sequence - self._change_log_max_entries,
        )
        return (
            sequence,
            [change for change in changes if change.sequence > floor],
            floor,
        )

    _change_payload = staticmethod(build_change_payload)

    def _abort_session_transaction(self, session: ClientSession) -> None:
        with self._meta_lock:
            self._ensure_publication_boundary()
            self._mvcc_states.pop(session.session_id, None)
        self._sync_session_state(
            session,
            transaction_active=False,
            snapshot_version=self._mvcc_version,
        )

    def _ensure_session_can_use_engine(
        self,
        context: ClientSession | None,
    ) -> None:
        if context is None:
            return
        if context.get_engine_context(self._engine_key()) is None:
            raise InvalidOperation(
                "This session was not created by this MemoryEngine",
            )
        context._ensure_transaction_available()

    def _active_mvcc_state(
        self,
        context: ClientSession | None,
    ) -> MemoryMvccState | None:
        self._ensure_session_can_use_engine(context)
        if context is None or not context.in_transaction:
            return None
        state = self._mvcc_states.get(context.session_id)
        if state is None:
            raise InvalidOperation(
                "This session does not own an active MemoryEngine transaction",
            )
        return state

    def _storage_view(
        self,
        context: ClientSession | None,
    ) -> dict[str, dict[str, dict[Any, Any]]]:
        state = self._active_mvcc_state(context)
        return self._storage if state is None else state.storage

    def _indexes_view(
        self,
        context: ClientSession | None,
    ) -> dict[str, dict[str, list[EngineIndexRecord]]]:
        state = self._active_mvcc_state(context)
        return self._indexes if state is None else state.indexes

    def _collections_view(
        self,
        context: ClientSession | None,
    ) -> dict[str, set[str]]:
        state = self._active_mvcc_state(context)
        return self._collections if state is None else state.collections

    def _search_indexes_view(
        self,
        context: ClientSession | None,
    ) -> dict[str, dict[str, list[SearchIndexDefinition]]]:
        state = self._active_mvcc_state(context)
        return self._search_indexes if state is None else state.search_indexes

    def _index_data_view(
        self,
        context: ClientSession | None,
    ) -> dict[str, dict[str, dict[str, dict[tuple[Any, ...], set[Any]]]]]:
        state = self._active_mvcc_state(context)
        return self._index_data if state is None else state.index_data

    def _rebuild_index_data_locked(
        self,
        db_name: str,
        coll_name: str,
        index: EngineIndexRecord,
        *,
        index_data_view: dict | None = None,
        storage_view: dict | None = None,
    ) -> None:
        if index_data_view is None:
            index_data_view = self._index_data
        if storage_view is None:
            storage_view = self._storage

        db_data = index_data_view.setdefault(db_name, {})
        coll_data = db_data.setdefault(coll_name, {})
        index_map = MemoryIndexMap()
        coll_data[index["name"]] = index_map

        coll_storage = storage_view.get(db_name, {}).get(coll_name, {})
        for storage_key, data in coll_storage.items():
            doc = self._borrow_storage_document(data)
            if index.expire_after_seconds is not None:
                index_map.set_expiration(
                    storage_key,
                    ttl_expiration_datetime(
                        QueryEngine.extract_values(doc, index.fields[0]),
                        expire_after_seconds=index.expire_after_seconds,
                    ),
                )
            if not document_in_virtual_index(doc, index):
                continue
            for key in self._index_keys(doc, index["fields"]):
                index_map.add(
                    key,
                    storage_key,
                    ordinal=(
                        coll_storage.ordinal_for(storage_key)
                        if isinstance(coll_storage, MemoryCollection)
                        else None
                    ),
                )

    def _update_indexes_locked(
        self,
        db_name: str,
        coll_name: str,
        storage_key: Any,
        document: Document,
        *,
        action: str = "insert",
        index_data_view: dict | None = None,
        indexes_view: dict | None = None,
        publication_collection: dict | None = None,
    ) -> None:
        if indexes_view is None:
            indexes_view = self._indexes
        if index_data_view is None:
            index_data_view = self._index_data

        indexes = indexes_view.get(db_name, {}).get(coll_name, [])
        if not indexes:
            return

        db_data = index_data_view.setdefault(db_name, {})
        coll_data = db_data.setdefault(coll_name, {})
        if publication_collection is None:
            publication_storage = (
                self._publication_stack[-1].storage
                if self._publication_stack
                else self._storage
            )
            publication_collection = publication_storage.get(db_name, {}).get(
                coll_name,
                {},
            )
        natural_ordinal = (
            publication_collection.ordinal_for(storage_key)
            if (
                isinstance(publication_collection, MemoryCollection)
                and storage_key in publication_collection
            )
            else None
        )

        for index in indexes:
            existing_index_map = coll_data.get(index.name)
            index_map = coll_data.setdefault(index.name, MemoryIndexMap())
            if index.expire_after_seconds is not None and isinstance(
                index_map,
                MemoryIndexMap,
            ):
                self._record_index_state_undo_locked(
                    (db_name, coll_name),
                    str(index.name),
                    index_map,
                    index_data=index_data_view,
                    remove_on_rollback=existing_index_map is None,
                )
                index_map.set_expiration(
                    storage_key,
                    None
                    if action == "delete"
                    else ttl_expiration_datetime(
                        QueryEngine.extract_values(document, index.fields[0]),
                        expire_after_seconds=index.expire_after_seconds,
                    ),
                )
            if action == "insert" and not document_in_virtual_index(document, index):
                continue
            for key in self._index_keys(document, index["fields"]):
                self._record_index_membership_undo_locked(
                    db_name,
                    coll_name,
                    str(index["name"]),
                    key,
                    storage_key,
                    index_data=index_data_view,
                )
                if action == "insert":
                    _add_index_membership(
                        index_map,
                        key,
                        storage_key,
                        ordinal=natural_ordinal,
                    )
                elif key in index_map:
                    _discard_index_membership(index_map, key, storage_key)

    def _collection_options_view(
        self,
        context: ClientSession | None,
    ) -> dict[str, dict[str, Document]]:
        state = self._active_mvcc_state(context)
        return self._collection_options if state is None else state.collection_options

    def _lock_key(self, db: str, coll: str) -> str:
        return f"{db}.{coll}"

    def _get_lock(self, db: str, coll: str) -> _AsyncLock:
        key = f"{db}.{coll}"
        with self._meta_lock:
            return self._locks.setdefault(key, _AsyncLock())

    def _record_operation_metadata(
        self,
        context: ClientSession | None,
        *,
        operation: str,
        comment: object | None,
        max_time_ms: int | None,
        hint: str | IndexKeySpec | None,
    ) -> None:
        if context is None:
            return
        self._ensure_session_can_use_engine(context)
        context.update_engine_state(
            f"memory:{id(self)}",
            last_operation={
                "operation": operation,
                "comment": comment,
                "max_time_ms": max_time_ms,
                "hint": hint,
                "recorded_at": time.monotonic(),
            },
        )

    def _record_profile_event(
        self,
        db_name: str,
        *,
        op: str,
        command: dict[str, object],
        duration_micros: int,
        execution_lineage: tuple[ExecutionLineageStep, ...] = (),
        fallback_reason: str | None = None,
        ok: float = 1.0,
        errmsg: str | None = None,
    ) -> None:
        self._runtime_metrics.record(op)
        self._profiler.record(
            db_name,
            op=op,
            namespace=f"{db_name}.{self._PROFILE_COLLECTION_NAME}",
            command=command,
            duration_micros=duration_micros,
            execution_lineage=execution_lineage,
            fallback_reason=fallback_reason,
            ok=ok,
            errmsg=errmsg,
        )

    def _profile_is_active(
        self,
        db_name: str,
        *,
        duration_micros: int | None = None,
    ) -> bool:
        return self._profiler.is_active(
            db_name,
            duration_micros=duration_micros,
        )

    def _record_runtime_opcounter(self, op: str, *, amount: int = 1) -> None:
        self._runtime_metrics.record(op, amount=amount)

    def _runtime_opcounters_snapshot(self) -> dict[str, int]:
        return self._runtime_metrics.snapshot()

    def _begin_active_operation(
        self,
        *,
        command_name: str,
        operation_type: str,
        namespace: str | None,
        session_id: str | None = None,
        cursor_id: int | None = None,
        connection_id: int | None = None,
        comment: object | None = None,
        max_time_ms: int | None = None,
        killable: bool = True,
        metadata: dict[str, object] | None = None,
    ):
        return self._active_operations.begin(
            command_name=command_name,
            operation_type=operation_type,
            namespace=namespace,
            session_id=session_id,
            cursor_id=cursor_id,
            connection_id=connection_id,
            comment=comment,
            max_time_ms=max_time_ms,
            killable=killable,
            metadata=metadata,
        )

    def _complete_active_operation(self, opid: str) -> None:
        self._active_operations.complete(opid)

    def _snapshot_active_operations(self) -> list[dict[str, object]]:
        return self._active_operations.snapshot()

    def _cancel_active_operation(self, opid: str) -> bool:
        return self._active_operations.cancel(opid)

    def _is_profile_namespace(self, coll_name: str) -> bool:
        return coll_name == self._PROFILE_COLLECTION_NAME

    def _profile_documents(self, db_name: str) -> list[Document]:
        return self._profiler.list_entries(db_name)

    def _resolve_hint_index(
        self,
        db_name: str,
        coll_name: str,
        hint: str | IndexKeySpec | None,
        *,
        indexes: list[EngineIndexRecord] | None = None,
        plan: QueryNode | None = None,
        dialect: MongoDialect = MONGODB_DIALECT_70,
        collation: CollationDocument | None = None,
    ) -> EngineIndexRecord | None:
        if hint is None:
            return None
        if natural_scan_direction(None, hint) is not None:
            return None

        if isinstance(hint, str):
            if hint == "_id_":
                return EngineIndexRecord(
                    name="_id_",
                    physical_name=None,
                    fields=["_id"],
                    key=[("_id", 1)],
                    unique=True,
                )
        else:
            normalized_hint = normalize_index_keys(hint)
            if self._is_builtin_id_index(normalized_hint):
                return EngineIndexRecord(
                    name="_id_",
                    physical_name=None,
                    fields=["_id"],
                    key=[("_id", 1)],
                    unique=True,
                )

        if indexes is None:
            indexes = deepcopy(
                self._indexes.get(db_name, {}).get(coll_name, []),
            )

        for index in indexes:
            if isinstance(hint, str):
                if index["name"] == hint:
                    if index.get("hidden"):
                        raise OperationFailure(
                            "hint does not correspond to a usable index for this query",
                        )
                    if plan is not None and not query_can_use_index(
                        index,
                        plan,
                        dialect=dialect,
                        collation=collation,
                    ):
                        raise OperationFailure(
                            "hint does not correspond to a usable index for this query",
                        )
                    return deepcopy(index)
            elif index["key"] == normalized_hint:
                if index.get("hidden"):
                    raise OperationFailure(
                        "hint does not correspond to a usable index for this query",
                    )
                if plan is not None and not query_can_use_index(
                    index,
                    plan,
                    dialect=dialect,
                    collation=collation,
                ):
                    raise OperationFailure(
                        "hint does not correspond to a usable index for this query",
                    )
                return deepcopy(index)

        raise OperationFailure("hint does not correspond to an existing index", code=2)

    def _storage_key(self, value: Any) -> Any:
        return self._typed_engine_key(value)

    def _register_collection_locked(
        self,
        db_name: str,
        coll_name: str,
        *,
        options: Document | None = None,
        collections: dict[str, set[str]] | None = None,
        collection_options: dict[str, dict[str, Document]] | None = None,
    ) -> None:
        target_collections = self._collections if collections is None else collections
        target_options = (
            self._collection_options
            if collection_options is None
            else collection_options
        )
        copied_options = deepcopy(options or {})
        target_collections.setdefault(db_name, set()).add(coll_name)
        db_options = target_options.setdefault(db_name, {})
        db_options.setdefault(coll_name, copied_options)

    def _prune_collection_registry_locked(
        self,
        db_name: str,
        coll_name: str,
        *,
        collections: dict[str, set[str]] | None = None,
        collection_options: dict[str, dict[str, Document]] | None = None,
    ) -> None:
        target_collections = self._collections if collections is None else collections
        target_options = (
            self._collection_options
            if collection_options is None
            else collection_options
        )
        collections = target_collections.get(db_name)
        if collections is None:
            return
        collections.discard(coll_name)
        if not collections:
            del target_collections[db_name]
        db_options = target_options.get(db_name)
        if db_options is not None:
            db_options.pop(coll_name, None)
            if not db_options:
                del target_options[db_name]

    def _prune_index_data_locked(
        self,
        db_name: str,
        coll_name: str,
        *,
        index_name: str | None = None,
        index_data: (
            dict[
                str,
                dict[str, dict[str, dict[tuple[Any, ...], set[Any]]]],
            ]
            | None
        ) = None,
    ) -> None:
        target_index_data = self._index_data if index_data is None else index_data
        db_index_data = target_index_data.get(db_name)
        if db_index_data is None:
            return
        coll_index_data = db_index_data.get(coll_name)
        if coll_index_data is None:
            return
        if index_name is None:
            db_index_data.pop(coll_name, None)
        else:
            coll_index_data.pop(index_name, None)
            if not coll_index_data:
                db_index_data.pop(coll_name, None)
        if not db_index_data:
            target_index_data.pop(db_name, None)

    def _snapshot_collection_state_locked(
        self,
        db_name: str,
        coll_name: str,
        *,
        storage: dict[str, dict[str, dict[Any, Any]]],
        indexes: dict[str, dict[str, list[EngineIndexRecord]]],
        index_data: dict[
            str,
            dict[str, dict[str, dict[tuple[Any, ...], set[Any]]]],
        ],
        search_indexes: dict[str, dict[str, list[SearchIndexDefinition]]],
        collections: dict[str, set[str]],
        options: dict[str, dict[str, Document]],
    ) -> _MemoryCollectionSnapshot:
        def _copy_entry(
            mapping: dict[str, dict[str, Any]],
            copy_value,
        ) -> object:
            value = mapping.get(db_name, {}).get(coll_name, _MISSING)
            return _MISSING if value is _MISSING else copy_value(value)

        def _copy_index_data(
            value: dict[str, dict[tuple[Any, ...], set[Any]]],
        ) -> dict[str, dict[tuple[Any, ...], set[Any]]]:
            return {
                index_name: (
                    index_map.copy()
                    if isinstance(index_map, MemoryIndexMap)
                    else {
                        key: document_ids.copy()
                        for key, document_ids in index_map.items()
                    }
                )
                for index_name, index_map in value.items()
            }

        return _MemoryCollectionSnapshot(
            storage=_copy_entry(storage, lambda value: value.copy()),
            indexes=_copy_entry(indexes, list.copy),
            index_data=_copy_entry(index_data, _copy_index_data),
            search_indexes=_copy_entry(search_indexes, list.copy),
            collection_registered=coll_name in collections.get(db_name, set()),
            options=_copy_entry(options, dict.copy),
        )

    @staticmethod
    def _restore_nested_mapping_entry(
        mapping: dict[str, dict[str, Any]],
        db_name: str,
        coll_name: str,
        value: object,
    ) -> None:
        if value is _MISSING:
            db_mapping = mapping.get(db_name)
            if db_mapping is None:
                return
            db_mapping.pop(coll_name, None)
            if not db_mapping:
                mapping.pop(db_name, None)
            return
        mapping.setdefault(db_name, {})[coll_name] = deepcopy(value)

    def _restore_collection_state_locked(
        self,
        db_name: str,
        coll_name: str,
        snapshot: _MemoryCollectionSnapshot,
        *,
        storage: dict[str, dict[str, dict[Any, Any]]],
        indexes: dict[str, dict[str, list[EngineIndexRecord]]],
        index_data: dict[
            str,
            dict[str, dict[str, dict[tuple[Any, ...], set[Any]]]],
        ],
        search_indexes: dict[str, dict[str, list[SearchIndexDefinition]]],
        collections: dict[str, set[str]],
        options: dict[str, dict[str, Document]],
    ) -> None:
        self._restore_nested_mapping_entry(
            storage,
            db_name,
            coll_name,
            snapshot.storage,
        )
        self._restore_nested_mapping_entry(
            indexes,
            db_name,
            coll_name,
            snapshot.indexes,
        )
        self._restore_nested_mapping_entry(
            index_data,
            db_name,
            coll_name,
            snapshot.index_data,
        )
        self._restore_nested_mapping_entry(
            search_indexes,
            db_name,
            coll_name,
            snapshot.search_indexes,
        )
        if snapshot.collection_registered:
            collections.setdefault(db_name, set()).add(coll_name)
        else:
            db_collections = collections.get(db_name)
            if db_collections is not None:
                db_collections.discard(coll_name)
                if not db_collections:
                    collections.pop(db_name, None)
        self._restore_nested_mapping_entry(
            options,
            db_name,
            coll_name,
            snapshot.options,
        )

    def _ensure_publication_boundary(self) -> None:
        if self._publication_stack:
            message = "Write conflict: publication is in progress"
            raise OperationFailure(message)

    def _publish_write_scopes(
        self, namespaces, databases, catalog, record_keys
    ) -> None:
        self._mvcc_version += 1
        for snapshot in self._mvcc_states.values():
            snapshot.concurrent_records.update(record_keys)
            snapshot.concurrent_catalog.update(catalog)
            snapshot.concurrent_namespaces.update(namespaces)
            snapshot.concurrent_databases.update(databases)

    @contextmanager
    def _publication_scope(
        self,
        storage: dict[str, dict[str, dict[Any, Any]]],
        *,
        views: tuple[object, ...] | None = None,
        touched_namespaces: set[tuple[str, str]] | None = None,
        touched_databases: set[str] | None = None,
        document_write: bool = False,
    ) -> Iterator[None]:
        """Publish a state mutation in the same critical section as its version.

        Event delivery is independent of this generation: disabled publication
        still changes data. A view captured before another transaction installed
        its roots must never be used to acknowledge a write to detached storage.
        Collection locks precede this guard; the body must not suspend or deliver
        user callbacks. Nested namespace journals (rename) share the guard.
        """
        with self._meta_lock:
            state = None
            if storage is not self._storage:
                state = next(
                    (
                        candidate
                        for candidate in self._mvcc_states.values()
                        if candidate.storage is storage
                    ),
                    None,
                )
                if state is None:
                    message = "Write conflict: detached storage view"
                    raise OperationFailure(message)
            if views is not None:
                expected = (
                    (
                        self._indexes,
                        self._index_data,
                        self._search_indexes,
                        self._collections,
                        self._collection_options,
                    )
                    if state is None
                    else (
                        state.indexes,
                        state.index_data,
                        state.search_indexes,
                        state.collections,
                        state.collection_options,
                    )
                )
                if any(
                    view is not root for view, root in zip(views, expected, strict=True)
                ):
                    message = "Write conflict: inconsistent publication views"
                    raise OperationFailure(message)
            if (
                self._publication_stack
                and self._publication_stack[-1].storage is not storage
            ):
                message = "Write conflict: nested publication changes storage view"
                raise OperationFailure(message)
            if state is not None and not touched_namespaces and not touched_databases:
                message = "Transaction publication requires an ownership scope"
                raise OperationFailure(message)
            publication = _MemoryPublication(
                storage,
                state,
                touched_namespaces=(
                    set() if touched_namespaces is None else touched_namespaces.copy()
                ),
                touched_databases=(
                    set() if touched_databases is None else touched_databases.copy()
                ),
            )
            if not document_write:
                publication.catalog_namespaces.update(publication.touched_namespaces)
            self._publication_stack.append(publication)
            try:
                yield
                if len(self._publication_stack) > 1:
                    parent = self._publication_stack[-2]
                    parent.changes.extend(publication.changes)
                    parent.record_writes.extend(publication.record_writes)
                    parent.record_keys.update(publication.record_keys)
                    parent.catalog_namespaces.update(publication.catalog_namespaces)
                    parent.touched_namespaces.update(publication.touched_namespaces)
                    parent.touched_databases.update(publication.touched_databases)
                elif state is None:
                    if publication.changes:
                        sequence, changes, floor = (
                            self._prepare_committed_changes_locked(
                                publication.changes,
                            )
                        )
                        self._commit_sequence = sequence
                        self._committed_changes = changes
                        self._change_pruned_through = floor
                    self._publish_write_scopes(
                        publication.touched_namespaces, publication.touched_databases,
                        publication.catalog_namespaces, publication.record_keys,
                    )
                else:
                    state.record_writes.extend(publication.record_writes)
                    state.catalog_namespaces.update(publication.catalog_namespaces)
                    state.pending_changes.extend(publication.changes)
                    state.touched_namespaces.update(publication.touched_namespaces)
                    state.touched_databases.update(publication.touched_databases)
                    state.has_writes = True
            finally:
                self._publication_stack.pop()

    @contextmanager
    def _database_drop_scope(self, db_name, storage, *, views):
        # Drop removes whole roots; retain references rather than copy documents.
        with self._meta_lock:
            previous = [
                (root, root.get(db_name, _MISSING)) for root in (storage, *views)
            ]
            names = set().union(*(
                value for _, value in previous if value is not _MISSING
            ))
            with self._search_runtime_rollback_locked(db_name, names):
                try:
                    with self._publication_scope(
                        storage, views=views, touched_databases={db_name}
                    ):
                        yield
                except BaseException:
                    for root, value in previous:
                        if value is _MISSING:
                            root.pop(db_name, None)
                        else:
                            root[db_name] = value
                    raise

    @contextmanager
    def _collection_state_rollback_locked(
        self,
        db_name: str,
        coll_name: str,
        *,
        storage: dict[str, dict[str, dict[Any, Any]]],
        indexes: dict[str, dict[str, list[EngineIndexRecord]]],
        index_data: dict[
            str,
            dict[str, dict[str, dict[tuple[Any, ...], set[Any]]]],
        ],
        search_indexes: dict[str, dict[str, list[SearchIndexDefinition]]],
        collections: dict[str, set[str]],
        options: dict[str, dict[str, Document]],
        related_names: set[str] | None = None,
    ) -> Iterator[_MemoryCollectionSnapshot]:
        with self._meta_lock:
            names = {coll_name} | (related_names or set())
            snapshots = {
                name: self._snapshot_collection_state_locked(
                    db_name, name, storage=storage, indexes=indexes,
                    index_data=index_data, search_indexes=search_indexes,
                    collections=collections, options=options,
                )
                for name in names
            }
            try:
                with self._publication_scope(
                    storage,
                    views=(indexes, index_data, search_indexes, collections, options),
                    touched_namespaces={(db_name, name) for name in names},
                ):
                    yield snapshots[coll_name]
            except BaseException:
                for name, snapshot in snapshots.items():
                    self._restore_collection_state_locked(
                        db_name, name, snapshot, storage=storage, indexes=indexes,
                        index_data=index_data, search_indexes=search_indexes,
                        collections=collections, options=options,
                    )
                raise

    def _record_storage_undo_locked(
        self,
        collection: dict[Any, Any],
        storage_key: Any,
    ) -> None:
        if isinstance(collection, MemoryCollection):
            return
        for journal in self._document_undo_stack:
            active_collection = journal.storage.get(journal.db_name, {}).get(
                journal.coll_name,
            )
            if active_collection is not collection:
                continue
            if journal.collection is None:
                journal.collection = collection
            if journal.collection is not collection:
                continue
            if storage_key in journal.storage_changes:
                continue
            previous = collection.get(storage_key, _MISSING)
            journal.storage_changes[storage_key] = (previous, _MISSING)

    def _record_transaction_row(self, collection, source, target, after) -> None:
        if not self._mvcc_states or not self._publication_stack:
            return
        publication = self._publication_stack[-1]
        journal = self._document_undo_stack[-1]
        namespace = (journal.db_name, journal.coll_name)
        keys = (namespace, source), (namespace, target)
        state = publication.state
        if state is None:
            publication.record_keys.update(keys)
            return
        if (
            journal.db_name in state.concurrent_databases
            or namespace in state.concurrent_catalog
            or not state.concurrent_records.isdisjoint(keys)
        ):
            raise self._write_conflict()
        publication.record_writes.append(
            MemoryRecordWrite(
                namespace, source, target, collection.get(source, _MISSING), after
            )
        )

    def _set_storage_document_locked(
        self,
        collection: dict[Any, Any],
        storage_key: Any,
        document: Any,
        *,
        previous_key: Any = _MISSING,
    ) -> None:
        source = storage_key if previous_key is _MISSING else previous_key
        self._record_transaction_row(collection, source, storage_key, document)
        if source != storage_key:
            self._record_storage_undo_locked(collection, source)
            if isinstance(collection, MemoryCollection):
                collection.replace_key(source, storage_key)
            else:
                del collection[source]
        self._record_storage_undo_locked(collection, storage_key)
        collection[storage_key] = document

    def _delete_storage_document_locked(
        self,
        collection: dict[Any, Any],
        storage_key: Any,
    ) -> None:
        self._record_transaction_row(collection, storage_key, storage_key, _MISSING)
        self._record_storage_undo_locked(collection, storage_key)
        del collection[storage_key]

    def _record_index_membership_undo_locked(  # noqa: PLR0913
        self,
        db_name: str,
        coll_name: str,
        index_name: str,
        key: tuple[Any, ...],
        storage_key: Any,
        *,
        index_data: dict[
            str,
            dict[str, dict[str, dict[tuple[Any, ...], set[Any]]]],
        ],
    ) -> None:
        index_map = index_data.get(db_name, {}).get(coll_name, {}).get(index_name)
        bucket = None if index_map is None else index_map.get(key)
        token = (index_name, key, storage_key)
        for journal in self._document_undo_stack:
            if (
                journal.db_name != db_name
                or journal.coll_name != coll_name
                or journal.index_data is not index_data
                or token in journal.index_changes
            ):
                continue
            journal.index_changes[token] = (
                bucket is not None and storage_key in bucket,
                bucket is not None,
                index_map is not None,
                (
                    index_map.ordinal_for(key, storage_key)
                    if isinstance(index_map, MemoryIndexMap)
                    else None
                ),
            )

    def _record_index_state_undo_locked(
        self,
        namespace: tuple[str, str],
        index_name: str,
        index_map: MemoryIndexMap[Any],
        *,
        index_data: dict[
            str,
            dict[str, dict[str, dict[tuple[Any, ...], set[Any]]]],
        ],
        remove_on_rollback: bool,
    ) -> None:
        db_name, coll_name = namespace
        for journal in self._document_undo_stack:
            if (
                journal.db_name != db_name
                or journal.coll_name != coll_name
                or journal.index_data is not index_data
                or id(index_map) in journal.index_states
            ):
                continue
            journal.index_states[id(index_map)] = (
                index_name,
                index_map,
                index_map._snapshot_state(),
                remove_on_rollback,
            )

    @staticmethod
    def _rollback_document_storage_locked(
        journal: _MemoryDocumentUndo,
    ) -> None:
        if journal.initial_collection is _MISSING:
            db_storage = journal.storage.get(journal.db_name)
            if db_storage is not None:
                db_storage.pop(journal.coll_name, None)
                if not db_storage:
                    journal.storage.pop(journal.db_name, None)
            return

        collection = journal.storage.get(journal.db_name, {}).get(journal.coll_name)
        if isinstance(journal.initial_collection, MemoryCollection):
            state = journal.initial_collection_state
            if state is None:
                message = "document rollback lost persistent collection state"
                raise RuntimeError(message)
            journal.initial_collection._restore_state(state)
            journal.storage.setdefault(journal.db_name, {})[journal.coll_name] = (
                journal.initial_collection
            )
            return
        if collection is not journal.initial_collection:
            journal.storage.setdefault(journal.db_name, {})[journal.coll_name] = (
                journal.initial_collection
            )
            return
        if not isinstance(collection, dict):
            message = "document rollback collection changed type"
            raise RuntimeError(message)
        for storage_key, (previous, _previous_ordinal) in reversed(
            journal.storage_changes.items(),
        ):
            if previous is _MISSING:
                dict.pop(collection, storage_key, None)
            else:
                dict.__setitem__(collection, storage_key, previous)

    @staticmethod
    def _rollback_document_indexes_locked(  # noqa: PLR0912
        journal: _MemoryDocumentUndo,
    ) -> None:
        for (
            index_name,
            key,
            storage_key,
        ), (
            was_member,
            _bucket_existed,
            index_map_existed,
            membership_ordinal,
        ) in reversed(journal.index_changes.items()):
            coll_data = journal.index_data.get(journal.db_name, {}).get(
                journal.coll_name,
            )
            index_map = None if coll_data is None else coll_data.get(index_name)
            if (
                isinstance(index_map, MemoryIndexMap)
                and id(index_map) in journal.index_states
            ):
                continue
            if was_member:
                if coll_data is None:
                    coll_data = journal.index_data.setdefault(
                        journal.db_name,
                        {},
                    ).setdefault(journal.coll_name, {})
                if index_map is None:
                    index_map = coll_data.setdefault(index_name, MemoryIndexMap())
                _add_index_membership(
                    index_map,
                    key,
                    storage_key,
                    ordinal=membership_ordinal,
                )
                continue
            if index_map is None:
                continue
            bucket = index_map.get(key)
            if bucket is not None:
                _discard_index_membership(index_map, key, storage_key)
            if not index_map and not index_map_existed:
                coll_data.pop(index_name, None)

        if journal.initial_index_data is _MISSING:
            db_data = journal.index_data.get(journal.db_name)
            if db_data is not None:
                coll_data = db_data.get(journal.coll_name)
                if not coll_data:
                    db_data.pop(journal.coll_name, None)
                if not db_data:
                    journal.index_data.pop(journal.db_name, None)

        for index_name, index_map, state, remove in journal.index_states.values():
            if remove:
                coll_data = journal.index_data.get(journal.db_name, {}).get(
                    journal.coll_name,
                )
                if coll_data is not None and coll_data.get(index_name) is index_map:
                    coll_data.pop(index_name, None)
                continue
            index_map._restore_state(state)

    def _rollback_document_metadata_locked(
        self,
        journal: _MemoryDocumentUndo,
    ) -> None:
        if journal.collection_registered:
            journal.collections.setdefault(journal.db_name, set()).add(
                journal.coll_name,
            )
        else:
            db_collections = journal.collections.get(journal.db_name)
            if db_collections is not None:
                db_collections.discard(journal.coll_name)
                if not db_collections:
                    journal.collections.pop(journal.db_name, None)
        self._restore_nested_mapping_entry(
            journal.options,
            journal.db_name,
            journal.coll_name,
            journal.initial_options,
        )

    @contextmanager
    def _document_state_rollback_locked(  # noqa: PLR0913
        self,
        db_name: str,
        coll_name: str,
        *,
        context: ClientSession | None = None,
        storage: dict[str, dict[str, dict[Any, Any]]],
        indexes: dict[str, dict[str, list[EngineIndexRecord]]],
        index_data: dict[
            str,
            dict[str, dict[str, dict[tuple[Any, ...], set[Any]]]],
        ],
        search_indexes: dict[str, dict[str, list[SearchIndexDefinition]]],
        collections: dict[str, set[str]],
        options: dict[str, dict[str, Document]],
    ) -> Iterator[_MemoryDocumentUndo]:
        with self._meta_lock:
            initial_collection = storage.get(db_name, {}).get(coll_name, _MISSING)
            collection = initial_collection
            if not isinstance(collection, dict):
                collection = None
            journal = _MemoryDocumentUndo(
                db_name=db_name,
                coll_name=coll_name,
                storage=storage,
                index_data=index_data,
                collections=collections,
                options=options,
                initial_collection=initial_collection,
                initial_index_data=index_data.get(db_name, {}).get(
                    coll_name,
                    _MISSING,
                ),
                collection_registered=coll_name in collections.get(db_name, set()),
                initial_options=options.get(db_name, {}).get(coll_name, _MISSING),
                collection=collection,
                initial_collection_state=(
                    collection._snapshot_state()
                    if isinstance(collection, MemoryCollection)
                    else None
                ),
            )
            self._document_undo_stack.append(journal)
            try:
                with self._publication_scope(
                    storage,
                    views=(indexes, index_data, search_indexes, collections, options),
                    touched_namespaces={(db_name, coll_name)},
                    document_write=journal.collection_registered,
                ):
                    yield journal
            except BaseException as exc:
                self._rollback_document_indexes_locked(journal)
                self._rollback_document_storage_locked(journal)
                self._rollback_document_metadata_locked(journal)
                if (
                    context is not None
                    and isinstance(exc, OperationFailure)
                    and exc.code == _WRITE_CONFLICT
                ):
                    context._abort_server_transaction()
                raise
            finally:
                self._document_undo_stack.remove(journal)

    def _snapshot_search_runtime_state_locked(
        self,
        db_name: str,
        coll_names: set[str],
    ) -> _MemorySearchRuntimeSnapshot:
        return _MemorySearchRuntimeSnapshot(
            ready_at={
                key: value
                for key, value in self._search_index_ready_at.items()
                if key[0] == db_name and key[1] in coll_names
            },
            search_cache={
                key: value
                for key, value in self._search_document_cache.items()
                if key[0] == db_name and key[1] in coll_names
            },
            vector_cache={
                key: value
                for key, value in self._vector_document_cache.items()
                if key[0] == db_name and key[1] in coll_names
            },
        )

    def _restore_search_runtime_state_locked(
        self,
        db_name: str,
        coll_names: set[str],
        snapshot: _MemorySearchRuntimeSnapshot,
    ) -> None:
        for mapping, entries in (
            (self._search_index_ready_at, snapshot.ready_at),
            (self._search_document_cache, snapshot.search_cache),
            (self._vector_document_cache, snapshot.vector_cache),
        ):
            for key in [
                key for key in mapping if key[0] == db_name and key[1] in coll_names
            ]:
                del mapping[key]
            mapping.update(entries)

    @contextmanager
    def _search_runtime_rollback_locked(
        self,
        db_name: str,
        coll_names: set[str],
    ) -> Iterator[_MemorySearchRuntimeSnapshot]:
        snapshot = self._snapshot_search_runtime_state_locked(
            db_name,
            coll_names,
        )
        try:
            yield snapshot
        except Exception:
            self._restore_search_runtime_state_locked(
                db_name,
                coll_names,
                snapshot,
            )
            raise

    def _namespace_exists_locked(
        self, db_name: str, coll_name: str, *, context=None
    ) -> bool:
        return namespace_exists(
            db_name, coll_name,
            storage=self._storage_view(context), indexes=self._indexes_view(context),
            search_indexes=self._search_indexes_view(context),
            collections=self._collections_view(context),
        )

    def _collection_options_snapshot_locked(
        self,
        db_name: str,
        coll_name: str,
        *,
        collection_options: dict[str, dict[str, Document]] | None = None,
    ) -> Document:
        target_options = (
            self._collection_options
            if collection_options is None
            else collection_options
        )
        return deepcopy(target_options.get(db_name, {}).get(coll_name, {}))

    def _typed_engine_key(self, value: Any) -> Any:
        return bson_engine_key(value)

    @staticmethod
    def _index_equality_key(value: Any) -> Any:
        return bson_equality_key(value)

    def _index_value(self, document: Document, field: str) -> Any:
        values = QueryEngine.extract_values(document, field)
        if not values:
            return self._index_equality_key(None)

        primary = values[0]
        return self._index_equality_key(primary)

    def _index_key(
        self,
        document: Document,
        fields: list[str],
    ) -> tuple[Any, ...]:
        return tuple(self._index_value(document, field) for field in fields)

    def _index_keys(
        self,
        document: Document,
        fields: list[str],
    ) -> set[tuple[Any, ...]]:
        if len(fields) != 1:
            return {self._index_key(document, fields)}

        values = QueryEngine.extract_values(document, fields[0])
        if not values:
            return {(self._index_equality_key(None),)}
        return {
            (self._index_equality_key(value),) for value in values
        } | unique_index_keys(document, fields)

    _array_paths_for_index_field = staticmethod(array_paths_for_index_field)

    _compound_multikey_array_paths = staticmethod(compound_multikey_array_paths)

    _values_at_index_path = staticmethod(values_at_index_path)

    _validate_compound_multikey_shape = staticmethod(validate_index_document)

    @staticmethod
    def _is_builtin_id_index(keys: IndexKeySpec) -> bool:
        return keys == [("_id", 1)]

    def _unique_key_error(
        self, message, namespace, document, *, index=None, conflict=None
    ):
        if index is None:
            index = {"name": "_id_", "key": [("_id", 1)], "fields": ["_id"]}
        error = DuplicateKeyError(message)
        error._duplicate_key_context = duplicate_key_context(
            namespace=namespace,
            index=index,
            values=unique_index_values(document, index["fields"]),
            conflict=conflict,
            equality=self._index_equality_key,
        )
        return error

    def _stored_id_keys(self, coll, exclude=None):
        for key, record in coll.items():
            if exclude is None or key != exclude:
                existing = self._borrow_storage_document(record)
                if "_id" in existing:
                    yield bson_equality_key(existing["_id"])

    def _conflicting_identity(self, coll, identifier, *, exclude=None):
        keys = coll.lookup(identifier) if isinstance(coll, MemoryDocuments) else None
        if keys is not None:
            return any(key != exclude for key in keys)
        return bson_equality_key(identifier) in self._stored_id_keys(coll, exclude)

    def _ensure_unique_indexes(
        self,
        db_name: str,
        coll_name: str,
        candidate: Document,
        *,
        exclude_storage_key: Any | None = None,
        indexes_view: dict[str, dict[str, list[EngineIndexRecord]]] | None = None,
        storage_view: dict[str, dict[str, dict[Any, Any]]] | None = None,
        index_data_view: dict | None = None,
        check_id_storage: bool = False,
        scan_payload_id: bool = False,
        collection_options: Document | None = None,
    ) -> None:
        indexes = (
            (self._indexes if indexes_view is None else indexes_view)
            .get(db_name, {})
            .get(coll_name, [])
        )
        coll = (
            (self._storage if storage_view is None else storage_view)
            .get(db_name, {})
            .get(coll_name, {})
        )
        normalized_exclude = exclude_storage_key
        if exclude_storage_key is not None and exclude_storage_key not in coll:
            normalized_exclude = self._storage_key(exclude_storage_key)
        options = (
            self._collection_options_snapshot_locked(db_name, coll_name)
            if collection_options is None else collection_options
        )
        id_collation = options.get("collation")
        id_index = None
        if id_collation is not None and "_id" in candidate:
            sources = (
                coll.lookup(candidate["_id"], id_collation)
                if isinstance(coll, MemoryDocuments)
                else None
            )
            id_index = collated_id_conflict(
                candidate,
                lambda: (
                    (key, self._borrow_storage_document(coll[key]))
                    for key in (coll if sources is None else sources)
                ),
                options,
                exclude=normalized_exclude,
            )
        if id_index is not None:
            message = "Duplicate _id for collection collation"
            raise self._unique_key_error(
                message, f"{db_name}.{coll_name}", candidate, index=id_index,
            )
        if check_id_storage and "_id" in candidate:
            candidate_id_storage_key = self._storage_key(candidate["_id"])
            if (
                candidate_id_storage_key in coll
                and candidate_id_storage_key != normalized_exclude
            ):
                raise self._unique_key_error(
                    f"Duplicate key: _id={candidate['_id']}",
                    f"{db_name}.{coll_name}",
                    candidate,
                )
            needs_identity_check = scan_payload_id or (
                candidate_id_storage_key != normalized_exclude
                and root_id_needs_semantic_lookup(candidate["_id"])
            )
            if needs_identity_check and self._conflicting_identity(
                coll, candidate["_id"], exclude=normalized_exclude
            ):
                raise self._unique_key_error(
                    f"Duplicate key: _id={candidate['_id']}",
                    f"{db_name}.{coll_name}",
                    candidate,
                )

        for index in indexes:
            if not document_in_virtual_index(candidate, index):
                continue
            self._validate_compound_multikey_shape(candidate, index)
            if not index.get("unique"):
                continue

            fields = index["fields"]
            candidate_keys = unique_index_keys(candidate, fields)

            # Optimización: usar datos del índice si están disponibles
            index_map = (
                (index_data_view if index_data_view is not None else self._index_data)
                .get(db_name, {})
                .get(coll_name, {})
                .get(index["name"])
            )
            if (
                index_map is not None
                and len(fields) == 1
                and index.get("collation") is None
            ):
                for candidate_key in candidate_keys:
                    matches = index_map.get(candidate_key)
                    if matches is None:
                        continue
                    if any(
                        key != normalized_exclude
                        and candidate_key in unique_index_keys(
                            self._borrow_storage_document(coll[key]), fields
                        )
                        for key in matches
                    ):
                        raise self._unique_key_error(
                            f"Duplicate key for unique index '{index['name']}': "
                            f"{fields}={candidate_key!r}",
                            f"{db_name}.{coll_name}",
                            candidate,
                            index=index,
                            conflict=candidate_key,
                        )
                continue

            # Caída a escaneo lento (solo si no hay datos de índice)
            for storage_key, data in coll.items():
                if normalized_exclude is not None and storage_key == normalized_exclude:
                    continue
                existing = self._borrow_storage_document(data)
                if not document_in_virtual_index(existing, index):
                    continue
                duplicate_key = unique_index_conflict(
                    candidate,
                    existing,
                    index,
                )
                if duplicate_key is not None:
                    raise self._unique_key_error(
                        f"Duplicate key for unique index '{index['name']}': "
                        f"{fields}={duplicate_key!r}",
                        f"{db_name}.{coll_name}",
                        candidate,
                        index=index,
                        conflict=duplicate_key,
                    )

    @override
    async def connect(self) -> None:
        with self._meta_lock:
            self._connection_count += 1

    @staticmethod
    def _direct_id_lookup_from_plan(query_plan: QueryNode) -> Any | None:
        if isinstance(query_plan, EqualsCondition) and query_plan.field == "_id":
            return query_plan.value
        if isinstance(query_plan, AndCondition):
            for clause in query_plan.clauses:
                if isinstance(clause, EqualsCondition) and clause.field == "_id":
                    return clause.value
        return None

    def _candidate_items_for_plan_locked(  # noqa: PLR0913
        self,
        coll: dict[Any, Any],
        query_plan: QueryNode,
        *,
        dialect: MongoDialect,
        indexes: list[EngineIndexRecord],
        index_data: dict[str, dict[tuple[Any, ...], set[Any]]],
        collation: CollationDocument | None,
        natural_order_limit: int | None = None,
    ) -> list[tuple[Any, Any]]:
        selected_identity = isinstance(query_plan, SelectedDocumentId)
        if not selected_identity and not uses_builtin_comparison(dialect):
            return list(coll.items())
        if isinstance(coll, MemoryDocuments):
            candidates = coll.candidates_for_plan(
                query_plan, None if selected_identity else collation
            )
            if candidates is not None:
                return [(key, coll[key]) for key in candidates]
        id_lookup = self._direct_id_lookup_from_plan(query_plan)
        if id_lookup is not None and collation is None:
            storage_key = self._storage_key(id_lookup)
            data = coll.get(storage_key)
            if data is not None and document_matches_root_id_lookup(
                DocumentCodec.to_public(self._borrow_storage_document(data)),
                id_lookup,
                dialect=dialect,
            ):
                return [(storage_key, data)]
        indexed_candidates = self._indexed_candidate_storage_keys_for_plan_locked(
            indexes,
            index_data,
            query_plan,
            dialect=dialect,
            collation=collation,
        )
        if indexed_candidates is not None:
            storage_keys = indexed_candidates.storage_keys
            if isinstance(coll, MemoryCollection):
                ordered_keys = indexed_candidates.ordered_keys(
                    limit=natural_order_limit,
                )
                if ordered_keys is None:
                    ordered_keys = coll.ordered_keys(
                        storage_keys,
                        limit=natural_order_limit,
                    )
            elif len(storage_keys) <= 1:
                ordered_keys = [key for key in storage_keys if key in coll]
            else:
                # Defensive compatibility for manually supplied private storage.
                ordered_keys = [key for key in coll if key in storage_keys]
            return [(key, coll[key]) for key in ordered_keys]
        return list(coll.items())

    def _indexed_candidate_storage_keys_for_plan_locked(
        self,
        indexes: list[EngineIndexRecord],
        index_data: dict[str, dict[tuple[Any, ...], set[Any]]],
        query_plan: QueryNode,
        *,
        dialect: MongoDialect,
        collation: CollationDocument | None,
    ) -> _MemoryIndexedCandidates | None:
        if collation is not None:
            return None

        def find_usable_index(
            node: QueryNode,
        ) -> _MemoryIndexedCandidates | None:
            if isinstance(node, EqualsCondition) and not node.null_matches_undefined:
                for index in indexes:
                    if index["key"] != [(node.field, 1)]:
                        continue
                    if not query_can_use_index(
                        index,
                        query_plan,
                        dialect=dialect,
                        collation=collation,
                    ):
                        continue
                    index_map = index_data.get(index["name"])
                    if index_map is None:
                        continue
                    index_key = (self._index_equality_key(node.value),)
                    return _MemoryIndexedCandidates(
                        index_map.get(index_key, set()),
                        index_map=(
                            index_map if isinstance(index_map, MemoryIndexMap) else None
                        ),
                        index_key=index_key,
                    )
            elif isinstance(node, AndCondition):
                for clause in node.clauses:
                    candidates = find_usable_index(clause)
                    if candidates is not None:
                        return candidates
            return None

        return find_usable_index(query_plan)

    @override
    async def disconnect(self) -> None:
        with self._meta_lock:
            if self._connection_count == 0:
                return
            self._connection_count -= 1
            if self._connection_count != 0:
                return
            self._storage.clear()
            self._indexes.clear()
            self._index_data.clear()
            self._search_indexes.clear()
            self._search_index_ready_at.clear()
            self._clear_search_runtime_cache()
            self._collections.clear()
            self._collection_options.clear()
            self._locks.clear()
            self._mvcc_states.clear()
            self._active_read_views.clear()
            self._commit_sequence = 0
            self._committed_changes.clear()
            self._change_checkpoints.clear()
            self._change_pruned_through = 0

    @override
    async def set_profiling_level(
        self,
        db_name: str,
        level: int,
        *,
        slow_ms: int | None = None,
        context: ClientSession | None = None,
    ) -> ProfilingCommandResult:
        self._ensure_session_can_use_engine(context)
        return self._profiler.set_level(db_name, level, slow_ms=slow_ms)

    @override
    async def insert_document(
        self,
        db_name: str,
        coll_name: str,
        document: Document,
        overwrite: bool = True,
        *,
        context: ClientSession | None = None,
        bypass_document_validation: bool = False,
        on_commit: Callable[[InsertOutcome], None] | None = None,
        operation_context: OperationContext | None = None,
    ) -> InsertOutcome:
        if operation_context is not None:
            context = operation_context.session
        outcomes: list[InsertOutcome] = []
        await self._insert_documents_impl(
            db_name,
            coll_name,
            [document],
            overwrite=overwrite,
            context=context,
            bypass_document_validation=bypass_document_validation,
            operation_context=operation_context,
            insert_outcomes=outcomes,
        )
        outcome = outcomes[0]
        if outcome and on_commit is not None:
            on_commit(outcome)
        return outcome

    async def insert_documents(
        self,
        db_name: str,
        coll_name: str,
        documents: list[Document],
        *,
        context: ClientSession | None = None,
        bypass_document_validation: bool = False,
        on_commit: Callable[[InsertOutcome], None] | None = None,
        operation_context: OperationContext | None = None,
    ) -> tuple[InsertOutcome, ...]:
        if operation_context is not None:
            context = operation_context.session
        outcomes: list[InsertOutcome] = []
        await self._insert_documents_impl(
            db_name,
            coll_name,
            documents,
            context=context,
            bypass_document_validation=bypass_document_validation,
            operation_context=operation_context,
            insert_outcomes=outcomes,
        )
        for outcome in outcomes:
            if outcome and on_commit is not None:
                on_commit(outcome)
        return tuple(outcomes)

    async def _insert_documents_impl(  # noqa: PLR0912, PLR0913, PLR0915
        self,
        db_name: str,
        coll_name: str,
        documents: list[Document],
        overwrite: bool = False,  # noqa: FBT001, FBT002
        *,
        context: ClientSession | None = None,
        bypass_document_validation: bool = False,
        on_commit: Callable[[Document], None] | None = None,
        operation_context: OperationContext | None = None,
        insert_outcomes: list[InsertOutcome] | None = None,
    ) -> list[bool]:
        if operation_context is not None:
            context = operation_context.session
        effective_dialect = (
            operation_context.dialect
            if operation_context is not None
            else MONGODB_DIALECT_70
        )
        async with self._get_lock(db_name, coll_name):
            storage = self._storage_view(context)
            collections = self._collections_view(context)
            option_store = self._collection_options_view(context)
            indexes_view = self._indexes_view(context)
            index_data_view = self._index_data_view(context)
            search_indexes_view = self._search_indexes_view(context)
            self._purge_expired_documents_locked(
                db_name,
                coll_name,
                context=context,
                indexes_view=indexes_view,
                index_data_view=index_data_view,
                storage_view=storage,
                now=(
                    self._ttl_now()
                    if operation_context is None
                    else operation_context.expressions.now.replace(
                        tzinfo=datetime.UTC,
                    )
                ),
            )
            with self._document_state_rollback_locked(
                db_name,
                coll_name,
                context=context,
                storage=storage,
                indexes=indexes_view,
                index_data=index_data_view,
                search_indexes=search_indexes_view,
                collections=collections,
                options=option_store,
            ):
                with self._meta_lock:
                    db = storage.setdefault(db_name, {})
                    self._register_collection_locked(
                        db_name,
                        coll_name,
                        collections=collections,
                        collection_options=option_store,
                    )
                    collection_options = self._collection_options_snapshot_locked(
                        db_name,
                        coll_name,
                        collection_options=option_store,
                    )
                    coll = _documents_for_write(db, coll_name, collection_options)

                results: list[bool] = []
                rejection_context = None
                modified_any = False
                # Legacy rows or opaque codecs can require decoding to establish
                # identity. Once per batch preserves their linear admission cost.
                fallback_keys = (
                    set(self._stored_id_keys(coll))
                    if not overwrite
                    and (
                        self._codec is not DocumentCodec
                        or not isinstance(coll, MemoryDocuments)
                        or not coll.identity_complete
                    )
                    and any(
                        root_id_needs_semantic_lookup(doc.get("_id"))
                        for doc in documents
                    )
                    else None
                )
                with insert_batch_preflight(documents):
                    for document in documents:
                        if "_id" in document:
                            assert_valid_root_document_id(document["_id"])
                        validate_insert_size(
                            document, allow_opaque=operation_context is None
                        )
                    bulk_insert_prevalidated = (
                        not bypass_document_validation and not overwrite
                    )
                    collection_validation = (
                        compile_collection_validation_semantics(
                            collection_options, dialect=effective_dialect
                        )
                        if not bypass_document_validation
                        else None
                    )
                    if bulk_insert_prevalidated:
                        for document in documents:
                            enforce_collection_document_validation(
                                document,
                                options=collection_validation,
                                original_document=None,
                                dialect=effective_dialect,
                            )
                    for document in documents:
                        for index in indexes_view.get(db_name, {}).get(coll_name, []):
                            if document_in_virtual_index(document, index):
                                validate_index_document(document, index)
                for document in documents:
                    doc_id = document.get("_id")
                    storage_key = self._storage_key(doc_id)
                    original_document = None
                    if overwrite and storage_key in coll:
                        original_document = self._borrow_storage_document(
                            coll[storage_key],
                        )
                    if not overwrite and storage_key in coll:
                        rejection_context = self._unique_key_error(
                            "Duplicate key", f"{db_name}.{coll_name}", document
                        )._duplicate_key_context
                        results.append(False)
                        break
                    semantic_id = (
                        not overwrite and root_id_needs_semantic_lookup(doc_id)
                    )
                    if semantic_id and (
                        bson_equality_key(doc_id) in fallback_keys
                        if fallback_keys is not None
                        else self._conflicting_identity(coll, doc_id)
                    ):
                        rejection_context = self._unique_key_error(
                            "Duplicate key", f"{db_name}.{coll_name}", document
                        )._duplicate_key_context
                        results.append(False)
                        break

                    if not bypass_document_validation and not bulk_insert_prevalidated:
                        enforce_collection_document_validation(
                            document,
                            options=collection_validation,
                            original_document=original_document,
                            dialect=effective_dialect,
                        )

                    try:
                        self._ensure_unique_indexes(
                            db_name,
                            coll_name,
                            document,
                            exclude_storage_key=storage_key if overwrite else None,
                            indexes_view=indexes_view,
                            storage_view=storage,
                            index_data_view=index_data_view,
                            check_id_storage=not semantic_id,
                            scan_payload_id=len(documents) == 1,
                            collection_options=collection_options,
                        )
                    except DuplicateKeyError as error:
                        if overwrite or len(documents) == 1:
                            raise
                        rejection_context = error._duplicate_key_context
                        results.append(False)
                        break

                    if not modified_any:
                        self._invalidate_search_runtime_cache(
                            db_name,
                            coll_name,
                        )
                    if original_document is not None:
                        self._update_indexes_locked(
                            db_name,
                            coll_name,
                            storage_key,
                            original_document,
                            action="delete",
                            index_data_view=index_data_view,
                            indexes_view=indexes_view,
                        )

                    self._set_storage_document_locked(
                        coll,
                        storage_key,
                        self._encode_storage_document(
                            document, collection_options.get("collation")
                        ),
                    )
                    if fallback_keys is not None and "_id" in document:
                        fallback_keys.add(bson_equality_key(doc_id))
                    self._update_indexes_locked(
                        db_name,
                        coll_name,
                        storage_key,
                        document,
                        action="insert",
                        index_data_view=index_data_view,
                        indexes_view=indexes_view,
                    )
                    results.append(True)
                    modified_any = True
                if insert_outcomes is not None:
                    for document, applied in zip(documents, results, strict=False):
                        commit_sequence = None
                        if applied and "_id" in document:
                            commit_sequence = self._record_committed_change(
                                operation_context,
                                self._change_payload(
                                    operation_type="insert",
                                    db_name=db_name,
                                    coll_name=coll_name,
                                    document_key={"_id": document["_id"]},
                                    full_document=document,
                                ),
                            )
                        insert_outcomes.append(
                            InsertOutcome(
                                applied=True,
                                document=deepcopy(document),
                                commit_sequence=commit_sequence,
                            )
                            if applied
                            else _RejectedInsertOutcome(
                                applied=False, _duplicate_key_context=rejection_context
                            )
                        )
            if on_commit is not None:
                for committed_document, success in zip(
                    documents,
                    results,
                    strict=False,
                ):
                    if success:
                        on_commit(deepcopy(committed_document))
            return results

    @override
    async def merge_document(  # noqa: PLR0912, PLR0915
        self,
        db_name: str,
        coll_name: str,
        document: Document,
        *,
        when_matched: str,
        when_not_matched: str,
        context: ClientSession | None = None,
        on_commit: Callable[[MergeOutcome], None] | None = None,
        operation_context: OperationContext | None = None,
    ) -> MergeOutcome:
        if operation_context is not None:
            context = operation_context.session
        effective_dialect = (
            operation_context.dialect
            if operation_context is not None
            else MONGODB_DIALECT_70
        )
        self._ensure_session_can_use_engine(context)
        if "_id" not in document:
            raise ValueError("merge_document requires an _id")
        assert_valid_root_document_id(document["_id"])

        async with self._get_lock(db_name, coll_name):
            storage = self._storage_view(context)
            collections = self._collections_view(context)
            option_store = self._collection_options_view(context)
            indexes_view = self._indexes_view(context)
            index_data_view = self._index_data_view(context)
            search_indexes_view = self._search_indexes_view(context)
            self._purge_expired_documents_locked(
                db_name,
                coll_name,
                context=context,
                indexes_view=indexes_view,
                index_data_view=index_data_view,
                storage_view=storage,
                now=(
                    self._ttl_now()
                    if operation_context is None
                    else operation_context.expressions.now.replace(
                        tzinfo=datetime.UTC,
                    )
                ),
            )
            with self._meta_lock:
                coll = storage.get(db_name, {}).get(coll_name, {})
                storage_key = self._storage_key(document["_id"])
                stored = coll.get(storage_key)
                collection_options = self._collection_options_snapshot_locked(
                    db_name,
                    coll_name,
                    collection_options=option_store,
                )

            original_document = (
                None
                if stored is None
                else deepcopy(self._borrow_storage_document(stored))
            )
            if original_document is None:
                candidates = (
                    coll.lookup(document["_id"])
                    if isinstance(coll, MemoryDocuments)
                    and uses_builtin_comparison(effective_dialect)
                    else None
                )
                for candidate_key in coll if candidates is None else candidates:
                    candidate_document = self._borrow_storage_document(
                        coll[candidate_key],
                    )
                    if document_matches_root_id_lookup(
                        DocumentCodec.to_public(candidate_document),
                        document["_id"],
                        dialect=effective_dialect,
                    ):
                        assert_document_matches_storage_key(
                            candidate_document,
                            candidate_key,
                            storage_key_for_id=self._storage_key,
                        )
                        original_document = deepcopy(candidate_document)
                        storage_key = candidate_key
                        break
            change = None
            if original_document is not None:
                assert_document_matches_storage_key(
                    original_document,
                    storage_key,
                    storage_key_for_id=self._storage_key,
                )
                if when_matched in {"keepExisting", "fail"}:
                    return MergeOutcome(
                        matched=True,
                        applied=False,
                        before_document=deepcopy(original_document),
                        after_document=deepcopy(original_document),
                    )
                next_document, modified, change = apply_matched_merge(
                    original_document,
                    document,
                    replace_document=when_matched == "replace",
                    dialect=effective_dialect,
                    capture=captures_changes(operation_context),
                )
                operation_type = "replace" if when_matched == "replace" else "update"
                if not modified:
                    if effective_dialect.key == "9.0":
                        enforce_collection_document_validation(
                            next_document,
                            options=collection_options,
                            original_document=original_document,
                            dialect=effective_dialect,
                        )
                    return MergeOutcome(
                        matched=True,
                        applied=False,
                        operation_type=operation_type,
                        before_document=deepcopy(original_document),
                        after_document=deepcopy(original_document),
                    )
            else:
                if when_not_matched != "insert":
                    return MergeOutcome(matched=False, applied=False)
                next_document = (
                    materialize_merge_insert_document(
                        document, dialect=effective_dialect
                    )
                    if when_matched == "merge"
                    else deepcopy(document)
                )
                operation_type = "insert"

            updated_storage_key = (
                storage_key
                if original_document is None
                else updated_document_storage_key(
                    original_document,
                    next_document,
                    storage_key,
                    storage_key_for_id=self._storage_key,
                )
            )

            validate_updated_size(
                next_document, effective_dialect, upsert=original_document is None,
                allow_opaque=operation_context is None,
            )
            enforce_collection_document_validation(
                next_document,
                options=collection_options,
                original_document=original_document,
                dialect=effective_dialect,
            )
            self._ensure_unique_indexes(
                db_name,
                coll_name,
                next_document,
                exclude_storage_key=(
                    storage_key if original_document is not None else None
                ),
                indexes_view=indexes_view,
                storage_view=storage,
                index_data_view=index_data_view,
                check_id_storage=True,
                scan_payload_id=True,
                collection_options=collection_options,
            )

            with self._document_state_rollback_locked(
                db_name,
                coll_name,
                context=context,
                storage=storage,
                indexes=indexes_view,
                index_data=index_data_view,
                search_indexes=search_indexes_view,
                collections=collections,
                options=option_store,
            ):
                coll = _documents_for_write(
                    storage.setdefault(db_name, {}), coll_name, collection_options
                )
                self._register_collection_locked(
                    db_name,
                    coll_name,
                    collections=collections,
                    collection_options=option_store,
                )
                self._invalidate_search_runtime_cache(db_name, coll_name)
                if original_document is not None:
                    self._update_indexes_locked(
                        db_name,
                        coll_name,
                        storage_key,
                        original_document,
                        action="delete",
                        index_data_view=index_data_view,
                        indexes_view=indexes_view,
                    )
                self._set_storage_document_locked(
                    coll,
                    updated_storage_key,
                    self._encode_storage_document(
                        next_document, collection_options.get("collation")
                    ),
                    previous_key=storage_key,
                )
                self._update_indexes_locked(
                    db_name,
                    coll_name,
                    updated_storage_key,
                    next_document,
                    action="insert",
                    index_data_view=index_data_view,
                    indexes_view=indexes_view,
                )

                outcome = MergeOutcome(
                    matched=original_document is not None,
                    applied=True,
                    operation_type=operation_type,
                    before_document=deepcopy(original_document),
                    after_document=deepcopy(next_document),
                )
                commit_sequence = self._record_committed_change(
                    operation_context,
                    self._change_payload(
                        db_name=db_name,
                        coll_name=coll_name,
                        post_image_available=post_image_enabled(
                            self._collection_options_snapshot_locked(
                                db_name, coll_name, collection_options=option_store
                            )
                        ),
                        **committed_change_content(
                            operation_context, original_document, next_document,
                            operation_type, change,
                        ),
                    ),
                )
                outcome = replace(outcome, commit_sequence=commit_sequence)
            if on_commit is not None:
                on_commit(outcome)
            return outcome

    @override
    async def get_document(
        self,
        db_name: str,
        coll_name: str,
        doc_id: DocumentId,
        *,
        projection: Projection | None = None,
        dialect: MongoDialect | None = None,
        context: ClientSession | None = None,
        operation_context: OperationContext | None = None,
    ) -> Document | None:
        if operation_context is not None:
            context = operation_context.session
        self._ensure_session_can_use_engine(context)
        effective_dialect = (
            operation_context.dialect
            if operation_context is not None
            else (dialect or MONGODB_DIALECT_70)
        )
        if self._is_profile_namespace(coll_name):
            document = self._profiler.get_entry(db_name, doc_id)
            if document is None:
                return None
            return apply_projection(
                document,
                projection,
                dialect=effective_dialect,
                variables=None
                if operation_context is None
                else operation_context.expressions,
                collation=None
                if operation_context is None
                else operation_context.collation,
            )
        async with self._get_lock(db_name, coll_name):
            self._purge_expired_documents_locked(
                db_name,
                coll_name,
                context=context,
                now=(
                    self._ttl_now()
                    if operation_context is None
                    else operation_context.expressions.now.replace(
                        tzinfo=datetime.UTC,
                    )
                ),
            )
            storage_key = self._storage_key(doc_id)
            coll = self._storage_view(context).get(db_name, {}).get(coll_name, {})
            data = coll.get(storage_key)
            builtin = uses_builtin_comparison(effective_dialect)
            if data is None and (not builtin or root_id_needs_semantic_lookup(doc_id)):
                candidates = (
                    coll.lookup(doc_id)
                    if builtin and isinstance(coll, MemoryDocuments)
                    else None
                )
                data = next(
                    (
                        coll[key]
                        for key in (coll if candidates is None else candidates)
                        if document_matches_root_id_lookup(
                            self._borrow_storage_document(coll[key]),
                            doc_id,
                            dialect=effective_dialect,
                        )
                    ),
                    None,
                )
        if data is None:
            return None
        document = self._copy_document_containers(
            self._borrow_public_storage_document(data),
        )
        if not document_matches_root_id_lookup(
            document,
            doc_id,
            dialect=effective_dialect,
        ):
            return None
        return apply_projection(
            document,
            projection,
            dialect=effective_dialect,
            variables=None
            if operation_context is None
            else operation_context.expressions,
            collation=None
            if operation_context is None
            else operation_context.collation,
        )

    @override
    async def delete_document(
        self,
        db_name: str,
        coll_name: str,
        doc_id: DocumentId,
        *,
        context: ClientSession | None = None,
    ) -> bool:
        self._ensure_session_can_use_engine(context)
        if self._is_profile_namespace(coll_name):
            return False
        async with self._get_lock(db_name, coll_name):
            storage_view = self._storage_view(context)
            coll = storage_view.get(db_name, {}).get(coll_name, {})
            indexes_view = self._indexes_view(context)
            index_data_view = self._index_data_view(context)
            search_indexes_view = self._search_indexes_view(context)
            collections_view = self._collections_view(context)
            option_store = self._collection_options_view(context)
            self._purge_expired_documents_locked(
                db_name,
                coll_name,
                context=context,
                indexes_view=indexes_view,
                index_data_view=index_data_view,
                storage_view=storage_view,
                now=self._ttl_now(),
            )
            storage_key = self._storage_key(doc_id)
            if storage_key not in coll and root_id_needs_semantic_lookup(doc_id):
                candidates = (
                    coll.lookup(doc_id) if isinstance(coll, MemoryDocuments) else None
                )
                storage_key = next(
                    (
                        key
                        for key in (coll if candidates is None else candidates)
                        if document_matches_root_id_lookup(
                            self._borrow_storage_document(coll[key]),
                            doc_id,
                            dialect=MONGODB_DIALECT_70,
                        )
                    ),
                    storage_key,
                )
            if storage_key in coll:
                document = self._borrow_storage_document(coll[storage_key])
                public_document = DocumentCodec.to_public(document)
                if not document_matches_root_id_lookup(
                    public_document,
                    doc_id,
                    dialect=MONGODB_DIALECT_70,
                ):
                    return False
                assert_document_matches_storage_key(
                    document, storage_key, storage_key_for_id=self._storage_key
                )
                with self._document_state_rollback_locked(
                    db_name,
                    coll_name,
                    context=context,
                    storage=storage_view,
                    indexes=indexes_view,
                    index_data=index_data_view,
                    search_indexes=search_indexes_view,
                    collections=collections_view,
                    options=option_store,
                ):
                    self._invalidate_search_runtime_cache(db_name, coll_name)
                    self._update_indexes_locked(
                        db_name,
                        coll_name,
                        storage_key,
                        document,
                        action="delete",
                        index_data_view=index_data_view,
                        indexes_view=indexes_view,
                    )
                    self._delete_storage_document_locked(coll, storage_key)
                return True
            return False

    @override
    def open_read_snapshot(
        self,
        db_name: str,
        coll_name: str,
        semantics: EngineFindSemantics,
        *,
        operation_context: OperationContext,
    ) -> ReadSnapshot:
        return _ImmediateOwnedReadSnapshot(
            self.scan_find_semantics(
                db_name,
                coll_name,
                semantics,
                context=operation_context.session,
            ),
            policy=SnapshotPolicy.STABLE,
            operation_id=operation_context.operation_id,
        )

    @override
    def scan_find_semantics(
        self,
        db_name: str,
        coll_name: str,
        semantics: EngineFindSemantics,
        *,
        context: ClientSession | None = None,
    ) -> AsyncIterable[Document]:
        natural_direction = natural_scan_direction(semantics.sort, semantics.hint)
        if natural_direction is not None:
            natural_sort = bool(semantics.sort and semantics.sort[0][0] == "$natural")
            natural_hint = natural_scan_direction(None, semantics.hint) is not None
            semantics = replace(
                semantics,
                sort=None if natural_sort else semantics.sort,
                hint=None if natural_hint else semantics.hint,
            )

        async def _scan():
            deadline = semantics.deadline
            self._record_operation_metadata(
                context,
                operation="scan_collection",
                comment=semantics.comment,
                max_time_ms=semantics.max_time_ms,
                hint=semantics.hint,
            )
            enforce_deadline(deadline)

            if self._is_profile_namespace(coll_name):
                documents = self._iter_documents_for_classic_text_query(
                    self._profile_documents(db_name),
                    indexes=[],
                    semantics=semantics,
                )
                documents = iter_find_documents(documents, semantics)
                for document in documents:
                    enforce_deadline(deadline)
                    yield document
                return

            async with self._get_lock(db_name, coll_name):
                coll = self._storage_view(context).get(db_name, {}).get(coll_name, {})
                indexes = (
                    self._indexes_view(context).get(db_name, {}).get(coll_name, [])
                )
                index_data = (
                    self._index_data_view(context).get(db_name, {}).get(coll_name, {})
                )
                self._purge_expired_documents_locked(
                    db_name,
                    coll_name,
                    context=context,
                    indexes_view=self._indexes_view(context),
                    index_data_view=self._index_data_view(context),
                    storage_view=self._storage_view(context),
                    now=semantics.variables.now.replace(
                        tzinfo=datetime.UTC,
                    ),
                )
                if semantics.text_query is None:
                    self._resolve_hint_index(
                        db_name,
                        coll_name,
                        semantics.hint,
                        indexes=indexes,
                        plan=semantics.query_plan,
                        dialect=semantics.dialect,
                        collation=semantics.collation,
                    )
                else:
                    resolve_classic_text_index_for_hint(
                        indexes,
                        semantics.hint,
                    )

                if natural_direction is not None:
                    candidate_items = list(coll.items())
                    if natural_direction == -1:
                        candidate_items.reverse()
                else:
                    candidate_items = self._candidate_items_for_plan_locked(
                        coll,
                        semantics.query_plan,
                        dialect=semantics.dialect,
                        indexes=indexes,
                        index_data=index_data,
                        collation=semantics.collation,
                        natural_order_limit=(
                            semantics.skip + semantics.limit
                            if (
                                not semantics.sort
                                and semantics.limit is not None
                                and isinstance(
                                    semantics.query_plan,
                                    EqualsCondition,
                                )
                            )
                            else None
                        ),
                    )
                # Writes replace StoredDocument versions. Retaining candidates
                # pins that view; custom decoder output is made owned when first
                # cached, so decoding and projection can stay demand-driven.
                document_source = (
                    self._borrow_storage_document(data)
                    for _storage_key, data in candidate_items
                )

                # Pipeline de procesamiento perezoso (streaming)
                document_source = self._iter_documents_for_classic_text_query(
                    document_source,
                    indexes=deepcopy(indexes)
                    if semantics.text_query is not None
                    else [],
                    semantics=semantics,
                )
                # Projection runs before constructing the public fields that
                # survive it; neither stream keeps the collection lock at yield.
                documents = iter_find_documents(
                    document_source, semantics, emit_public_documents=False
                )
                read_view_token = object()
                with self._meta_lock:
                    self._active_read_views[read_view_token] = candidate_items
                # Do not pin unrelated rows/index buckets through generator locals.
                del coll, indexes, index_data, candidate_items

            try:
                for document in documents:
                    enforce_deadline(deadline)
                    yield self._copy_document_containers(
                        DocumentCodec.to_public(document),
                    )
            finally:
                close = getattr(documents, "close", None)
                if close is not None:
                    close()
                with self._meta_lock:
                    self._active_read_views.pop(read_view_token, None)

        return _scan()

    @override
    async def update_with_operation(  # noqa: PLR0912, PLR0915
        self,
        db_name: str,
        coll_name: str,
        operation: UpdateOperation,
        upsert: bool = False,
        upsert_seed: Document | None = None,
        *,
        selector_filter: Filter | None = None,
        dialect: MongoDialect | None = None,
        context: ClientSession | None = None,
        bypass_document_validation: bool = False,
        replacement_document: Document | None = None,
        on_commit: Callable[[MutationOutcome], None] | None = None,
        operation_context: OperationContext | None = None,
    ) -> MutationOutcome:
        if operation_context is not None:
            context = operation_context.session
            operation = operation.bind(operation_context)
        deadline = operation_deadline(operation.max_time_ms)
        enforce_deadline(deadline)
        semantics = compile_update_semantics(
            operation,
            dialect=dialect,
            selector_filter=selector_filter,
        )
        async with self._get_lock(db_name, coll_name):
            with self._meta_lock:
                coll = self._storage_view(context).get(db_name, {}).get(coll_name)
                indexes_view = self._indexes_view(context)
                index_data_view = self._index_data_view(context)
                storage_view = self._storage_view(context)
                search_indexes_view = self._search_indexes_view(context)
                collections_view = self._collections_view(context)
                option_store = self._collection_options_view(context)
                collection_options = self._collection_options_snapshot_locked(
                    db_name,
                    coll_name,
                    collection_options=option_store,
                )
            self._purge_expired_documents_locked(
                db_name,
                coll_name,
                context=context,
                indexes_view=indexes_view,
                index_data_view=index_data_view,
                storage_view=storage_view,
                now=semantics.variables.now.replace(
                    tzinfo=datetime.UTC,
                ),
            )
            indexes = indexes_view.get(db_name, {}).get(coll_name, [])
            self._resolve_hint_index(
                db_name,
                coll_name,
                semantics.hint,
                indexes=indexes,
                plan=semantics.query_plan,
                dialect=semantics.dialect,
                collation=semantics.collation,
            )
            if coll is None:
                coll = {}

            candidate_items = list(
                self._candidate_items_for_plan_locked(
                    coll,
                    semantics.query_plan,
                    dialect=semantics.dialect,
                    indexes=indexes,
                    index_data=index_data_view.get(db_name, {}).get(coll_name, {}),
                    collation=semantics.collation,
                ),
            )
            enforce_deadline(deadline)
            if semantics.sort:
                matching_items: list[tuple[str, object, Document]] = []
                for storage_key, data in candidate_items:
                    candidate = self._borrow_storage_document(data)
                    if not QueryEngine.match_plan(
                        candidate,
                        semantics.query_plan,
                        dialect=semantics.dialect,
                        collation=semantics.collation,
                        variables=semantics.variables,
                    ):
                        continue
                    if (
                        semantics.selector_plan is not None
                        and not QueryEngine.match_plan(
                            candidate,
                            semantics.selector_plan,
                            dialect=semantics.dialect,
                            collation=semantics.collation,
                            variables=semantics.variables,
                        )
                    ):
                        continue
                    matching_items.append((storage_key, data, candidate))
                item_by_document_id = {
                    id(document): (storage_key, data)
                    for storage_key, data, document in matching_items
                }
                candidate_items = [
                    item_by_document_id[id(document)]
                    for document in sort_documents(
                        [document for _, _, document in matching_items],
                        semantics.sort,
                        dialect=semantics.dialect,
                        collation=semantics.collation,
                    )
                ]
                enforce_deadline(deadline)

            for storage_key, data in candidate_items:
                enforce_deadline(deadline)
                borrowed_document = self._borrow_storage_document(data)
                if not QueryEngine.match_plan(
                    borrowed_document,
                    semantics.query_plan,
                    dialect=semantics.dialect,
                    collation=semantics.collation,
                    variables=semantics.variables,
                ):
                    continue
                if semantics.selector_plan is not None and not QueryEngine.match_plan(
                    borrowed_document,
                    semantics.selector_plan,
                    dialect=semantics.dialect,
                    collation=semantics.collation,
                    variables=semantics.variables,
                ):
                    continue

                original_document = deepcopy(borrowed_document)
                document = (
                    materialize_replacement_document(
                        original_document,
                        replacement_document,
                    )
                    if replacement_document is not None
                    else deepcopy(borrowed_document)
                )
                assert_document_matches_storage_key(
                    original_document,
                    storage_key,
                    storage_key_for_id=self._storage_key,
                )
                if replacement_document is not None:
                    assert_valid_replacement_fields(document)
                    document = substitute_empty_root_timestamps(
                        document, semantics.variables.now
                    )
                    preserve_and_validate_pipeline_id(
                        original_document, document, dialect=semantics.dialect
                    )
                change = None
                if replacement_document is not None:
                    modified = replacement_document_changed(
                        original_document, document, replacement_document
                    )
                else:
                    modified, change = apply_update_with_change(
                        semantics.compiled_update_plan,
                        document,
                        variables=semantics.variables,
                        capture=captures_changes(operation_context),
                    )
                updated_storage_key = updated_document_storage_key(
                    original_document,
                    document,
                    storage_key,
                    storage_key_for_id=self._storage_key,
                )
                if modified and (
                    "_id" not in original_document
                    or (
                        replacement_document is None
                        and isinstance(
                            semantics.compiled_update_plan, CompiledUpdatePlan
                        )
                    )
                ):
                    assert_document_kept_storage_key(
                        document,
                        storage_key,
                        storage_key_for_id=self._storage_key,
                    )
                if modified:
                    validate_updated_size(
                        document,
                        semantics.dialect,
                        allow_opaque=operation_context is None,
                    )
                if not bypass_document_validation:
                    enforce_collection_document_validation(
                        document,
                        options=collection_options,
                        original_document=original_document,
                        dialect=semantics.dialect,
                    )
                self._ensure_unique_indexes(
                    db_name,
                    coll_name,
                    document,
                    exclude_storage_key=storage_key,
                    indexes_view=indexes_view,
                    storage_view=storage_view,
                    index_data_view=index_data_view,
                    check_id_storage=True,
                    scan_payload_id=False,
                    collection_options=collection_options,
                )
                with self._document_state_rollback_locked(
                    db_name,
                    coll_name,
                    context=context,
                    storage=storage_view,
                    indexes=indexes_view,
                    index_data=index_data_view,
                    search_indexes=search_indexes_view,
                    collections=collections_view,
                    options=option_store,
                ):
                    self._invalidate_search_runtime_cache(db_name, coll_name)
                    self._update_indexes_locked(
                        db_name,
                        coll_name,
                        storage_key,
                        original_document,
                        action="delete",
                        index_data_view=index_data_view,
                        indexes_view=indexes_view,
                    )
                    self._set_storage_document_locked(
                        coll,
                        updated_storage_key,
                        self._encode_storage_document(
                            document, collection_options.get("collation")
                        ),
                        previous_key=storage_key,
                    )
                    self._update_indexes_locked(
                        db_name,
                        coll_name,
                        updated_storage_key,
                        document,
                        action="insert",
                        index_data_view=index_data_view,
                        indexes_view=indexes_view,
                    )
                    enforce_deadline(deadline)
                    result = UpdateResult(
                        matched_count=1,
                        modified_count=1 if modified else 0,
                    )
                    captured = MutationOutcome(
                        result=result,
                        before_document=original_document,
                        after_document=deepcopy(document),
                        change=change,
                    )
                    if modified:
                        change_context = operation_context
                        if change_context is not None and "_id" not in document:
                            change_context = change_context.for_unpublishable_change()
                        content = committed_change_content(
                            change_context,
                            original_document,
                            document,
                            (
                                operation_context.change_operation_type
                                if operation_context is not None
                                else None
                            )
                            or "update",
                            change,
                        )
                        commit_sequence = self._record_committed_change(
                            change_context,
                            self._change_payload(
                                db_name=db_name, coll_name=coll_name, **content,
                                post_image_available=post_image_enabled(collection_options),
                            ),
                        )
                        captured = replace(
                            captured,
                            commit_sequence=commit_sequence,
                            change=content
                            if captures_changes(change_context)
                            else None,
                        )
                if on_commit is not None:
                    on_commit(captured)
                return captured

            if not upsert:
                enforce_deadline(deadline)
                result = UpdateResult(matched_count=0, modified_count=0)
                return MutationOutcome(result=result)

            new_doc = deepcopy(
                (
                    upsert_seed
                    if replacement_document is not None and upsert_seed is not None
                    else (
                        replacement_document
                        if replacement_document is not None
                        else (upsert_seed or {})
                    )
                ),
            )
            if replacement_document is None:
                semantics.compiled_upsert_plan.apply(
                    new_doc,
                    variables=semantics.variables,
                )
            if "_id" not in new_doc:
                new_doc["_id"] = ObjectId()
            if replacement_document is not None:
                new_doc = substitute_empty_root_timestamps(
                    new_doc, semantics.variables.now
                )
            new_doc = document_with_id_first(new_doc)
            assert_valid_upsert_document_id(
                new_doc["_id"], is_replacement=replacement_document is not None
            )
            validate_updated_size(
                new_doc,
                semantics.dialect,
                upsert=True,
                allow_opaque=operation_context is None,
            )
            if not bypass_document_validation:
                enforce_collection_document_validation(
                    new_doc,
                    options=collection_options,
                    original_document=None,
                    is_upsert_insert=True,
                    dialect=semantics.dialect,
                )

            with self._document_state_rollback_locked(
                db_name,
                coll_name,
                context=context,
                storage=storage_view,
                indexes=indexes_view,
                index_data=index_data_view,
                search_indexes=search_indexes_view,
                collections=collections_view,
                options=option_store,
            ):
                with self._meta_lock:
                    db = storage_view.setdefault(db_name, {})
                    coll = _documents_for_write(db, coll_name, collection_options)
                    self._register_collection_locked(
                        db_name,
                        coll_name,
                        collections=collections_view,
                        collection_options=option_store,
                    )

                storage_key = self._storage_key(new_doc["_id"])
                if storage_key in coll:
                    raise self._unique_key_error(
                        f"Duplicate key: _id={new_doc['_id']}",
                        f"{db_name}.{coll_name}",
                        new_doc,
                    )

                self._ensure_unique_indexes(
                    db_name,
                    coll_name,
                    new_doc,
                    indexes_view=indexes_view,
                    storage_view=storage_view,
                    index_data_view=index_data_view,
                    check_id_storage=True,
                    scan_payload_id=False,
                    collection_options=collection_options,
                )
                self._invalidate_search_runtime_cache(db_name, coll_name)
                self._set_storage_document_locked(
                    coll,
                    storage_key,
                    self._encode_storage_document(
                        new_doc, collection_options.get("collation")
                    ),
                )
                self._update_indexes_locked(
                    db_name,
                    coll_name,
                    storage_key,
                    new_doc,
                    action="insert",
                    index_data_view=index_data_view,
                    indexes_view=indexes_view,
                )
                enforce_deadline(deadline)
                result = UpdateResult(
                    matched_count=0,
                    modified_count=0,
                    upserted_id=new_doc["_id"],
                    did_upsert=True,
                )
                captured = MutationOutcome(
                    result=result,
                    after_document=deepcopy(new_doc),
                )
                commit_sequence = self._record_committed_change(
                    operation_context,
                    self._change_payload(
                        operation_type="insert",
                        db_name=db_name,
                        coll_name=coll_name,
                        document_key={"_id": new_doc["_id"]},
                        full_document=new_doc,
                    ),
                )
                captured = replace(captured, commit_sequence=commit_sequence)
            if on_commit is not None:
                on_commit(captured)
            return captured

    @override
    async def delete_with_operation(
        self,
        db_name: str,
        coll_name: str,
        operation: UpdateOperation,
        *,
        selector_filter: Filter | None = None,
        dialect: MongoDialect | None = None,
        context: ClientSession | None = None,
        on_commit: Callable[[DeleteOutcome], None] | None = None,
        operation_context: OperationContext | None = None,
    ) -> DeleteOutcome:
        if operation_context is not None:
            context = operation_context.session
        effective_dialect = (
            operation_context.dialect
            if operation_context is not None
            else (dialect or MONGODB_DIALECT_70)
        )
        variables = (
            operation_context.expressions
            if operation_context is not None
            else ensure_expression_context(operation.let)
        )
        query_plan = ensure_query_plan(
            operation.filter_spec,
            operation.plan,
            dialect=effective_dialect,
            variables=variables,
        )
        effective_selector_filter = (
            operation.filter_spec if selector_filter is None else selector_filter
        )
        selector_plan = ensure_query_plan(
            effective_selector_filter,
            None,
            dialect=effective_dialect,
            variables=variables,
        )
        effective_collation = normalize_collation(
            (
                operation_context.collation
                if operation_context is not None
                else operation.collation
            ),
        )
        async with self._get_lock(db_name, coll_name):
            storage_view = self._storage_view(context)
            coll = storage_view.get(db_name, {}).get(coll_name, {})
            indexes_view = self._indexes_view(context)
            index_data_view = self._index_data_view(context)
            search_indexes_view = self._search_indexes_view(context)
            collections_view = self._collections_view(context)
            option_store = self._collection_options_view(context)
            self._purge_expired_documents_locked(
                db_name,
                coll_name,
                context=context,
                indexes_view=indexes_view,
                index_data_view=index_data_view,
                storage_view=storage_view,
                now=variables.now.replace(tzinfo=datetime.UTC),
            )
            indexes = indexes_view.get(db_name, {}).get(coll_name, [])
            self._resolve_hint_index(
                db_name,
                coll_name,
                operation.hint,
                indexes=indexes,
                plan=query_plan,
                dialect=effective_dialect,
                collation=effective_collation,
            )
            candidate_items = list(
                self._candidate_items_for_plan_locked(
                    coll,
                    query_plan,
                    dialect=effective_dialect,
                    indexes=indexes,
                    index_data=index_data_view.get(db_name, {}).get(coll_name, {}),
                    collation=effective_collation,
                ),
            )
            if operation.sort:
                matching_items: list[tuple[str, object, Document]] = []
                for storage_key, data in candidate_items:
                    candidate = self._borrow_storage_document(data)
                    if QueryEngine.match_plan(
                        candidate,
                        query_plan,
                        dialect=effective_dialect,
                        collation=effective_collation,
                        variables=variables,
                    ) and QueryEngine.match_plan(
                        candidate,
                        selector_plan,
                        dialect=effective_dialect,
                        collation=effective_collation,
                        variables=variables,
                    ):
                        matching_items.append((storage_key, data, candidate))
                item_by_document_id = {
                    id(document): (storage_key, data)
                    for storage_key, data, document in matching_items
                }
                candidate_items = [
                    item_by_document_id[id(document)]
                    for document in sort_documents(
                        [document for _, _, document in matching_items],
                        operation.sort,
                        dialect=effective_dialect,
                        collation=effective_collation,
                    )
                ]
            for storage_key, data in candidate_items:
                document = self._borrow_storage_document(data)
                if not QueryEngine.match_plan(
                    document,
                    query_plan,
                    dialect=effective_dialect,
                    collation=effective_collation,
                    variables=variables,
                ):
                    continue
                if not QueryEngine.match_plan(
                    document,
                    selector_plan,
                    dialect=effective_dialect,
                    collation=effective_collation,
                    variables=variables,
                ):
                    continue
                assert_document_matches_storage_key(
                    document,
                    storage_key,
                    storage_key_for_id=self._storage_key,
                )
                with self._document_state_rollback_locked(
                    db_name,
                    coll_name,
                    context=context,
                    storage=storage_view,
                    indexes=indexes_view,
                    index_data=index_data_view,
                    search_indexes=search_indexes_view,
                    collections=collections_view,
                    options=option_store,
                ):
                    self._invalidate_search_runtime_cache(db_name, coll_name)
                    self._update_indexes_locked(
                        db_name,
                        coll_name,
                        storage_key,
                        document,
                        action="delete",
                        index_data_view=index_data_view,
                        indexes_view=indexes_view,
                    )
                    self._delete_storage_document_locked(coll, storage_key)
                    result = DeleteResult(deleted_count=1)
                    captured = DeleteOutcome(
                        result=result,
                        deleted_document=deepcopy(document),
                    )
                    change_context = operation_context
                    if change_context is not None and "_id" not in document:
                        change_context = change_context.for_unpublishable_change()
                    if result.deleted_count > 0:
                        commit_sequence = self._record_committed_change(
                            change_context,
                            self._change_payload(
                                operation_type="delete",
                                db_name=db_name,
                                coll_name=coll_name,
                                document_key=(
                                    {"_id": document["_id"]}
                                    if "_id" in document
                                    else {}
                                ),
                            ),
                        )
                        captured = replace(
                            captured,
                            commit_sequence=commit_sequence,
                        )
                if on_commit is not None:
                    on_commit(captured)
                return captured
            result = DeleteResult(deleted_count=0)
            return DeleteOutcome(result=result)

    @override
    async def count_find_semantics(
        self,
        db_name: str,
        coll_name: str,
        semantics: EngineFindSemantics,
        *,
        context: ClientSession | None = None,
        operation_context: OperationContext | None = None,
    ) -> int:
        if operation_context is not None:
            context = operation_context.session

        def _count_filtered(documents: Iterable[Document]) -> int:
            skipped = semantics.skip
            remaining = semantics.limit
            total = 0
            for _document in documents:
                enforce_deadline(semantics.deadline)
                if skipped:
                    skipped -= 1
                    continue
                if remaining is not None and remaining <= 0:
                    return total
                total += 1
                if remaining is not None:
                    remaining -= 1
            return total

        if self._is_profile_namespace(coll_name):
            documents = self._iter_documents_for_classic_text_query(
                self._profile_documents(db_name),
                indexes=[],
                semantics=semantics,
            )
            return _count_filtered(
                iter_filtered_documents(documents, semantics),
            )

        async with self._get_lock(db_name, coll_name):
            coll = self._storage_view(context).get(db_name, {}).get(coll_name, {})
            indexes = self._indexes_view(context).get(db_name, {}).get(coll_name, [])
            index_data = (
                self._index_data_view(context).get(db_name, {}).get(coll_name, {})
            )
            self._purge_expired_documents_locked(
                db_name,
                coll_name,
                context=context,
                indexes_view=self._indexes_view(context),
                index_data_view=self._index_data_view(context),
                storage_view=self._storage_view(context),
                now=semantics.variables.now.replace(
                    tzinfo=datetime.UTC,
                ),
            )
            if semantics.text_query is None:
                self._resolve_hint_index(
                    db_name,
                    coll_name,
                    semantics.hint,
                    indexes=indexes,
                    plan=semantics.query_plan,
                    dialect=semantics.dialect,
                    collation=semantics.collation,
                )
            else:
                resolve_classic_text_index_for_hint(indexes, semantics.hint)

            candidate_items = self._candidate_items_for_plan_locked(
                coll,
                semantics.query_plan,
                dialect=semantics.dialect,
                indexes=indexes,
                index_data=index_data,
                collation=semantics.collation,
            )
            document_source = (
                self._borrow_storage_document(data)
                for _storage_key, data in candidate_items
            )

            document_source = self._iter_documents_for_classic_text_query(
                document_source,
                indexes=indexes,
                semantics=semantics,
            )
            return _count_filtered(
                iter_filtered_documents(document_source, semantics),
            )

    @override
    async def create_index(
        self,
        db_name: str,
        coll_name: str,
        keys: IndexKeySpec,
        *,
        unique: bool = False,
        name: str | None = None,
        sparse: bool = False,
        hidden: bool = False,
        collation: Filter | None = None,
        partial_filter_expression: Filter | None = None,
        expire_after_seconds: int | None = None,
        weights: dict[str, int] | None = None,
        default_language: str | None = None,
        language_override: str | None = None,
        min_value: float | None = None,
        max_value: float | None = None,
        bucket_size: float | None = None,
        max_time_ms: int | None = None,
        context: ClientSession | None = None,
    ) -> str:
        normalized_keys = normalize_index_keys(keys)
        partial_filter_expression = normalize_partial_filter_expression(
            partial_filter_expression,
        )
        index_name = name or default_index_name(normalized_keys)
        try:
            index_definition = IndexDefinition(
                normalized_keys,
                name=index_name,
                unique=unique,
                sparse=sparse,
                hidden=hidden,
                collation=collation,
                partial_filter_expression=partial_filter_expression,
                expire_after_seconds=expire_after_seconds,
                weights=weights,
                default_language=default_language,
                language_override=language_override,
                min_value=min_value,
                max_value=max_value,
                bucket_size=bucket_size,
            )
        except ValueError as exc:
            raise OperationFailure(str(exc)) from exc
        validate_index_definition(index_definition)
        fields = index_fields(normalized_keys)
        special_directions = special_index_directions(normalized_keys)
        deadline = operation_deadline(max_time_ms)
        if special_directions:
            if not all(direction == "text" for direction in special_directions):
                if len(normalized_keys) != 1:
                    raise OperationFailure(
                        "special index types currently require a single-field key pattern",
                    )
            if unique:
                raise OperationFailure(
                    f"{special_directions[0]} indexes do not support unique",
                )
        if self._is_builtin_id_index(normalized_keys):
            if (
                name not in (None, "_id_")
                or sparse
                or hidden
                or collation is not None
                or partial_filter_expression is not None
                or expire_after_seconds is not None
                or weights is not None
                or default_language is not None
                or language_override is not None
                or min_value is not None
                or max_value is not None
                or bucket_size is not None
                or not unique
            ):
                raise OperationFailure(
                    "Conflicting index definition for '_id_'",
                )
            if not self._namespace_exists_locked(db_name, coll_name, context=context):
                await self.create_collection(db_name, coll_name, context=context)
            return "_id_"
        if index_name == "_id_":
            raise OperationFailure("Conflicting index definition for '_id_'")
        async with self._get_lock(db_name, coll_name):
            indexes_view = self._indexes_view(context)
            index_data_view = self._index_data_view(context)
            storage_view = self._storage_view(context)
            collections = self._collections_view(context)
            option_store = self._collection_options_view(context)
            search_indexes = self._search_indexes_view(context)
            enforce_deadline(deadline)
            with self._collection_state_rollback_locked(
                db_name,
                coll_name,
                storage=storage_view,
                indexes=indexes_view,
                index_data=index_data_view,
                search_indexes=search_indexes,
                collections=collections,
                options=option_store,
            ):
                with self._meta_lock:
                    db_indexes = indexes_view.setdefault(db_name, {})
                    coll_indexes = db_indexes.setdefault(coll_name, [])
                    self._register_collection_locked(
                        db_name,
                        coll_name,
                        collections=collections,
                        collection_options=option_store,
                    )

                existing_name = existing_index_for_definition(index_definition, coll_indexes)
                if existing_name is not None:
                    return existing_name

                new_index = EngineIndexRecord(
                    name=index_name,
                    fields=fields.copy(),
                    key=deepcopy(normalized_keys),
                    unique=unique,
                    sparse=sparse,
                    hidden=hidden,
                    collation=deepcopy(collation),
                    partial_filter_expression=deepcopy(
                        partial_filter_expression,
                    ),
                    expire_after_seconds=expire_after_seconds,
                    weights=deepcopy(index_definition.weights),
                    default_language=index_definition.default_language,
                    language_override=index_definition.language_override,
                    min_value=index_definition.min_value,
                    max_value=index_definition.max_value,
                    bucket_size=index_definition.bucket_size,
                )

                build = (
                    UniqueIndexBuild(f"{db_name}.{coll_name}", new_index)
                    if unique
                    else None
                )
                coll = storage_view.get(db_name, {}).get(coll_name, {})
                for data in coll.values():
                    enforce_deadline(deadline)
                    document = self._borrow_storage_document(data)
                    if not document_in_virtual_index(document, new_index):
                        continue
                    self._validate_compound_multikey_shape(
                        document, new_index, building=True
                    )
                    if build is not None:
                        build.add_document(document)

                ttl_indexes = [
                    index
                    for index in coll_indexes
                    if index.expire_after_seconds is not None
                ]
                if new_index.expire_after_seconds is not None:
                    ttl_indexes.append(new_index)
                self._assert_expired_documents_have_stable_identity_locked(
                    db_name,
                    coll_name,
                    ttl_indexes,
                    context=context,
                    storage_view=storage_view,
                )

                enforce_deadline(deadline)
                coll_indexes.append(new_index)
                if is_ordered_index_spec(normalized_keys):
                    self._rebuild_index_data_locked(
                        db_name,
                        coll_name,
                        new_index,
                        index_data_view=index_data_view,
                        storage_view=storage_view,
                    )
                self._purge_expired_documents_locked(
                    db_name,
                    coll_name,
                    context=context,
                    indexes_view=indexes_view,
                    index_data_view=index_data_view,
                    storage_view=storage_view,
                    now=self._ttl_now(),
                )
        return index_name

    @override
    async def list_indexes(
        self,
        db_name: str,
        coll_name: str,
        *,
        context: ClientSession | None = None,
    ) -> list[IndexDocument]:
        async with self._get_lock(db_name, coll_name):
            if not self._namespace_exists_locked(db_name, coll_name, context=context):
                return []
            indexes = self._indexes_view(context).get(db_name, {}).get(coll_name, [])
        result = [default_id_index_definition().to_list_document()]
        result.extend(
            index.to_definition().to_list_document() for index in deepcopy(indexes)
        )
        return result

    @override
    async def index_information(
        self,
        db_name: str,
        coll_name: str,
        *,
        context: ClientSession | None = None,
    ) -> IndexInformation:
        async with self._get_lock(db_name, coll_name):
            if not self._namespace_exists_locked(db_name, coll_name, context=context):
                return {}
            indexes = deepcopy(
                self._indexes_view(context).get(db_name, {}).get(coll_name, []),
            )
        result = default_id_index_information()
        result.update(
            {
                index.name: index.to_definition().to_information_entry()
                for index in indexes
            },
        )
        return result

    @override
    async def drop_index(
        self,
        db_name: str,
        coll_name: str,
        index_or_name: str | IndexKeySpec,
        *,
        context: ClientSession | None = None,
    ) -> None:
        async with self._get_lock(db_name, coll_name):
            indexes_view = self._indexes_view(context)
            index_data_view = self._index_data_view(context)
            storage_view = self._storage_view(context)
            search_indexes_view = self._search_indexes_view(context)
            collections_view = self._collections_view(context)
            option_store = self._collection_options_view(context)
            indexes = indexes_view.get(db_name, {}).get(coll_name, [])
            normalized_keys: IndexKeySpec | None = None
            target_name: str | None = None
            if isinstance(index_or_name, str):
                if index_or_name == "_id_":
                    raise OperationFailure("cannot drop _id index")
                target_name = index_or_name
            else:
                normalized_keys = normalize_index_keys(index_or_name)
                if self._is_builtin_id_index(normalized_keys):
                    raise OperationFailure("cannot drop _id index")
                matches = [
                    index for index in indexes if index["key"] == normalized_keys
                ]
                if not matches:
                    raise OperationFailure(
                        f"index not found with key pattern {normalized_keys!r}",
                    )
                if len(matches) > 1:
                    raise OperationFailure(
                        f"multiple indexes found with key pattern {normalized_keys!r}; drop by name instead",
                    )
                target_name = str(matches[0]["name"])
            with self._collection_state_rollback_locked(
                db_name,
                coll_name,
                storage=storage_view,
                indexes=indexes_view,
                index_data=index_data_view,
                search_indexes=search_indexes_view,
                collections=collections_view,
                options=option_store,
            ):
                for idx, index in enumerate(indexes):
                    if index["name"] == target_name:
                        del indexes[idx]
                        self._prune_index_data_locked(
                            db_name,
                            coll_name,
                            index_name=target_name,
                            index_data=index_data_view,
                        )
                        break
                else:
                    missing_target = (
                        f"index not found with name [{index_or_name}]"
                        if isinstance(index_or_name, str)
                        else f"index not found with key pattern {normalized_keys!r}"
                    )
                    raise server_error(missing_target, code=27)

                if (
                    db_name in indexes_view
                    and coll_name in indexes_view[db_name]
                    and not indexes_view[db_name][coll_name]
                ):
                    del indexes_view[db_name][coll_name]
                    if not indexes_view[db_name]:
                        del indexes_view[db_name]

    async def drop_database(
        self,
        db_name: str,
        *,
        context: ClientSession | None = None,
    ) -> None:
        lock_names: list[str] = []
        storage = self._storage_view(context)
        indexes = self._indexes_view(context)
        search_indexes = self._search_indexes_view(context)
        collections = self._collections_view(context)
        options = self._collection_options_view(context)
        with self._meta_lock:
            lock_names = sorted(
                set(storage.get(db_name, {}).keys())
                | set(indexes.get(db_name, {}).keys())
                | set(search_indexes.get(db_name, {}).keys())
                | set(collections.get(db_name, set()))
                | set(options.get(db_name, {}).keys()),
            )
        async with AsyncExitStack() as stack:
            for coll_name in lock_names:
                await stack.enter_async_context(
                    self._get_lock(db_name, coll_name),
                )
            storage = self._storage_view(context)
            indexes = self._indexes_view(context)
            index_data = self._index_data_view(context)
            search_indexes = self._search_indexes_view(context)
            collections = self._collections_view(context)
            options = self._collection_options_view(context)
            with self._database_drop_scope(
                db_name, storage,
                views=(indexes, index_data, search_indexes, collections, options),
            ):
                dropped_names = sorted(
                    set(storage.get(db_name, {}))
                    | set(indexes.get(db_name, {}))
                    | set(search_indexes.get(db_name, {}))
                    | set(collections.get(db_name, set()))
                    | set(options.get(db_name, {}))
                )
                storage.pop(db_name, None)
                indexes.pop(db_name, None)
                index_data.pop(db_name, None)
                search_indexes.pop(db_name, None)
                collections.pop(db_name, None)
                options.pop(db_name, None)
                ready_keys = [
                    key for key in self._search_index_ready_at if key[0] == db_name
                ]
                for key in ready_keys:
                    del self._search_index_ready_at[key]
                stale_cache_keys = [
                    key for key in self._search_document_cache if key[0] == db_name
                ]
                for key in stale_cache_keys:
                    del self._search_document_cache[key]
                stale_vector_cache_keys = [
                    key for key in self._vector_document_cache if key[0] == db_name
                ]
                for key in stale_vector_cache_keys:
                    del self._vector_document_cache[key]
                for name in dropped_names:
                    for payload in namespace_change_payloads("drop", db_name, name):
                        self._record_committed_payload(context, payload)
                if dropped_names:
                    for payload in namespace_change_payloads("dropDatabase", db_name):
                        self._record_committed_payload(context, payload)
        try:
            self._profiler.clear(db_name)
        except Exception:
            pass

    @override
    async def drop_indexes(
        self,
        db_name: str,
        coll_name: str,
        *,
        context: ClientSession | None = None,
    ) -> None:
        async with self._get_lock(db_name, coll_name):
            indexes_view = self._indexes_view(context)
            index_data_view = self._index_data_view(context)
            with self._collection_state_rollback_locked(
                db_name,
                coll_name,
                storage=self._storage_view(context),
                indexes=indexes_view,
                index_data=index_data_view,
                search_indexes=self._search_indexes_view(context),
                collections=self._collections_view(context),
                options=self._collection_options_view(context),
            ):
                if db_name in indexes_view and coll_name in indexes_view[db_name]:
                    del indexes_view[db_name][coll_name]
                    if not indexes_view[db_name]:
                        del indexes_view[db_name]
                self._prune_index_data_locked(
                    db_name,
                    coll_name,
                    index_data=index_data_view,
                )

    @override
    async def create_search_index(
        self,
        db_name: str,
        coll_name: str,
        definition: SearchIndexDefinition,
        *,
        max_time_ms: int | None = None,
        context: ClientSession | None = None,
    ) -> str:
        deadline = operation_deadline(max_time_ms)
        normalized_definition = normalize_search_index_definition(definition)
        async with self._get_lock(db_name, coll_name):
            search_indexes = self._search_indexes_view(context)
            collections = self._collections_view(context)
            option_store = self._collection_options_view(context)
            storage_view = self._storage_view(context)
            indexes_view = self._indexes_view(context)
            index_data_view = self._index_data_view(context)
            enforce_deadline(deadline)
            coll_search_indexes = search_indexes.get(db_name, {}).get(
                coll_name,
                [],
            )
            for existing in coll_search_indexes:
                if existing.name == normalized_definition.name:
                    if existing != normalized_definition:
                        raise OperationFailure(
                            f"Conflicting search index definition for '{normalized_definition.name}'",
                        )
                    return normalized_definition.name
            with (
                self._search_runtime_rollback_locked(
                    db_name,
                    {coll_name},
                ),
                self._collection_state_rollback_locked(
                    db_name,
                    coll_name,
                    storage=storage_view,
                    indexes=indexes_view,
                    index_data=index_data_view,
                    search_indexes=search_indexes,
                    collections=collections,
                    options=option_store,
                ),
            ):
                self._invalidate_search_runtime_cache(
                    db_name,
                    coll_name,
                    index_name=normalized_definition.name,
                )
                with self._meta_lock:
                    self._register_collection_locked(
                        db_name,
                        coll_name,
                        collections=collections,
                        collection_options=option_store,
                    )
                    db_search_indexes = search_indexes.setdefault(db_name, {})
                    coll_search_indexes = db_search_indexes.setdefault(
                        coll_name,
                        [],
                    )
                    coll_search_indexes.append(normalized_definition)
                    self._mark_search_index_pending(
                        db_name,
                        coll_name,
                        normalized_definition.name,
                    )
                    return normalized_definition.name

    @override
    async def list_search_indexes(
        self,
        db_name: str,
        coll_name: str,
        *,
        name: str | None = None,
        context: ClientSession | None = None,
    ) -> list[SearchIndexDocument]:
        async with self._get_lock(db_name, coll_name):
            indexes = deepcopy(
                self._search_indexes_view(context).get(db_name, {}).get(coll_name, []),
            )
        return build_search_index_documents(
            indexes,
            get_name=lambda index: index.name,
            get_definition=lambda index: index,
            get_ready_at_epoch=lambda index: self._search_index_ready_at.get(
                (db_name, coll_name, index.name),
            ),
            is_ready=lambda ready_at_epoch: (
                ready_at_epoch is None or ready_at_epoch <= time.time()
            ),
            name=name,
        )

    @override
    async def update_search_index(
        self,
        db_name: str,
        coll_name: str,
        name: str,
        definition: Document,
        *,
        max_time_ms: int | None = None,
        context: ClientSession | None = None,
    ) -> None:
        deadline = operation_deadline(max_time_ms)
        async with self._get_lock(db_name, coll_name):
            search_indexes = self._search_indexes_view(context)
            coll_search_indexes = search_indexes.get(db_name, {}).get(
                coll_name,
                [],
            )
            enforce_deadline(deadline)
            for idx, existing in enumerate(coll_search_indexes):
                if existing.name == name:
                    normalized_definition = validate_search_index_definition(
                        definition,
                        index_type=existing.index_type,
                    )
                    collections = self._collections_view(context)
                    option_store = self._collection_options_view(context)
                    storage_view = self._storage_view(context)
                    indexes_view = self._indexes_view(context)
                    index_data_view = self._index_data_view(context)
                    with (
                        self._search_runtime_rollback_locked(
                            db_name,
                            {coll_name},
                        ),
                        self._collection_state_rollback_locked(
                            db_name,
                            coll_name,
                            storage=storage_view,
                            indexes=indexes_view,
                            index_data=index_data_view,
                            search_indexes=search_indexes,
                            collections=collections,
                            options=option_store,
                        ),
                    ):
                        self._invalidate_search_runtime_cache(
                            db_name,
                            coll_name,
                            index_name=name,
                        )
                        coll_search_indexes[idx] = SearchIndexDefinition(
                            normalized_definition,
                            name=name,
                            index_type=existing.index_type,
                        )
                        self._mark_search_index_pending(
                            db_name,
                            coll_name,
                            name,
                        )
                        return
        raise OperationFailure(f"search index not found with name [{name}]")

    @override
    async def drop_search_index(
        self,
        db_name: str,
        coll_name: str,
        name: str,
        *,
        max_time_ms: int | None = None,
        context: ClientSession | None = None,
    ) -> None:
        deadline = operation_deadline(max_time_ms)
        async with self._get_lock(db_name, coll_name):
            search_indexes = self._search_indexes_view(context)
            coll_search_indexes = search_indexes.get(db_name, {}).get(
                coll_name,
                [],
            )
            enforce_deadline(deadline)
            for idx, existing in enumerate(coll_search_indexes):
                if existing.name == name:
                    with (
                        self._search_runtime_rollback_locked(
                            db_name,
                            {coll_name},
                        ),
                        self._collection_state_rollback_locked(
                            db_name,
                            coll_name,
                            storage=self._storage_view(context),
                            indexes=self._indexes_view(context),
                            index_data=self._index_data_view(context),
                            search_indexes=search_indexes,
                            collections=self._collections_view(context),
                            options=self._collection_options_view(context),
                        ),
                    ):
                        self._invalidate_search_runtime_cache(
                            db_name,
                            coll_name,
                            index_name=name,
                        )
                        del coll_search_indexes[idx]
                        self._search_index_ready_at.pop(
                            (db_name, coll_name, name),
                            None,
                        )
                        if not coll_search_indexes:
                            del search_indexes[db_name][coll_name]
                        if not search_indexes[db_name]:
                            del search_indexes[db_name]
                    return
        raise OperationFailure(f"search index not found with name [{name}]")

    async def execute_search(
        self,
        db_name: str,
        coll_name: str,
        request: SearchRequest,
    ) -> SearchExecutionOutcome:
        deadline = operation_deadline(request.max_time_ms)
        documents = await _execute_memory_search_documents(
            self,
            db_name,
            coll_name,
            request.effective_operator,
            request.effective_specification,
            query=request.query,
            operation_context=request.operation_context,
            result_limit_hint=request.result_limit_hint,
            downstream_filter_spec=request.downstream_filter_spec,
        )
        enforce_deadline(deadline)
        if request.mode is SearchExecutionMode.METADATA:
            return SearchExecutionOutcome(
                metadata=collect_search_metadata(
                    documents,
                    query=request.query,
                ),
                trace=SearchExecutionTrace(
                    backend="memory",
                    operation_id=request.operation_context.operation_id,
                    snapshot_captured=True,
                    matched_count=len(documents),
                    collector_document_count=len(documents),
                    collector_backend="semantic-core",
                    collector_count=(
                        (1 if request.query.stage_options.count else 0)
                        + (
                            len(request.query.stage_options.facet.definitions)
                            if request.query.stage_options.facet
                            else 0
                        )
                    ),
                    collector_plan=SearchCollectorPlan(
                        backend="semantic-core",
                        pushed_down=False,
                        candidate_exact=True,
                        count_strategy="materialized-outcome",
                        facet_strategy="semantic-accumulator",
                    ),
                ),
            )
        return SearchExecutionOutcome.from_documents(
            documents,
            backend="memory",
            operation_id=request.operation_context.operation_id,
        )

    async def explain_search(
        self,
        db_name: str,
        coll_name: str,
        request: SearchRequest,
        verbosity: SearchExplainVerbosity,
    ) -> QueryPlanExplanation:
        plan = await _plan_memory_search_documents(
            self,
            db_name,
            coll_name,
            request,
        )
        if verbosity is SearchExplainVerbosity.QUERY_PLANNER:
            return plan
        if (plan.details or {}).get("status") != "READY":
            message = f"search index [{request.query.index_name}] is not ready"
            raise OperationFailure(message)
        if request.mode is SearchExecutionMode.HITS:
            explanation = await _explain_memory_search_documents(
                self,
                db_name,
                coll_name,
                request.operator,
                request.specification,
                max_time_ms=request.max_time_ms,
                context=request.operation_context.session,
                operation_context=request.operation_context,
                result_limit_hint=request.result_limit_hint,
                downstream_filter_spec=request.downstream_filter_spec,
            )
            details = dict(explanation.details or {})
            details.update(
                {
                    "contractVersion": "search-v1",
                    "verbosity": verbosity.value,
                    "executionStats": SearchExecutionTrace.from_explain_details(
                        details,
                        default_backend="memory",
                        operation_id=request.operation_context.operation_id,
                    ).to_document(),
                },
            )
            return replace(explanation, details=details)
        outcome = await self.execute_search(db_name, coll_name, request)
        details = dict(plan.details or {})
        trace = outcome.trace
        details.update(
            {
                "contractVersion": "search-v1",
                "verbosity": verbosity.value,
                "executionStats": trace.to_document() if trace is not None else None,
            },
        )
        details["collectorPlan"] = (
            trace.collector_plan.to_document()
            if trace is not None and trace.collector_plan is not None
            else None
        )
        return replace(plan, details=details)

    def _iter_documents_for_classic_text_query(
        self,
        documents: Any,
        *,
        indexes: list[EngineIndexRecord],
        semantics: EngineFindSemantics,
    ):
        text_query = semantics.text_query
        if text_query is None:
            return documents
        index_name, fields = resolve_classic_text_index_for_hint(
            indexes,
            semantics.hint,
        )
        matched_index = next(
            (index for index in indexes if index.name == index_name),
            None,
        )
        weights = matched_index.weights if matched_index is not None else None

        def _iter():
            for document in documents:
                score = classic_text_score(
                    document,
                    field=fields,
                    query=text_query,
                    weights=weights,
                )
                if score is None:
                    continue
                yield attach_text_score(document, score)

        return _iter()

    @override
    async def explain_find_semantics(
        self,
        db_name: str,
        coll_name: str,
        semantics: EngineFindSemantics,
        *,
        context: ClientSession | None = None,
    ) -> QueryPlanExplanation:
        deadline = semantics.deadline
        self._record_operation_metadata(
            context,
            operation="explain_query_plan",
            comment=semantics.comment,
            max_time_ms=semantics.max_time_ms,
            hint=semantics.hint,
        )
        enforce_deadline(deadline)
        async with self._get_lock(db_name, coll_name):
            indexes = deepcopy(
                self._indexes.get(db_name, {}).get(coll_name, []),
            )
        text_index_resolution: tuple[str, tuple[str, ...]] | None = None
        if semantics.text_query is None:
            hinted_index = self._resolve_hint_index(
                db_name,
                coll_name,
                semantics.hint,
                indexes=indexes,
                plan=semantics.query_plan,
                dialect=semantics.dialect,
                collation=semantics.collation,
            )
        else:
            text_index_resolution = resolve_classic_text_index_for_hint(
                indexes,
                semantics.hint,
            )
            hinted_index = None
            if semantics.hint is not None:
                hinted_text_index_name, _ = text_index_resolution
                hinted_index = next(
                    (
                        deepcopy(index)
                        for index in indexes
                        if index.name == hinted_text_index_name
                    ),
                    None,
                )
        enforce_deadline(deadline)
        execution_plan = await self.plan_find_semantics(
            db_name,
            coll_name,
            semantics,
            context=context,
        )
        details = describe_virtual_index_usage(
            indexes,
            semantics.query_plan,
            hinted_index_name=None if hinted_index is None else hinted_index["name"],
            dialect=semantics.dialect,
            collation=semantics.collation,
        )
        if semantics.text_query is not None:
            assert text_index_resolution is not None
            text_index_name, text_fields = text_index_resolution
            text_index_metadata = next(
                (index for index in indexes if index.name == text_index_name),
                None,
            )
            text_details = {
                "textQuery": {
                    "backend": "python",
                    "index": text_index_name,
                    "fields": list(text_fields),
                    "rawQuery": semantics.text_query.raw_query,
                    "terms": list(semantics.text_query.terms),
                    "tokenizer": "lowercase+punctuation-split",
                    "caseSensitive": semantics.text_query.case_sensitive,
                    "diacriticSensitive": semantics.text_query.diacritic_sensitive,
                },
            }
            if semantics.text_query.required_phrases:
                text_details["textQuery"]["requiredPhrases"] = [
                    " ".join(phrase) for phrase in semantics.text_query.required_phrases
                ]
            if semantics.text_query.excluded_terms:
                text_details["textQuery"]["excludedTerms"] = list(
                    semantics.text_query.excluded_terms,
                )
            if semantics.text_query.excluded_phrases:
                text_details["textQuery"]["excludedPhrases"] = [
                    " ".join(phrase) for phrase in semantics.text_query.excluded_phrases
                ]
            if semantics.text_query.language is not None:
                text_details["textQuery"]["language"] = semantics.text_query.language
            if text_index_metadata is not None:
                if text_index_metadata.weights is not None:
                    text_details["textQuery"]["weights"] = deepcopy(
                        text_index_metadata.weights,
                    )
                if text_index_metadata.default_language is not None:
                    text_details["textQuery"]["defaultLanguage"] = (
                        text_index_metadata.default_language
                    )
                if text_index_metadata.language_override is not None:
                    text_details["textQuery"]["languageOverride"] = (
                        text_index_metadata.language_override
                    )
            details = (
                {**details, **text_details}
                if isinstance(details, dict)
                else text_details
            )
        return build_query_plan_explanation(
            engine="memory",
            strategy=execution_plan.strategy,
            semantics=semantics,
            details=details,
            hinted_index=None if hinted_index is None else hinted_index["name"],
            indexes=indexes,
            execution_lineage=execution_plan.execution_lineage,
            physical_plan=execution_plan.physical_plan,
            fallback_reason=execution_plan.fallback_reason,
        )

    @override
    async def plan_find_execution(
        self,
        db_name: str,
        coll_name: str,
        operation: FindOperation,
        *,
        dialect: MongoDialect | None = None,
        context: ClientSession | None = None,
    ) -> EngineReadExecutionPlan:
        semantics = compile_find_semantics_from_operation(
            operation,
            dialect=dialect,
        )
        return await self.plan_find_semantics(
            db_name,
            coll_name,
            semantics,
            context=context,
        )

    @override
    async def plan_find_semantics(
        self,
        db_name: str,
        coll_name: str,
        semantics: EngineFindSemantics,
        *,
        context: ClientSession | None = None,
    ) -> EngineReadExecutionPlan:
        del db_name, coll_name
        self._ensure_session_can_use_engine(context)
        lineage = [
            ExecutionLineageStep(
                runtime="python",
                phase="scan",
                detail="engine scan",
            ),
        ]
        if semantics.text_query is not None:
            lineage.append(
                ExecutionLineageStep(
                    runtime="python",
                    phase="text",
                    detail="classic text filter",
                ),
            )
        filter_sort_phases = python_find_filter_sort_phases(semantics)
        lineage.extend(
            ExecutionLineageStep(runtime="python", phase=phase, detail="semantic core")
            for phase in filter_sort_phases
        )
        if semantics.projection is not None:
            lineage.append(
                ExecutionLineageStep(
                    runtime="python",
                    phase="project",
                    detail="semantic core",
                ),
            )
        if semantics.skip or semantics.limit is not None:
            lineage.append(
                ExecutionLineageStep(
                    runtime="python",
                    phase="slice",
                    detail="semantic core",
                ),
            )
        return EngineReadExecutionPlan(
            semantics=semantics,
            strategy="python-text" if semantics.text_query is not None else "python",
            execution_lineage=tuple(lineage),
            physical_plan=(
                PhysicalPlanStep(runtime="python", operation="scan"),
                *(
                    (PhysicalPlanStep(runtime="python", operation="text"),)
                    if semantics.text_query is not None
                    else ()
                ),
                *(
                    PhysicalPlanStep(runtime="python", operation=phase)
                    for phase in filter_sort_phases
                ),
                *(
                    (PhysicalPlanStep(runtime="python", operation="project"),)
                    if semantics.projection is not None
                    else ()
                ),
                *(
                    (PhysicalPlanStep(runtime="python", operation="slice"),)
                    if semantics.skip or semantics.limit is not None
                    else ()
                ),
            ),
        )

    @override
    async def list_databases(
        self,
        *,
        context: ClientSession | None = None,
    ) -> list[str]:
        storage = self._storage_view(context)
        indexes = self._indexes_view(context)
        search_indexes = self._search_indexes_view(context)
        collections = self._collections_view(context)
        options = self._collection_options_view(context)
        with self._meta_lock:
            names = namespace_database_names(
                storage=storage,
                indexes=indexes,
                search_indexes=search_indexes,
                collections=collections,
                options=options,
            )
        return merge_profile_database_names(names, self._profiler)

    @override
    async def list_collections(
        self,
        db_name: str,
        *,
        context: ClientSession | None = None,
    ) -> list[str]:
        storage = self._storage_view(context)
        indexes = self._indexes_view(context)
        search_indexes = self._search_indexes_view(context)
        collections = self._collections_view(context)
        with self._meta_lock:
            names = namespace_collection_names(
                db_name,
                storage=storage,
                indexes=indexes,
                search_indexes=search_indexes,
                collections=collections,
            )
        return merge_profile_collection_names(
            names,
            db_name=db_name,
            profiler=self._profiler,
            profile_collection_name=self._PROFILE_COLLECTION_NAME,
        )

    @override
    async def collection_options(
        self,
        db_name: str,
        coll_name: str,
        *,
        context: ClientSession | None = None,
    ) -> dict[str, object]:
        collections = self._collections_view(context)
        storage = self._storage_view(context)
        indexes = self._indexes_view(context)
        search_indexes = self._search_indexes_view(context)
        options = self._collection_options_view(context)
        with self._meta_lock:
            return namespace_collection_options(
                db_name,
                coll_name,
                storage=storage,
                indexes=indexes,
                search_indexes=search_indexes,
                collections=collections,
                options=options,
                profiler=self._profiler,
                profile_collection_name=self._PROFILE_COLLECTION_NAME,
            )

    @override
    async def create_collection(
        self,
        db_name: str,
        coll_name: str,
        *,
        options: dict[str, object] | None = None,
        context: ClientSession | None = None,
    ) -> None:
        async with self._get_lock(db_name, coll_name):
            collections = self._collections_view(context)
            storage = self._storage_view(context)
            indexes = self._indexes_view(context)
            index_data = self._index_data_view(context)
            search_indexes = self._search_indexes_view(context)
            option_store = self._collection_options_view(context)
            with self._publication_scope(
                storage,
                views=(indexes, index_data, search_indexes, collections, option_store),
                touched_namespaces={(db_name, coll_name)},
            ):
                if (
                    coll_name in collections.get(db_name, set())
                    or coll_name in storage.get(db_name, {})
                    or coll_name in indexes.get(db_name, {})
                    or coll_name in search_indexes.get(db_name, {})
                ):
                    raise CollectionInvalid(
                        f"collection '{coll_name}' already exists",
                    )
                self._register_collection_locked(
                    db_name,
                    coll_name,
                    options=deepcopy(options or {}),
                    collections=collections,
                    collection_options=option_store,
                )

    async def _modify_collection_options(
        self, db_name, coll_name, *, options, context=None, dialect=None
    ):
        async with self._get_lock(db_name, coll_name):
            with self._publication_scope(
                self._storage_view(context), touched_namespaces={(db_name, coll_name)}
            ):
                store = self._collection_options_view(context)
                if coll_name not in self._collections_view(context).get(db_name, set()):
                    message = "ns does not exist"
                    raise server_error(message, code=26)
                updated = deepcopy(store.get(db_name, {}).get(coll_name, {}))
                updated.update(deepcopy(options))
                compile_collection_validation_semantics(updated, dialect=dialect)
                store.setdefault(db_name, {})[coll_name] = updated

    @override
    async def rename_collection(
        self,
        db_name: str,
        coll_name: str,
        new_name: str,
        *,
        context: ClientSession | None = None,
    ) -> None:
        await self._rename_collection(db_name, coll_name, new_name, context=context)

    async def _rename_collection(
        self,
        db_name: str,
        coll_name: str,
        new_name: str,
        *,
        context: ClientSession | None = None,
        drop_target: bool = False,
    ) -> None:
        if coll_name == new_name:
            message = "collection names must differ"
            raise server_error(message, code=20)
        lock_names = sorted({coll_name, new_name})
        async with AsyncExitStack() as stack:
            for name in lock_names:
                await stack.enter_async_context(self._get_lock(db_name, name))
            storage = self._storage_view(context)
            indexes = self._indexes_view(context)
            index_data = self._index_data_view(context)
            search_indexes = self._search_indexes_view(context)
            collections = self._collections_view(context)
            option_store = self._collection_options_view(context)
            with self._meta_lock:
                if (
                    coll_name not in collections.get(db_name, set())
                    and coll_name not in storage.get(db_name, {})
                    and coll_name not in indexes.get(db_name, {})
                    and coll_name not in search_indexes.get(db_name, {})
                ):
                    message = f"collection '{coll_name}' does not exist"
                    raise server_error(message, code=26)
                target_exists = (
                    new_name in collections.get(db_name, set())
                    or new_name in storage.get(db_name, {})
                    or new_name in indexes.get(db_name, {})
                    or new_name in search_indexes.get(db_name, {})
                )
                if target_exists and not drop_target:
                    message = f"collection '{new_name}' already exists"
                    raise server_error(message, code=48)

                affected_names = {coll_name, new_name}
                with (
                    self._search_runtime_rollback_locked(
                        db_name,
                        affected_names,
                    ),
                    self._collection_state_rollback_locked(
                        db_name,
                        coll_name,
                        related_names={new_name},
                        storage=storage,
                        indexes=indexes,
                        index_data=index_data,
                        search_indexes=search_indexes,
                        collections=collections,
                        options=option_store,
                    ),
                ):
                    if target_exists:
                        self._drop_collection_contents_locked(
                            db_name, new_name, context=context, record=False
                        )
                    db_storage = storage.get(db_name)
                    if db_storage is not None and coll_name in db_storage:
                        db_storage[new_name] = db_storage.pop(coll_name)

                    db_indexes = indexes.get(db_name)
                    if db_indexes is not None and coll_name in db_indexes:
                        db_indexes[new_name] = db_indexes.pop(coll_name)

                    db_index_data = index_data.get(db_name)
                    if db_index_data is not None and coll_name in db_index_data:
                        db_index_data[new_name] = db_index_data.pop(coll_name)

                    db_search_indexes = search_indexes.get(db_name)
                    if db_search_indexes is not None and coll_name in db_search_indexes:
                        db_search_indexes[new_name] = db_search_indexes.pop(
                            coll_name,
                        )
                    for cache in (
                        self._search_index_ready_at,
                        self._search_document_cache,
                        self._vector_document_cache,
                    ):
                        for key in [
                            key for key in cache
                            if key[0] == db_name and key[1] == coll_name
                        ]:
                            cache[(db_name, new_name, key[2])] = cache.pop(key)

                    db_options = option_store.get(db_name)
                    if db_options is not None and coll_name in db_options:
                        db_options[new_name] = db_options.pop(coll_name)

                    self._prune_collection_registry_locked(
                        db_name,
                        coll_name,
                        collections=collections,
                        collection_options=option_store,
                    )
                    self._register_collection_locked(
                        db_name,
                        new_name,
                        options=deepcopy(
                            option_store.get(db_name, {}).get(new_name, {}),
                        ),
                        collections=collections,
                        collection_options=option_store,
                    )
                    self._record_namespace_changes(
                        context,
                        namespace_change_payloads(
                            "rename", db_name, coll_name, new_name=new_name
                        ),
                    )

    @override
    async def drop_collection(
        self,
        db_name: str,
        coll_name: str,
        *,
        context: ClientSession | None = None,
    ) -> None:
        self._ensure_session_can_use_engine(context)
        if self._is_profile_namespace(coll_name):
            self._profiler.clear(db_name)
            return
        async with self._get_lock(db_name, coll_name):
            storage = self._storage_view(context)
            indexes = self._indexes_view(context)
            index_data = self._index_data_view(context)
            search_indexes = self._search_indexes_view(context)
            collections = self._collections_view(context)
            option_store = self._collection_options_view(context)
            with (
                self._search_runtime_rollback_locked(
                    db_name,
                    {coll_name},
                ),
                self._collection_state_rollback_locked(
                    db_name,
                    coll_name,
                    storage=storage,
                    indexes=indexes,
                    index_data=index_data,
                    search_indexes=search_indexes,
                    collections=collections,
                    options=option_store,
                ),
                self._meta_lock,
            ):
                self._drop_collection_contents_locked(
                    db_name, coll_name, context=context
                )

    def _drop_collection_contents_locked(
        self, db_name, coll_name, *, context, record=True
    ):
        """Caller owns locks and the complete namespace rollback/publication scope."""
        storage = self._storage_view(context)
        indexes = self._indexes_view(context)
        index_data = self._index_data_view(context)
        search_indexes = self._search_indexes_view(context)
        collections = self._collections_view(context)
        option_store = self._collection_options_view(context)
        existed = any(
            coll_name in store.get(db_name, {})
            for store in (
                storage, indexes, search_indexes, collections, option_store
            )
        )
        self._invalidate_search_runtime_cache(db_name, coll_name)
        self._prune_collection_registry_locked(
            db_name,
            coll_name,
            collections=collections,
            collection_options=option_store,
        )
        if db_name in storage and coll_name in storage[db_name]:
            del storage[db_name][coll_name]
            if not storage[db_name]:
                del storage[db_name]
        if db_name in indexes and coll_name in indexes[db_name]:
            del indexes[db_name][coll_name]
            if not indexes[db_name]:
                del indexes[db_name]
        self._prune_index_data_locked(
            db_name,
            coll_name,
            index_data=index_data,
        )
        if db_name in search_indexes and coll_name in search_indexes[db_name]:
            del search_indexes[db_name][coll_name]
            if not search_indexes[db_name]:
                del search_indexes[db_name]
        ready_at = self._search_index_ready_at
        for key in [
            key for key in ready_at if key[0] == db_name and key[1] == coll_name
        ]:
            del ready_at[key]
        if existed and record:
            for payload in namespace_change_payloads(
                "drop", db_name, coll_name
            ):
                self._record_committed_payload(context, payload)
