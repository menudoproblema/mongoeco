from __future__ import annotations

import sqlite3
import threading

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field

from mongoeco.core.search import (  # noqa: TC001 - dataclass annotations are introspectable
    MaterializedSearchDocument,
)
from mongoeco.engines._sqlite_index_catalog import SQLiteCatalogPool
from mongoeco.engines._sqlite_reader import (
    SQLiteScanReader,  # noqa: TC001 - introspectable
)
from mongoeco.engines._sqlite_vector_backend import (  # noqa: TC001 - introspectable
    SQLiteVectorBackendState,
)
from mongoeco.types import EngineIndexRecord  # noqa: TC001 - introspectable


@dataclass(slots=True)
class SQLiteRuntimeState:
    connection: sqlite3.Connection | None = None
    connection_count: int = 0
    scan_condition: threading.Condition = field(default_factory=threading.Condition)
    active_scan_count: int = 0
    scan_stop_events: set[threading.Event] = field(default_factory=set)
    scan_readers: set[SQLiteScanReader] = field(default_factory=set)
    scan_close_failures: int = 0
    thread_local: threading.local = field(default_factory=threading.local)
    executor: ThreadPoolExecutor | None = None
    owns_executor: bool = False
    fts5_available: bool | None = None


@dataclass(slots=True)
class SQLiteCacheState:
    index_catalog_pool: SQLiteCatalogPool = field(default_factory=SQLiteCatalogPool)
    index_cache: dict[tuple[str, str], tuple[int, list[EngineIndexRecord]]] = field(
        default_factory=dict
    )
    index_metadata_versions: dict[tuple[str, str], int] = field(default_factory=dict)
    collection_id_cache: dict[tuple[str, str], int] = field(default_factory=dict)
    collection_features_cache: dict[tuple[str, str, str], bool | str] = field(
        default_factory=dict
    )
    ensured_multikey_physical_indexes: set[str] = field(default_factory=set)
    ensured_search_backends: set[str] = field(default_factory=set)
    vector_search_backends: dict[tuple[str, str], SQLiteVectorBackendState] = field(
        default_factory=dict
    )
    search_backend_versions: dict[tuple[str, str], int] = field(default_factory=dict)
    materialized_search_entry_cache: dict[
        tuple[str, str, str, int],
        dict[str, tuple[tuple[tuple[str, str], ...], MaterializedSearchDocument]],
    ] = field(default_factory=dict)
    compound_should_score_cache: dict[
        tuple[str, str, str, int, str], dict[str, dict[str, float]]
    ] = field(default_factory=dict)
    compound_rank_cache: dict[
        tuple[str, str, str, int, str],
        dict[tuple[tuple[str, ...], int | None], tuple[str, ...]],
    ] = field(default_factory=dict)
    compound_topk_prefilter_cache: dict[
        tuple[str, str, str, int, str],
        dict[
            tuple[tuple[str, ...], int, tuple[tuple[str, ...], ...] | None],
            tuple[tuple[str, ...], dict[str, object]],
        ],
    ] = field(default_factory=dict)
