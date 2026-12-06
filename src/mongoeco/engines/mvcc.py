from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, cast

from mongoeco.engines._memory_collection import MemoryIndexMap


if TYPE_CHECKING:
    from mongoeco.types import Document, EngineIndexRecord, SearchIndexDefinition


@dataclass(frozen=True, slots=True)
class MemoryRecordWrite:
    namespace: tuple[str, str]
    source: Any
    target: Any
    before: object
    after: object


@dataclass(slots=True)
class MemoryMvccState:
    snapshot_version: int
    storage: dict[str, dict[str, dict[Any, Any]]]
    indexes: dict[str, dict[str, list[EngineIndexRecord]]]
    index_data: dict[str, dict[str, dict[str, dict[tuple[Any, ...], set[Any]]]]]
    search_indexes: dict[str, dict[str, list[SearchIndexDefinition]]]
    collections: dict[str, set[str]]
    collection_options: dict[str, dict[str, Document]]
    pending_changes: list[Document | None] = field(default_factory=list)
    touched_namespaces: set[tuple[str, str]] = field(default_factory=set)
    touched_databases: set[str] = field(default_factory=set)
    concurrent_namespaces: set[tuple[str, str]] = field(default_factory=set)
    concurrent_databases: set[str] = field(default_factory=set)
    catalog_namespaces: set[tuple[str, str]] = field(default_factory=set)
    concurrent_catalog: set[tuple[str, str]] = field(default_factory=set)
    concurrent_records: set[tuple[tuple[str, str], Any]] = field(default_factory=set)
    record_writes: list[MemoryRecordWrite] = field(default_factory=list)
    has_writes: bool = False

    def has_write_conflict(self) -> bool:
        return (
            not self.catalog_namespaces.isdisjoint(self.concurrent_namespaces)
            or not self.touched_namespaces.isdisjoint(self.concurrent_catalog)
            or not self.touched_databases.isdisjoint(self.concurrent_databases)
            or any(db in self.concurrent_databases for db, _ in self.touched_namespaces)
            or any(db in self.touched_databases for db, _ in self.concurrent_namespaces)
        )

    @classmethod
    def capture(
        cls,
        *,
        snapshot_version: int,
        storage: dict[str, dict[str, dict[Any, Any]]],
        indexes: dict[str, dict[str, list[EngineIndexRecord]]],
        index_data: dict[str, dict[str, dict[str, dict[tuple[Any, ...], set[Any]]]]],
        search_indexes: dict[str, dict[str, list[SearchIndexDefinition]]],
        collections: dict[str, set[str]],
        collection_options: dict[str, dict[str, Document]],
    ) -> MemoryMvccState:
        # Optimizamos evitando deepcopy de todo el almacenamiento.
        # Solo copiamos las estructuras de contenedores (dict/list/set).
        # Los documentos individuales (valores en storage) no se copian
        # porque el motor los trata como inmutables al reemplazarlos siempre.
        return cls(
            snapshot_version=snapshot_version,
            storage={
                db: {coll: docs.copy() for coll, docs in db_colls.items()}
                for db, db_colls in storage.items()
            },
            indexes={
                db: {coll: idxs.copy() for coll, idxs in db_idxs.items()}
                for db, db_idxs in indexes.items()
            },
            index_data={
                db: {
                    coll: {
                        idx_name: (
                            cast(
                                "dict[tuple[Any, ...], set[Any]]",
                                idx_map.copy(),
                            )
                            if isinstance(idx_map, MemoryIndexMap)
                            else {
                                key: members.copy() for key, members in idx_map.items()
                            }
                        )
                        for idx_name, idx_map in coll_idxs.items()
                    }
                    for coll, coll_idxs in db_colls.items()
                }
                for db, db_colls in index_data.items()
            },
            search_indexes={
                db: {coll: idxs.copy() for coll, idxs in db_idxs.items()}
                for db, db_idxs in search_indexes.items()
            },
            collections={db: colls.copy() for db, colls in collections.items()},
            collection_options={
                db: {coll: opts.copy() for coll, opts in db_opts.items()}
                for db, db_opts in collection_options.items()
            },
        )


@dataclass(frozen=True, slots=True)
class EngineMvccSnapshot:
    snapshot_version: int
    transaction_active: bool
    engine_mode: str
    metadata: dict[str, object] = field(default_factory=dict)
