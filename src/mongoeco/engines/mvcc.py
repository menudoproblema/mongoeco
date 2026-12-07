from __future__ import annotations

from dataclasses import dataclass, field, replace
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
    expiration_event: int | None = None


@dataclass(slots=True)
class MemoryMvccState:
    snapshot_version: int
    storage: dict[str, dict[str, dict[Any, Any]]]
    indexes: dict[str, dict[str, list[EngineIndexRecord]]]
    index_data: dict[str, dict[str, dict[str, dict[tuple[Any, ...], set[Any]]]]]
    search_indexes: dict[str, dict[str, list[SearchIndexDefinition]]]
    collections: dict[str, set[str]]
    collection_options: dict[str, dict[str, Document]]
    initial_namespaces: frozenset[tuple[str, str]] = frozenset()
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

    def current_expirations(self) -> MemoryMvccState:
        """Only publish maintenance that still owns its original record."""
        if not (
            self.concurrent_records
            or self.concurrent_catalog
            or self.concurrent_databases
        ):
            return self
        obsolete_events = {
            write.expiration_event
            for write in self.record_writes
            if write.expiration_event is not None
            and (
                (write.namespace, write.source) in self.concurrent_records
                or write.namespace in self.concurrent_catalog
                or write.namespace[0] in self.concurrent_databases
            )
        }
        if not obsolete_events:
            return self
        writes = [
            write
            for write in self.record_writes
            if write.expiration_event not in obsolete_events
        ]
        stale_scopes = {
            write.namespace
            for write in self.record_writes
            if write.expiration_event in obsolete_events
        }
        stale_scopes.difference_update(write.namespace for write in writes)
        stale_scopes.difference_update(self.catalog_namespaces)
        scopes = self.touched_namespaces - stale_scopes
        return replace(
            self,
            record_writes=writes,
            touched_namespaces=scopes,
            pending_changes=[
                event
                for i, event in enumerate(self.pending_changes)
                if i not in obsolete_events
            ],
            has_writes=bool(scopes or self.touched_databases),
        )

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
            initial_namespaces=frozenset(
                (db, coll) for db, names in collections.items() for coll in names
            ),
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
