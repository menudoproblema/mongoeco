"""Connection-owned metadata validity and short, composable read views."""

from __future__ import annotations

import sqlite3

from contextlib import contextmanager
from typing import TYPE_CHECKING, Any


if TYPE_CHECKING:
    from collections.abc import Iterator

    from mongoeco.engines._sqlite_runtime import SQLiteCacheState
    from mongoeco.engines._sqlite_vector_backend import SQLiteVectorBackendState
    from mongoeco.types import EngineIndexRecord


class SQLiteConnection(sqlite3.Connection):
    """Metadata never crosses connection snapshots or outlives its owner."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.index_catalogs: dict[
            tuple[str, str], tuple[int, list[EngineIndexRecord]]
        ] = {}
        self.collection_features: dict[tuple[str, str, str], bool | str] = {}
        self._reader_feature_version: tuple[int, int] | None = None
        self._reader_features: dict[tuple[str, str, str], bool | str] = {}
        self.vector_backends: dict[tuple[str, str], SQLiteVectorBackendState] = {}
        self._vector_data_version: int | None = None
        self.transaction_created_namespaces: set[tuple[str, str]] | None = None
        self.transaction_cache: SQLiteCacheState | None = None
        self.index_bson_identities = False
        self._catalog_data_version: int | None = None
        self.empty_options_observation: tuple[int, str, str] | None = None

    def _committed_version(self) -> tuple[int, int]:
        # data_version is comparable only on this connection. total_changes
        # also observes its own writes, including a conservative miss on rollback.
        return self.execute("PRAGMA main.data_version").fetchone()[
            0
        ], self.total_changes

    def pin_reader_features(self, reader: SQLiteConnection) -> None:
        """Share observations only across readers of one committed generation.

        The caller holds the engine lock, excluding operations on this primary.
        An external commit during snapshot acquisition invalidates the comparison.
        """
        if self.in_transaction:
            return
        before = self._committed_version()
        reader.refresh_catalog_validity()
        if self._committed_version() != before:
            return
        if before != self._reader_feature_version:
            self._reader_features = {}
            self._reader_feature_version = before
        reader.collection_features = self._reader_features

    def refresh_catalog_validity(self) -> None:
        if self.in_transaction:
            # BEGIN alone does not establish the SQLite read snapshot. Pin it
            # before comparing this connection's external-change observation.
            self.execute("SELECT 1 FROM sqlite_schema LIMIT 1").fetchone()
        version = self.execute("PRAGMA main.data_version").fetchone()[0]
        if version != self._catalog_data_version:
            self.index_catalogs.clear()
            self.collection_features = {}
            self._catalog_data_version = version

    def refresh_vector_validity(self) -> None:
        # The caller has already read the index definition in this snapshot.
        version = self.execute("PRAGMA main.data_version").fetchone()[0]
        if version != self._vector_data_version:
            self.vector_backends.clear()
            self._vector_data_version = version

    def close(self) -> None:
        try:
            super().close()
        finally:
            self.index_catalogs.clear()
            self.collection_features = {}
            self._catalog_data_version = None
            self._reader_features = {}
            self.vector_backends.clear()
            self.transaction_cache = None
            self._vector_data_version = None
            self.empty_options_observation = None


@contextmanager
def sqlite_read_scope(conn: sqlite3.Connection | None) -> Iterator[None]:
    """Keep catalog planning and data acquisition in the same SQLite view.

    Join an existing user/write transaction without committing it. A dedicated
    reader begins its own transaction and retains it until physical close.
    This scope only owns a short transaction on otherwise idle connections.
    """
    if not isinstance(conn, sqlite3.Connection) or conn.in_transaction:
        yield
        return
    conn.execute("SAVEPOINT mongoeco_catalog_read")
    try:
        yield
    except BaseException as error:
        try:
            conn.execute("ROLLBACK TO SAVEPOINT mongoeco_catalog_read")
            conn.execute("RELEASE SAVEPOINT mongoeco_catalog_read")
        except sqlite3.Error as cleanup_error:
            error.add_note(f"SQLite read scope cleanup failed: {cleanup_error}")
        if isinstance(conn, SQLiteConnection):
            conn.index_catalogs.clear()
            conn.collection_features.clear()
        raise
    else:
        conn.execute("RELEASE SAVEPOINT mongoeco_catalog_read")
