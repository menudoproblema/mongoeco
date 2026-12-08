from __future__ import annotations

import sqlite3

from concurrent.futures import Future
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from mongoeco.core.server_errors import transaction_write_conflict
from mongoeco.engines._sqlite_runtime import SQLiteCacheState
from mongoeco.errors import InvalidOperation
from mongoeco.session import ClientSession, EngineTransactionContext


class SQLiteWriterPendingError(Exception):
    """The job has not started mutating and can wait off the worker pool."""

    def __init__(self, finished: Future[None] | None, timeout_ms: int):
        super().__init__("An active file transaction owns the SQLite writer")
        self.finished = finished
        self.timeout_ms = timeout_ms


if TYPE_CHECKING:
    from datetime import datetime


@dataclass(slots=True)
class _WriteState:
    # None represents an owned outer transaction, names represent savepoints.
    frames: list[str | None] = field(default_factory=list)
    rollback_required: bool = False


@dataclass(slots=True)
class _Transaction:
    session: ClientSession
    connection: sqlite3.Connection
    dedicated: bool
    provisional_consumers: dict[str, int] = field(default_factory=dict)
    pending_expirations: dict[tuple[str, str], datetime] = field(default_factory=dict)
    attempted_write: bool = False
    finished: Future[None] = field(default_factory=Future)


class SQLiteSessionRuntime:
    def __init__(self, engine):
        self._engine = engine
        self._transactions: dict[str, _Transaction] = {}
        self._write_savepoint_counter = 0
        self._write_states: dict[sqlite3.Connection, _WriteState] = {}

    def _next_write_savepoint_name(self) -> str:
        self._write_savepoint_counter += 1
        return f"mongoeco_write_{self._write_savepoint_counter}"

    def _ensure_write_state_usable(self, conn: sqlite3.Connection) -> None:
        state = self._write_states.get(conn)
        if state is not None and state.rollback_required:
            msg = "SQLite connection requires rollback after failed write cleanup"
            raise InvalidOperation(msg)

    def _discard_finished_write_state(self, conn: sqlite3.Connection) -> None:
        state = self._write_states.get(conn)
        if state is not None and not state.frames and not state.rollback_required:
            del self._write_states[conn]

    def clear_write_states(self) -> None:
        """Release write-frame references when the engine detaches its storage."""
        self._write_states.clear()
        with ExitStack() as cleanup:
            for txn in self._transactions.values():
                if txn.dedicated:
                    cleanup.callback(txn.finished.set_result, None)
                    cleanup.callback(txn.connection.close)
            self._transactions.clear()

    @property
    def primary_owner_id(self) -> str | None:
        if self._engine._path == ":memory:":
            return next(iter(self._transactions), None)
        return None

    def _clear_rollback_sensitive_caches(self) -> None:
        self._engine._invalidate_index_cache()
        self._engine._invalidate_collection_id_cache()
        self._engine._invalidate_collection_features_cache()
        self._engine._ensured_multikey_physical_indexes.clear()
        self._engine._ensured_search_backends.clear()
        self._engine._vector_search_backends.clear()
        self._engine._search_backend_versions.clear()
        self._engine._materialized_search_entry_cache.clear()
        self._engine._clear_compound_search_caches()

    def create_session_state(self, session: ClientSession) -> None:
        engine_key = self._engine._engine_key()
        session.bind_engine_context(
            EngineTransactionContext(
                engine_key=engine_key,
                connected=self._engine._connection is not None,
                supports_transactions=True,
                transaction_active=False,
                metadata={
                    "path": self._engine._path,
                    "snapshot_version": self._engine._mvcc_version,
                },
            )
        )
        session.register_transaction_hooks(
            engine_key,
            start=self.start_session_transaction,
            commit=self.commit_session_transaction,
            abort=self.abort_session_transaction,
        )

    def sync_session_state(
        self,
        session: ClientSession,
        *,
        transaction_active: bool | None = None,
    ) -> None:
        state = session.get_engine_context(self._engine._engine_key())
        if state is None:
            return
        state.connected = self._engine._connection is not None
        if transaction_active is not None:
            state.transaction_active = transaction_active
        state.metadata["snapshot_version"] = self._engine._mvcc_version

    def start_session_transaction(self, session: ClientSession) -> None:
        with self._engine._lock:
            if self._engine._connection is None:
                msg = "SQLiteEngine must be connected before starting a transaction"
                raise InvalidOperation(msg)
            dedicated = self._engine._path != ":memory:"
            if session.session_id in self._transactions or (
                not dedicated and self._transactions
            ):
                msg = (
                    "SQLiteEngine already has an active transaction "
                    "bound to another session"
                )
                raise InvalidOperation(msg)
            conn = (
                self._engine._create_sqlite_connection()
                if dedicated else self._engine._connection
            )
            try:
                if dedicated:
                    conn.transaction_cache = SQLiteCacheState()
                    # Waiting for another writer while holding the engine lock
                    # would also prevent that owner's commit on this engine.
                    conn.execute("PRAGMA busy_timeout = 0")
                self._ensure_write_state_usable(conn)
                conn.execute("BEGIN")
                conn.transaction_created_namespaces = set()
            except BaseException:
                if dedicated:
                    conn.close()
                raise
            self._transactions[session.session_id] = _Transaction(
                session, conn, dedicated
            )
            self._engine._mvcc_version += 1
            self.sync_session_state(session, transaction_active=True)

    def defer_reader_purge(self, session, db_name, coll_name, now) -> bool:
        if session is None:
            return False
        txn = self._transactions.get(session.session_id)
        if txn is None or not txn.dedicated:
            return False
        key = (db_name, coll_name)
        txn.pending_expirations[key] = max(now, txn.pending_expirations.get(key, now))
        return True

    def _collect_pending_expirations(self, txn: _Transaction) -> None:
        if not txn.pending_expirations:
            return
        conn = txn.connection
        # The dedicated connection uses busy_timeout=0. A newer snapshot or
        # active writer defers maintenance to the next reader, never its commit.
        try:
            conn.execute("DELETE FROM ttl_index_entries WHERE 0")
        except sqlite3.OperationalError as error:
            if getattr(error, "sqlite_errorcode", 0) & 0xFF == sqlite3.SQLITE_BUSY:
                return
            raise
        with self.bind_connection(conn):
            for (db, coll), now in txn.pending_expirations.items():
                self._engine._purge_expired_documents_sync(
                    conn, db, coll, context=txn.session, now=now,
                )
        txn.pending_expirations.clear()

    def commit_session_transaction(self, session: ClientSession) -> None:
        with self._engine._lock:
            if self._engine._connection is None:
                msg = "SQLiteEngine is not connected"
                raise InvalidOperation(msg)
            context = session.get_engine_context(self._engine._engine_key())
            txn = self._transactions.get(session.session_id)
            if txn is None or txn.session is not session:
                # The physical commit may have succeeded before its reply was lost.
                if (
                    context is not None
                    and context.metadata.get("last_committed_transaction")
                    == session.transaction_number
                ):
                    return
                msg = "This session does not own the active SQLite transaction"
                raise InvalidOperation(msg)
            conn = txn.connection
            self._ensure_write_state_usable(conn)
            state = self._write_states.get(conn)
            if state is not None and state.frames:
                msg = "Cannot commit during an active SQLite write scope"
                raise InvalidOperation(msg)
            self._collect_pending_expirations(txn)
            conn.commit()
            if context is not None:
                context.metadata["last_committed_transaction"] = (
                    session.transaction_number
                )
            invalidate_main = txn.dedicated and conn.total_changes > 0
            self._finish_transaction(txn)
            if invalidate_main:
                with self.bind_connection(self._engine._connection):
                    self._clear_rollback_sensitive_caches()
            self._engine._mvcc_version += 1
            self.sync_session_state(session, transaction_active=False)

    def abort_session_transaction(self, session: ClientSession) -> None:
        with self._engine._lock:
            if self._engine._connection is None:
                return
            txn = self._transactions.get(session.session_id)
            if txn is None or txn.session is not session:
                return
            try:
                txn.connection.rollback()
            except sqlite3.Error:
                if txn.dedicated:
                    # SQLite closes a dedicated connection by rolling back its
                    # uncommitted transaction, even if explicit rollback failed.
                    self._finish_transaction(txn)
                    self.sync_session_state(session, transaction_active=False)
                raise
            if not txn.dedicated:
                self._clear_rollback_sensitive_caches()
            self._finish_transaction(txn)
            self.sync_session_state(session, transaction_active=False)

    def _finish_transaction(self, txn: _Transaction) -> None:
        txn.connection.transaction_created_namespaces = None
        self._write_states.pop(txn.connection, None)
        del self._transactions[txn.session.session_id]
        if txn.dedicated:
            try:
                txn.connection.close()
            finally:
                txn.finished.set_result(None)

    @contextmanager
    def bind_connection(self, conn: sqlite3.Connection):
        previous = getattr(self._engine._thread_local, "connection", None)
        self._engine._thread_local.connection = conn
        try:
            yield
        except sqlite3.OperationalError as exc:
            # Nested writes must unwind their savepoints before aborting the
            # owning transaction. Other connections have independent snapshots.
            code = getattr(exc, "sqlite_errorcode", 0)
            if previous is conn or code & 0xFF != sqlite3.SQLITE_BUSY:
                raise
            owner = next(
                (
                    txn.session for txn in self._transactions.values()
                    if txn.connection is conn
                ),
                None,
            )
            if owner is None:
                raise
            owner._abort_server_transaction()
            raise transaction_write_conflict() from exc
        finally:
            self._engine._thread_local.connection = previous

    def session_owns_transaction(self, context: ClientSession | None) -> bool:
        return (
            context is not None
            and context.in_transaction
            and context.session_id in self._transactions
            and self._transactions[context.session_id].session is context
        )

    def ensure_session_can_use_engine(self, context: ClientSession | None) -> None:
        if context is None:
            return
        if context.get_engine_context(self._engine._engine_key()) is None:
            msg = "This session was not created by this SQLiteEngine"
            raise InvalidOperation(msg)
        context._ensure_transaction_available()

    def _ensure_transaction_session_can_use_engine(
        self, context: ClientSession | None
    ) -> None:
        self.ensure_session_can_use_engine(context)
        if (
            context is not None
            and context.in_transaction
            and not self.session_owns_transaction(context)
        ):
            msg = "This session does not own the active SQLite transaction"
            raise InvalidOperation(msg)

    def require_connection(
        self, context: ClientSession | None = None
    ) -> sqlite3.Connection:
        thread_bound = getattr(self._engine._thread_local, "connection", None)
        if thread_bound is not None:
            self._ensure_transaction_session_can_use_engine(context)
            self._ensure_write_state_usable(thread_bound)
            return thread_bound
        if self._engine._connection is None:
            msg = "SQLiteEngine is not connected"
            raise RuntimeError(msg)
        self._ensure_transaction_session_can_use_engine(context)
        if self.session_owns_transaction(context):
            conn = self._transactions[context.session_id].connection
        elif self.primary_owner_id is not None:
            msg = "SQLiteEngine has an active transaction bound to another session"
            raise InvalidOperation(msg)
        else:
            conn = self._engine._connection
        self._ensure_write_state_usable(conn)
        return conn

    def connection_for_write(self, context: ClientSession | None) -> sqlite3.Connection:
        # Called under the engine lock, before loading candidates or metadata.
        # A normal writer must allow the owning session to acquire that same
        # lock for commit or abort while SQLite's writer slot is occupied.
        conn = self._engine._require_connection(context)
        if conn is not self._engine._connection or not self._transactions:
            return conn

        candidates = [
            txn for txn in self._transactions.values()
            if txn.dedicated and txn.attempted_write
        ]
        if not candidates or conn.in_transaction:
            return conn
        timeout_ms = conn.execute("PRAGMA busy_timeout").fetchone()[0]
        for txn in candidates:
            if txn.connection.total_changes:
                raise SQLiteWriterPendingError(txn.finished, timeout_ms)
        # A zero-row DML can own the WAL, whereas a matched BSON no-op can
        # remain a pure read. Test the writer slot from the idle primary
        # without promoting any session's snapshot or waiting under the lock.
        try:
            conn.execute("PRAGMA busy_timeout = 0")
            conn.execute("BEGIN IMMEDIATE")
        except sqlite3.OperationalError as error:
            if getattr(error, "sqlite_errorcode", 0) & 0xFF != sqlite3.SQLITE_BUSY:
                raise
            # The owner may also be an external connection.
            raise SQLiteWriterPendingError(None, timeout_ms) from error
        else:
            conn.rollback()
        finally:
            conn.execute(f"PRAGMA busy_timeout = {int(timeout_ms)}")
        return conn

    def begin_write(
        self, conn: sqlite3.Connection, context: ClientSession | None
    ) -> None:
        self._ensure_transaction_session_can_use_engine(context)
        self._ensure_write_state_usable(conn)
        if context is not None and self.session_owns_transaction(context):
            self._transactions[context.session_id].attempted_write = True
        savepoint_name = None
        if self.session_owns_transaction(context) or conn.in_transaction is True:
            savepoint_name = self._next_write_savepoint_name()
            conn.execute(f"SAVEPOINT {savepoint_name}")
        else:
            conn.execute("BEGIN IMMEDIATE")
        self._write_states.setdefault(conn, _WriteState()).frames.append(savepoint_name)

    def commit_write(
        self, conn: sqlite3.Connection, context: ClientSession | None
    ) -> None:
        self._ensure_transaction_session_can_use_engine(context)
        self._ensure_write_state_usable(conn)
        state = self._write_states.get(conn)
        savepoint_name = (
            state.frames[-1] if state is not None and state.frames else None
        )
        if savepoint_name is not None:
            conn.execute(f"RELEASE SAVEPOINT {savepoint_name}")
        elif not self.session_owns_transaction(context):
            conn.commit()
        if state is not None and state.frames:
            state.frames.pop()
        self._discard_finished_write_state(conn)

    def rollback_write(
        self, conn: sqlite3.Connection, context: ClientSession | None
    ) -> None:
        self._ensure_transaction_session_can_use_engine(context)
        state = self._write_states.setdefault(conn, _WriteState())
        # Consume only this scope's frame even if its cleanup fails. An outer
        # rollback must target its own boundary, never retry the failed child.
        savepoint_name = state.frames.pop() if state.frames else None
        try:
            if savepoint_name is not None:
                conn.execute(f"ROLLBACK TO SAVEPOINT {savepoint_name}")
                conn.execute(f"RELEASE SAVEPOINT {savepoint_name}")
            elif not self.session_owns_transaction(context):
                conn.rollback()
                state.rollback_required = False
        except BaseException:
            state.rollback_required = True
            raise
        finally:
            self._clear_rollback_sensitive_caches()
            self._discard_finished_write_state(conn)
