from __future__ import annotations

import asyncio
import json
import os
import threading
import time

from bisect import bisect_right
from contextlib import contextmanager
from copy import copy
from dataclasses import dataclass, field
from pathlib import Path
from typing import NamedTuple

from mongoeco.core.server_errors import ErrorScope, server_error
from mongoeco.errors import OperationFailure
from mongoeco.types import ChangeEventSnapshot, Document

from .journal import (
    JournalRevision,
    fsync_parent_directory,
    journal_event_entry,
    journal_payload,
    journal_writer_lock,
    snapshot_from_document,
    snapshot_from_log_entry,
)
from .models import (
    ChangeStreamBackendInfo,
    ChangeStreamHubState,
    build_hub_state_document,
)


_JOURNAL_POLL_SECONDS = 0.1
_HUB_CLOSED_MESSAGE = "change stream hub is closed"
_HISTORY_UNAVAILABLE_MESSAGE = "change stream history is no longer available"


class _CursorStart(NamedTuple):
    offset: int
    position: int
    checkpoint: int | None
    available_end: int
    resume_event: ChangeEventSnapshot | None


@dataclass(slots=True)
class _ChangeHistory:
    events: list[ChangeEventSnapshot] = field(default_factory=list)
    gaps: list[tuple[int, int]] = field(default_factory=list)
    base_offset: int = 0
    next_token: int = 1
    watchers: int = 0
    connected_clients: int = 0
    previously_connected: bool = False
    log_entries: int = 0
    log_bytes: int = 0
    journal_revision: JournalRevision | None = None
    log_repair_offset: int | None = None
    compactions: int = 0
    last_compaction: float | None = None
    publish_failure: Exception | None = None


class ChangeStreamHub:
    def __init__(
        self,
        *,
        max_retained_events: int | None = 10_000,
        journal_path: str | None = None,
        journal_fsync: bool = False,
        journal_max_log_bytes: int | None = 1_048_576,
    ) -> None:
        if (
            max_retained_events is not None
            and (
                not isinstance(max_retained_events, int)
                or isinstance(max_retained_events, bool)
                or max_retained_events <= 0
            )
        ):
            raise TypeError("max_retained_events must be a positive integer or None")
        if journal_path is not None and (not isinstance(journal_path, str) or not journal_path):
            raise TypeError("journal_path must be a non-empty string or None")
        if not isinstance(journal_fsync, bool):
            raise TypeError("journal_fsync must be a boolean")
        if (
            journal_max_log_bytes is not None
            and (
                not isinstance(journal_max_log_bytes, int)
                or isinstance(journal_max_log_bytes, bool)
                or journal_max_log_bytes <= 0
            )
        ):
            raise TypeError("journal_max_log_bytes must be a positive integer or None")
        self._condition = threading.Condition()
        self._async_waiters: set[
            tuple[asyncio.AbstractEventLoop, asyncio.Future[None]]
        ] = set()
        self._closed = False
        self._history = _ChangeHistory()
        self._watcher_count = 0
        self._max_retained_events = max_retained_events
        self._journal_path = journal_path
        self._journal_fsync = journal_fsync
        self._journal_max_log_bytes = journal_max_log_bytes
        self._journal_event_log_path = None if journal_path is None else f"{journal_path}.events"
        self._journal_degraded_path = None if journal_path is None else f"{journal_path}.degraded"
        self._refresh_journal_locked()

    @property
    def _change_consumer_owner(self) -> object:
        return self._history

    def _client_view(self):
        # The condition and history serialize publication for the option family.
        # Each client can close its own readers while sibling readers stay active.
        with self._condition:
            view = copy(self)
            view._closed = False
            view._watcher_count = 0
            return view

    def _client_connected(self) -> None:
        with self._condition:
            history = self._history
            if (
                history.previously_connected and not history.connected_clients
                and self._journal_path is None
            ):
                # A lazy option view may start after the last connected client
                # released a volatile engine and its commit sequence.
                history.events.clear()
                history.gaps.clear()
                history.base_offset = 0
                history.next_token = 1
                history.publish_failure = None
            history.previously_connected = True
            history.connected_clients += 1

    def _client_disconnected(self) -> None:
        with self._condition:
            self._history.connected_clients -= 1

    def _refresh_journal_locked(self) -> None:
        path = self._journal_path
        if path is None:
            return
        revision = JournalRevision.read(path)
        if revision == self._history.journal_revision:
            return
        if self._history.journal_revision is None and not any(revision):
            self._history.journal_revision = revision
            return
        with journal_writer_lock(path):
            self._sync_journal_locked(JournalRevision.read(path))

    def _sync_journal_locked(self, revision: JournalRevision) -> None:
        history = self._history
        previous = history.journal_revision
        if previous == revision:
            return
        # A foreign append only needs the new frames. A changed snapshot can
        # include a retention floor or a trailing gap even with an unchanged log.
        if (previous and revision.extends_log(previous)
            and history.log_repair_offset is None
        ):
            self._replay_journal_log(history.log_bytes)
        else:
            history.events = []
            history.gaps = []
            history.next_token = 1
            history.base_offset = history.log_entries = history.log_bytes = 0
            history.log_repair_offset = None
            self._load_journal()
            self._load_degraded_marker()
        history.journal_revision = revision

    @contextmanager
    def _journal_write(self):
        path = self._journal_path
        if path is None:
            yield
            return
        with journal_writer_lock(path):
            self._sync_journal_locked(JournalRevision.read(path))
            yield
            self._history.journal_revision = JournalRevision.read(path)

    def _restore_gaps_from_history(self) -> None:
        """Existing event coordinates retain holes without a journal migration."""
        expected = 1 if self._history.base_offset == 0 else None
        for event in self._history.events:
            if expected is not None:
                if event.token < expected:
                    message = "change stream journal could not be loaded"
                    raise server_error(message, code=9)
                self._record_gap_range_locked(expected, event.token - 1)
            expected = event.token + 1
        if expected is not None:
            if expected > self._history.next_token:
                message = "change stream journal could not be loaded"
                raise server_error(message, code=9)
            self._record_gap_range_locked(expected, self._history.next_token - 1)

    @property
    def backend_info(self) -> ChangeStreamBackendInfo:
        return ChangeStreamBackendInfo(
            implementation="local",
            distributed=False,
            persistent=self._journal_path is not None,
            resumable=True,
            resumable_across_client_restarts=self._journal_path is not None,
            resumable_across_processes=self._journal_path is not None,
            resumable_across_nodes=False,
            bounded_history=self._max_retained_events is not None,
            max_retained_events=self._max_retained_events,
            journal_enabled=self._journal_path is not None,
            journal_fsync=self._journal_fsync,
            journal_max_log_bytes=self._journal_max_log_bytes,
        )

    @property
    def journal_path(self) -> str | None:
        return self._journal_path

    @property
    def journal_fsync(self) -> bool:
        return self._journal_fsync

    @property
    def journal_max_log_bytes(self) -> int | None:
        return self._journal_max_log_bytes

    @property
    def state(self) -> ChangeStreamHubState:
        with self._condition:
            self._refresh_journal_locked()
            history = self._history
            return build_hub_state_document(
                retained_events=len(history.events),
                base_offset=history.base_offset,
                current_offset=self._end_offset_locked(),
                next_token=history.next_token,
                retained_start_token=self._retained_start_token_locked(),
                retained_end_token=history.events[-1].token if history.events else None,
                journal_enabled=self._journal_path is not None,
                journal_path=self._journal_path,
                journal_event_log_path=self._journal_event_log_path,
                journal_fsync=self._journal_fsync,
                journal_max_log_bytes=self._journal_max_log_bytes,
                journal_log_entries_since_compaction=history.log_entries,
                journal_log_bytes_since_compaction=history.log_bytes,
                journal_compaction_count=history.compactions,
                last_compaction_time_monotonic=history.last_compaction,
                degraded=history.publish_failure is not None,
                last_publish_error=(
                    None
                    if history.publish_failure is None
                    else str(history.publish_failure)
                ),
            )

    def compact_journal(self) -> None:
        with self._condition, self._journal_write():
            self._compact_locked()

    def current_offset(self) -> int:
        with self._condition:
            self._refresh_journal_locked()
            return self._end_offset_locked()

    def resolve_cursor_start(
        self, *, after: tuple[int, bool | None] | None = None,
        operation_time: int | None = None, start_after: bool = False,
        register: bool = False,
    ) -> _CursorStart:
        """Resolve offset/checkpoint and acquire the watcher under one guard."""
        with self._condition:
            history = self._history
            self._raise_if_closed_locked()
            self._raise_if_degraded_locked()
            anchor = None
            if after is not None:
                position, invalidate = after
                if invalidate is None:
                    anchor = next(
                        (event for event in history.events if event.token == position),
                        None,
                    )
                is_invalidate = invalidate is True or (
                    anchor is not None and anchor.operation_type == "invalidate"
                )
                if is_invalidate and not start_after:
                    message = (
                        "resumeAfter cannot use an invalidate event; use startAfter"
                    )
                    raise server_error(message, code=260)
                if position >= history.next_token:
                    message = (
                        "resume token is not available in local change stream history"
                    )
                    raise server_error(message, code=286)
                retained_start = self._retained_start_token_locked()
                if invalidate is False and retained_start is not None and (
                    position == retained_start - 1
                ):
                    self._raise_if_token_crosses_gap_locked(
                        position,
                        "resume token is no longer available "
                        "in retained change stream history",
                    )
                    offset = history.base_offset
                else:
                    offset = self.offset_after_token(position)
            elif operation_time is not None:
                offset = self.offset_at_or_after_cluster_time(operation_time)
                position = operation_time - 1
            else:
                offset, position = self._end_offset_locked(), history.next_token - 1
            checkpoint = (
                history.next_token - 1
                if offset == self._end_offset_locked() and position < history.next_token
                else None
            )
            if register:
                self.register_watcher()
            return _CursorStart(
                offset, position, checkpoint, self._end_offset_locked(), anchor,
            )

    def retained_event(self, offset: int) -> tuple[int, ChangeEventSnapshot | None]:
        """Read an available frame without waiting, with the usual retention guard."""
        with self._condition:
            self._raise_if_closed_locked()
            return self._event_at_offset_locked(offset) or (offset, None)

    def validate_cursor_advance(self, position: int, next_token: int) -> None:
        with self._condition:
            self._raise_if_closed_locked()
            self._raise_if_degraded_locked()
            self._raise_if_cursor_crosses_gap_locked(position, next_token)

    def cursor_checkpoint(self, offset: int, position: int) -> int | None:
        """An empty read cannot checkpoint over an event appended meanwhile."""
        with self._condition:
            self._raise_if_closed_locked()
            self._raise_if_degraded_locked()
            if offset < self._history.base_offset:
                message = "change stream history is no longer available"
                raise server_error(message, code=286)
            checkpoint = self._history.next_token - 1
            if offset != self._end_offset_locked() or checkpoint < position:
                return None
            self._raise_if_cursor_crosses_gap_locked(position, checkpoint)
            return checkpoint

    def _raise_if_cursor_crosses_gap_locked(
        self, position: int, next_token: int,
    ) -> None:
        index = bisect_right(self._history.gaps, (next_token + 1,)) - 1
        if index >= 0 and self._history.gaps[index][1] > position:
            message = "change stream history is unavailable across an omitted event"
            raise server_error(message, code=286, reason="change-stream-gap")

    def register_watcher(self) -> None:
        with self._condition:
            if self._closed:
                raise OperationFailure(_HUB_CLOSED_MESSAGE)
            self._watcher_count += 1
            self._history.watchers += 1

    def unregister_watcher(self) -> None:
        with self._condition:
            if self._watcher_count > 0:
                self._watcher_count -= 1
                self._history.watchers -= 1
            self._condition.notify_all()
            self._wake_async_waiters_locked()

    def wake_waiters(self) -> None:
        """Wake blocked readers so they can observe cursor lifecycle changes."""
        with self._condition:
            self._condition.notify_all()
            self._wake_async_waiters_locked()

    def close(self) -> None:
        """Stop accepting watchers and wake every pending stream read."""
        with self._condition:
            if self._closed:
                return
            self._closed = True
            self._history.watchers -= self._watcher_count
            self._watcher_count = 0
            self._condition.notify_all()
            self._wake_async_waiters_locked()

    @property
    def watcher_count(self) -> int:
        with self._condition:
            return self._watcher_count

    def should_publish_events(self) -> bool:
        with self._condition:
            return not self._closed and (
                self._journal_path is not None or self._history.watchers > 0
            )

    def mark_gap(self) -> None:
        with self._condition, self._journal_write():
            token = self._history.next_token
            self._record_gap_locked(token)
            self._history.next_token += 1
            self._persist_locked()
            self._condition.notify_all()
            self._wake_async_waiters_locked()

    def align_commit_sequence(self, next_sequence: int) -> None:
        if not isinstance(next_sequence, int) or isinstance(next_sequence, bool):
            raise TypeError('next_sequence must be an integer')
        if next_sequence < 1:
            raise ValueError('next_sequence must be positive')
        with self._condition, self._journal_write():
            if next_sequence <= self._history.next_token:
                return
            self._record_gap_range_locked(self._history.next_token, next_sequence - 1)
            self._history.next_token = next_sequence
            self._persist_locked()
            self._condition.notify_all()
            self._wake_async_waiters_locked()

    def publish_committed(
        self,
        sequence: int,
        payload: Document | None,
    ) -> None:
        if not isinstance(sequence, int) or isinstance(sequence, bool):
            raise TypeError('sequence must be an integer')
        if sequence < 1:
            raise ValueError('sequence must be positive')
        with self._condition, self._journal_write():
            self._raise_if_degraded_locked()
            if sequence < self._history.next_token:
                return
            if sequence > self._history.next_token:
                self._record_gap_range_locked(self._history.next_token, sequence - 1)
            if payload is None:
                self._record_gap_locked(sequence)
                self._history.next_token = sequence + 1
                self._persist_locked()
                self._condition.notify_all()
                self._wake_async_waiters_locked()
                return
            event = ChangeEventSnapshot(token=sequence, **payload)
            self._append_committed_event_locked(event)

    def _record_gap_locked(self, token: int) -> None:
        self._record_gap_range_locked(token, token)

    def _record_gap_range_locked(self, start: int, end: int) -> None:
        if start > end:
            return
        if self._history.gaps and self._history.gaps[-1][1] == start - 1:
            previous_start, _previous_end = self._history.gaps[-1]
            self._history.gaps[-1] = (previous_start, end)
        else:
            self._history.gaps.append((start, end))

    def _append_committed_event_locked(self, event: ChangeEventSnapshot) -> None:
        self._append_journal_event_locked(event)
        self._history.events.append(event)
        self._history.next_token = event.token + 1
        self._prune_locked()
        if (
            self._history.log_entries
            >= self._compaction_threshold()
            or (
                self._journal_max_log_bytes is not None
                and self._history.log_bytes
                >= self._journal_max_log_bytes
            )
        ):
            self._compact_locked()
        self._condition.notify_all()
        self._wake_async_waiters_locked()

    def mark_publish_failure(self, error: Exception) -> None:
        with self._condition, self._journal_write():
            if self._history.publish_failure is None:
                self._history.publish_failure = error
                self._persist_degraded_locked(error)
            self._condition.notify_all()
            self._wake_async_waiters_locked()

    def _raise_if_degraded_locked(self) -> None:
        if self._history.publish_failure is not None:
            raise OperationFailure(
                "change stream history is unavailable after an event publication failure"
            ) from self._history.publish_failure

    def offset_after_token(self, token: int) -> int:
        with self._condition:
            self._refresh_journal_locked()
            retained_start = self._retained_start_token_locked()
            if retained_start is not None and token < retained_start and self._history.base_offset > 0:
                raise OperationFailure("resume token is no longer available in retained change stream history")
            self._raise_if_token_crosses_gap_locked(
                token,
                "resume token is no longer available in retained change stream history",
            )
            for index, event in enumerate(self._history.events):
                if event.token > token:
                    return self._history.base_offset + index
            return self._end_offset_locked()

    def offset_at_or_after_cluster_time(self, cluster_time: int) -> int:
        with self._condition:
            self._refresh_journal_locked()
            retained_start = self._retained_start_token_locked()
            if retained_start is not None and cluster_time < retained_start and self._history.base_offset > 0:
                raise OperationFailure("start_at_operation_time is no longer available in retained change stream history")
            self._raise_if_token_crosses_gap_locked(
                cluster_time - 1,
                "start_at_operation_time is no longer available in retained change stream history",
            )
            for index, event in enumerate(self._history.events):
                if event.token >= cluster_time:
                    return self._history.base_offset + index
            return self._end_offset_locked()

    def publish(
        self,
        *,
        operation_type: str,
        db_name: str,
        coll_name: str,
        document_key: Document,
        full_document: Document | None = None,
        update_description: dict[str, object] | None = None,
        post_image_available: bool = False,
        to_namespace: dict | None = None,
    ) -> None:
        with self._condition, self._journal_write():
            self._raise_if_degraded_locked()
            event = ChangeEventSnapshot(
                token=self._history.next_token,
                operation_type=operation_type,
                db_name=db_name,
                coll_name=coll_name,
                document_key=document_key,
                full_document=full_document,
                update_description=update_description,
                post_image_available=post_image_available,
                to_namespace=to_namespace,
            )
            self._append_committed_event_locked(event)

    def wait_for_event(
        self,
        offset: int,
        *,
        timeout_seconds: float | None,
    ) -> tuple[int, ChangeEventSnapshot | None]:
        with self._condition:
            self._raise_if_closed_locked()
            self._raise_if_degraded_locked()
            if offset < self._history.base_offset:
                raise OperationFailure("change stream history is no longer available")
            if timeout_seconds is None:
                while self._end_offset_locked() <= offset:
                    self._condition.wait(
                        None if self._journal_path is None else _JOURNAL_POLL_SECONDS
                    )
                    self._raise_if_closed_locked()
                    self._raise_if_degraded_locked()
            else:
                deadline = time.monotonic() + timeout_seconds
                while self._end_offset_locked() <= offset:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        return offset, None
                    if self._journal_path is not None:
                        remaining = min(remaining, _JOURNAL_POLL_SECONDS)
                    self._condition.wait(remaining)
                    self._raise_if_closed_locked()
                    self._raise_if_degraded_locked()
            if offset < self._history.base_offset:
                raise OperationFailure("change stream history is no longer available")
            if self._end_offset_locked() <= offset:
                return offset, None
            return offset + 1, self._history.events[offset - self._history.base_offset]

    async def wait_for_event_async(
        self,
        offset: int,
        *,
        timeout_seconds: float | None,
        stop_event: threading.Event | None = None,
    ) -> tuple[int, ChangeEventSnapshot | None]:
        """Wait without occupying a worker thread and support explicit wakeup."""
        loop = asyncio.get_running_loop()
        waiter = loop.create_future()
        registration = (loop, waiter)
        with self._condition:
            if stop_event is not None and stop_event.is_set():
                return offset, None
            self._raise_if_closed_locked()
            immediate = self._event_at_offset_locked(offset)
            if immediate is not None or self._end_offset_locked() > offset:
                return immediate or (offset, None)
            self._async_waiters.add(registration)
        try:
            if self._journal_path is None:
                try:
                    await asyncio.wait_for(waiter, timeout_seconds)
                except TimeoutError:
                    return offset, None
            else:
                await self._wait_for_journal_update(
                    waiter, offset, timeout_seconds, stop_event
                )
        finally:
            with self._condition:
                self._async_waiters.discard(registration)
        with self._condition:
            if stop_event is not None and stop_event.is_set():
                return offset, None
            self._raise_if_closed_locked()
            return self._event_at_offset_locked(offset) or (offset, None)

    async def _wait_for_journal_update(
        self, waiter, offset, timeout_seconds, stop_event
    ):
        # A writer in another process cannot signal this loop's local waiter.
        clock = asyncio.get_running_loop().time
        deadline = None if timeout_seconds is None else clock() + timeout_seconds
        while not waiter.done():
            interval = _JOURNAL_POLL_SECONDS
            if deadline is not None:
                interval = min(interval, max(0.0, deadline - clock()))
            await asyncio.wait((waiter,), timeout=interval)
            with self._condition:
                if stop_event is not None and stop_event.is_set():
                    return
                self._raise_if_closed_locked()
                available = self._event_at_offset_locked(offset)
                if available is not None:
                    return
            if deadline is not None and clock() >= deadline:
                return

    def _event_at_offset_locked(
        self,
        offset: int,
    ) -> tuple[int, ChangeEventSnapshot | None] | None:
        self._raise_if_degraded_locked()
        if offset < self._history.base_offset:
            raise OperationFailure(_HISTORY_UNAVAILABLE_MESSAGE)
        if self._end_offset_locked() <= offset:
            return None
        return offset + 1, self._history.events[offset - self._history.base_offset]

    def _raise_if_closed_locked(self) -> None:
        if self._closed:
            raise OperationFailure(_HUB_CLOSED_MESSAGE)
        self._refresh_journal_locked()

    @staticmethod
    def _complete_async_waiter(waiter: asyncio.Future[None]) -> None:
        if not waiter.done():
            waiter.set_result(None)

    def _wake_async_waiters_locked(self) -> None:
        for loop, waiter in tuple(self._async_waiters):
            try:
                loop.call_soon_threadsafe(self._complete_async_waiter, waiter)
            except RuntimeError:
                self._async_waiters.discard((loop, waiter))

    def _end_offset_locked(self) -> int:
        return self._history.base_offset + len(self._history.events)

    def _retained_start_token_locked(self) -> int | None:
        if not self._history.events:
            return None
        return self._history.events[0].token

    def _raise_if_token_crosses_gap_locked(self, token: int, message: str) -> None:
        if self._history.gaps and token < self._history.gaps[-1][1]:
            raise OperationFailure(message)

    def _prune_locked(self) -> bool:
        if self._max_retained_events is None:
            return False
        excess = len(self._history.events) - self._max_retained_events
        if excess <= 0:
            return False
        del self._history.events[:excess]
        self._history.base_offset += excess
        retained_start = self._history.events[0].token
        self._history.gaps = [
            (start, end) for start, end in self._history.gaps if end >= retained_start
        ]
        return True

    def _persist_locked(self) -> None:
        if self._journal_path is None:
            return
        journal_dir = os.path.dirname(self._journal_path)
        if journal_dir:
            os.makedirs(journal_dir, exist_ok=True)
        payload = journal_payload(
            base_offset=self._history.base_offset,
            next_token=self._history.next_token,
            events=self._history.events,
        )
        temp_path = f"{self._journal_path}.tmp"
        with open(temp_path, "w", encoding="utf-8") as handle:
            handle.write(payload)
            if self._journal_fsync:
                handle.flush()
                os.fsync(handle.fileno())
        os.replace(temp_path, self._journal_path)
        if self._journal_fsync:
            fsync_parent_directory(self._journal_path)

    def _persist_degraded_locked(self, error: Exception) -> None:
        if self._journal_degraded_path is None:
            return
        journal_dir = os.path.dirname(self._journal_degraded_path)
        if journal_dir:
            os.makedirs(journal_dir, exist_ok=True)
        temp_path = f"{self._journal_degraded_path}.tmp"
        payload = json.dumps(
            {
                "version": 1,
                "error": str(error),
                "next_token": self._history.next_token,
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        with open(temp_path, "w", encoding="utf-8") as handle:
            handle.write(payload)
            if self._journal_fsync:
                handle.flush()
                os.fsync(handle.fileno())
        os.replace(temp_path, self._journal_degraded_path)
        if self._journal_fsync:
            fsync_parent_directory(self._journal_degraded_path)

    def _append_journal_event_locked(self, event: ChangeEventSnapshot) -> None:
        if self._journal_event_log_path is None:
            return
        journal_dir = os.path.dirname(self._journal_event_log_path)
        if journal_dir:
            os.makedirs(journal_dir, exist_ok=True)
        floor = self._history.base_offset
        if self._max_retained_events is not None:
            floor += max(0, len(self._history.events) + 1 - self._max_retained_events)
        payload = journal_event_entry(event, retained_base_offset=floor)
        repair_offset = self._history.log_repair_offset
        if repair_offset is not None:
            # Discard only a torn final entry. Preserve a checksum-valid entry
            # whose terminating newline was the only missing byte.
            with Path(self._journal_event_log_path).open("r+b") as log:
                log.truncate(repair_offset)
                if repair_offset:
                    log.seek(repair_offset - 1)
                    if log.read(1) != b"\n":
                        log.write(b"\n")
                self._history.log_bytes = log.seek(0, os.SEEK_END)
            self._history.log_repair_offset = None
        with open(self._journal_event_log_path, "a", encoding="utf-8") as handle:
            handle.write(payload)
            handle.write("\n")
            if self._journal_fsync:
                handle.flush()
                os.fsync(handle.fileno())
        if self._journal_fsync:
            fsync_parent_directory(self._journal_event_log_path)
        self._history.log_entries += 1
        self._history.log_bytes += len(payload.encode("utf-8")) + 1

    def _compaction_threshold(self) -> int:
        if self._max_retained_events is None:
            return 256
        return max(32, self._max_retained_events)

    def _compact_locked(self) -> None:
        if self._journal_path is None:
            return
        self._persist_locked()
        if self._journal_event_log_path is not None:
            try:
                os.remove(self._journal_event_log_path)
            except FileNotFoundError:
                pass
            else:
                if self._journal_fsync:
                    fsync_parent_directory(self._journal_event_log_path)
        self._history.log_entries = 0
        self._history.log_bytes = 0
        self._history.log_repair_offset = None
        self._history.compactions += 1
        self._history.last_compaction = time.monotonic()

    def _load_journal(self) -> None:
        if self._journal_path is not None and os.path.exists(self._journal_path):
            try:
                with open(self._journal_path, encoding="utf-8") as handle:
                    payload = json.load(handle)
            except Exception as exc:
                raise OperationFailure("change stream journal could not be loaded") from exc
            if not isinstance(payload, dict) or payload.get("version") != 1:
                raise OperationFailure("change stream journal could not be loaded")
            base_offset = payload.get("base_offset")
            next_token = payload.get("next_token")
            raw_events = payload.get("events")
            if (
                not isinstance(base_offset, int)
                or isinstance(base_offset, bool)
                or base_offset < 0
                or not isinstance(next_token, int)
                or isinstance(next_token, bool)
                or next_token < 1
                or not isinstance(raw_events, list)
            ):
                raise OperationFailure("change stream journal could not be loaded")
            self._history.events = [snapshot_from_document(item) for item in raw_events]
            self._history.base_offset = base_offset
            self._history.next_token = next_token
            self._prune_locked()
        self._restore_gaps_from_history()
        self._replay_journal_log()

    def _replay_journal_log(self, offset: int = 0) -> None:
        if self._journal_event_log_path is None:
            return
        path = Path(self._journal_event_log_path)
        try:
            with path.open("rb") as handle:
                handle.seek(offset)
                self._read_log_entries(handle)
        except FileNotFoundError:
            return
        except OSError as exc:
            message = "change stream journal could not be loaded"
            raise server_error(message, code=39, scope=ErrorScope.COMMAND) from exc

    def _read_log_entries(self, handle) -> None:
        retained_floor = self._history.base_offset
        entries = self._history.log_entries
        message = "change stream journal could not be loaded"
        for line in handle:
            if not line.strip():
                continue
            try:
                entry = json.loads(line)
            except (ValueError, UnicodeDecodeError) as exc:
                if line.endswith(b"\n"):
                    raise server_error(
                        message, code=301, scope=ErrorScope.COMMAND
                    ) from exc
                self._history.log_repair_offset = handle.tell() - len(line)
                break
            if not line.endswith(b"\n"):
                self._history.log_repair_offset = handle.tell()
            entries += 1
            try:
                event = snapshot_from_log_entry(entry)
                floor = entry["event"].get("retained_base_offset", 0)
                if type(floor) is not int or floor < 0:
                    raise ValueError(message)
            except Exception as exc:
                raise server_error(message, code=301, scope=ErrorScope.COMMAND) from exc
            if event.token < self._history.next_token:
                continue
            if floor > self._end_offset_locked():
                raise server_error(message, code=301, scope=ErrorScope.COMMAND)
            retained_floor = max(retained_floor, floor)
            self._record_gap_range_locked(self._history.next_token, event.token - 1)
            self._history.events.append(event)
            self._history.next_token = event.token + 1
        byte_count = handle.tell()
        del self._history.events[:retained_floor - self._history.base_offset]
        self._history.base_offset = retained_floor
        self._prune_locked()
        self._history.log_entries = entries
        self._history.log_bytes = byte_count

    def _load_degraded_marker(self) -> None:
        if self._journal_degraded_path is None or not os.path.exists(
            self._journal_degraded_path
        ):
            return
        try:
            with open(self._journal_degraded_path, encoding="utf-8") as handle:
                payload = json.load(handle)
            if not isinstance(payload, dict) or payload.get("version") != 1:
                raise ValueError("invalid degraded marker")
            error = payload.get("error")
            if not isinstance(error, str) or not error:
                raise ValueError("invalid degraded marker")
        except Exception as exc:
            raise OperationFailure(
                "change stream degraded marker could not be loaded"
            ) from exc
        self._history.publish_failure = OperationFailure(error)
