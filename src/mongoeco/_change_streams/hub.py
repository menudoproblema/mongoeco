from __future__ import annotations

import asyncio
import json
import os
import threading
import time

from bisect import bisect_right
from pathlib import Path
from typing import NamedTuple

from mongoeco.core.server_errors import server_error
from mongoeco.errors import OperationFailure
from mongoeco.types import ChangeEventSnapshot, Document

from .journal import (
    fsync_parent_directory,
    journal_event_entry,
    journal_payload,
    snapshot_from_document,
    snapshot_from_log_entry,
)
from .models import (
    ChangeStreamBackendInfo,
    ChangeStreamHubState,
    build_hub_state_document,
)


_HUB_CLOSED_MESSAGE = "change stream hub is closed"
_HISTORY_UNAVAILABLE_MESSAGE = "change stream history is no longer available"


class _CursorStart(NamedTuple):
    offset: int
    position: int
    checkpoint: int | None
    available_end: int
    resume_event: ChangeEventSnapshot | None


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
        self._events: list[ChangeEventSnapshot] = []
        self._gaps: list[tuple[int, int]] = []
        self._base_offset = 0
        self._next_token = 1
        self._watcher_count = 0
        self._max_retained_events = max_retained_events
        self._journal_path = journal_path
        self._journal_fsync = journal_fsync
        self._journal_max_log_bytes = journal_max_log_bytes
        self._journal_event_log_path = None if journal_path is None else f"{journal_path}.events"
        self._journal_degraded_path = None if journal_path is None else f"{journal_path}.degraded"
        self._journal_log_entries_since_compaction = 0
        self._journal_log_bytes_since_compaction = 0
        self._journal_compaction_count = 0
        self._last_compaction_time_monotonic: float | None = None
        self._publish_failure: Exception | None = None
        self._load_journal()
        self._restore_gaps_from_history()
        self._load_degraded_marker()

    def _restore_gaps_from_history(self) -> None:
        """Existing event coordinates retain holes without a journal migration."""
        expected = 1 if self._base_offset == 0 else None
        for event in self._events:
            if expected is not None:
                if event.token < expected:
                    message = "change stream journal could not be loaded"
                    raise server_error(message, code=9)
                self._record_gap_range_locked(expected, event.token - 1)
            expected = event.token + 1
        if expected is not None:
            if expected > self._next_token:
                message = "change stream journal could not be loaded"
                raise server_error(message, code=9)
            self._record_gap_range_locked(expected, self._next_token - 1)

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
            return build_hub_state_document(
                retained_events=len(self._events),
                base_offset=self._base_offset,
                current_offset=self._end_offset_locked(),
                next_token=self._next_token,
                retained_start_token=self._retained_start_token_locked(),
                retained_end_token=None if not self._events else self._events[-1].token,
                journal_enabled=self._journal_path is not None,
                journal_path=self._journal_path,
                journal_event_log_path=self._journal_event_log_path,
                journal_fsync=self._journal_fsync,
                journal_max_log_bytes=self._journal_max_log_bytes,
                journal_log_entries_since_compaction=self._journal_log_entries_since_compaction,
                journal_log_bytes_since_compaction=self._journal_log_bytes_since_compaction,
                journal_compaction_count=self._journal_compaction_count,
                last_compaction_time_monotonic=self._last_compaction_time_monotonic,
                degraded=self._publish_failure is not None,
                last_publish_error=(
                    None
                    if self._publish_failure is None
                    else str(self._publish_failure)
                ),
            )

    def compact_journal(self) -> None:
        with self._condition:
            self._compact_locked()

    def current_offset(self) -> int:
        with self._condition:
            return self._end_offset_locked()

    def resolve_cursor_start(
        self, *, after: tuple[int, bool | None] | None = None,
        operation_time: int | None = None, start_after: bool = False,
        register: bool = False,
    ) -> _CursorStart:
        """Resolve offset/checkpoint and acquire the watcher under one guard."""
        with self._condition:
            self._raise_if_closed_locked()
            self._raise_if_degraded_locked()
            anchor = None
            if after is not None:
                position, invalidate = after
                if invalidate is None:
                    anchor = next(
                        (event for event in self._events if event.token == position),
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
                if position >= self._next_token:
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
                    offset = self._base_offset
                else:
                    offset = self.offset_after_token(position)
            elif operation_time is not None:
                offset = self.offset_at_or_after_cluster_time(operation_time)
                position = operation_time - 1
            else:
                offset, position = self._end_offset_locked(), self._next_token - 1
            checkpoint = (
                self._next_token - 1
                if offset == self._end_offset_locked() and position < self._next_token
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
            if offset < self._base_offset:
                message = "change stream history is no longer available"
                raise server_error(message, code=286)
            if offset != self._end_offset_locked() or self._next_token - 1 < position:
                return None
            checkpoint = self._next_token - 1
            self._raise_if_cursor_crosses_gap_locked(position, checkpoint)
            return checkpoint

    def _raise_if_cursor_crosses_gap_locked(
        self, position: int, next_token: int,
    ) -> None:
        index = bisect_right(self._gaps, (next_token + 1,)) - 1
        if index >= 0 and self._gaps[index][1] > position:
            message = "change stream history is unavailable across an omitted event"
            raise server_error(message, code=286, reason="change-stream-gap")

    def register_watcher(self) -> None:
        with self._condition:
            if self._closed:
                raise OperationFailure(_HUB_CLOSED_MESSAGE)
            self._watcher_count += 1

    def unregister_watcher(self) -> None:
        with self._condition:
            if self._watcher_count > 0:
                self._watcher_count -= 1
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
                self._journal_path is not None or self._watcher_count > 0
            )

    def mark_gap(self) -> None:
        with self._condition:
            token = self._next_token
            self._record_gap_locked(token)
            self._next_token += 1
            self._persist_locked()
            self._condition.notify_all()
            self._wake_async_waiters_locked()

    def align_commit_sequence(self, next_sequence: int) -> None:
        if not isinstance(next_sequence, int) or isinstance(next_sequence, bool):
            raise TypeError('next_sequence must be an integer')
        if next_sequence < 1:
            raise ValueError('next_sequence must be positive')
        with self._condition:
            if next_sequence <= self._next_token:
                return
            self._record_gap_range_locked(self._next_token, next_sequence - 1)
            self._next_token = next_sequence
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
        with self._condition:
            self._raise_if_degraded_locked()
            if sequence < self._next_token:
                return
            if sequence > self._next_token:
                self._record_gap_range_locked(self._next_token, sequence - 1)
            if payload is None:
                self._record_gap_locked(sequence)
                self._next_token = sequence + 1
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
        if self._gaps and self._gaps[-1][1] == start - 1:
            previous_start, _previous_end = self._gaps[-1]
            self._gaps[-1] = (previous_start, end)
        else:
            self._gaps.append((start, end))

    def _append_committed_event_locked(self, event: ChangeEventSnapshot) -> None:
        self._append_journal_event_locked(event)
        self._events.append(event)
        self._next_token = event.token + 1
        self._prune_locked()
        if (
            self._journal_log_entries_since_compaction
            >= self._compaction_threshold()
            or (
                self._journal_max_log_bytes is not None
                and self._journal_log_bytes_since_compaction
                >= self._journal_max_log_bytes
            )
        ):
            self._compact_locked()
        self._condition.notify_all()
        self._wake_async_waiters_locked()

    def mark_publish_failure(self, error: Exception) -> None:
        with self._condition:
            if self._publish_failure is None:
                self._publish_failure = error
                self._persist_degraded_locked(error)
            self._condition.notify_all()
            self._wake_async_waiters_locked()

    def _raise_if_degraded_locked(self) -> None:
        if self._publish_failure is not None:
            raise OperationFailure(
                "change stream history is unavailable after an event publication failure"
            ) from self._publish_failure

    def offset_after_token(self, token: int) -> int:
        with self._condition:
            retained_start = self._retained_start_token_locked()
            if retained_start is not None and token < retained_start and self._base_offset > 0:
                raise OperationFailure("resume token is no longer available in retained change stream history")
            self._raise_if_token_crosses_gap_locked(
                token,
                "resume token is no longer available in retained change stream history",
            )
            for index, event in enumerate(self._events):
                if event.token > token:
                    return self._base_offset + index
            return self._end_offset_locked()

    def offset_at_or_after_cluster_time(self, cluster_time: int) -> int:
        with self._condition:
            retained_start = self._retained_start_token_locked()
            if retained_start is not None and cluster_time < retained_start and self._base_offset > 0:
                raise OperationFailure("start_at_operation_time is no longer available in retained change stream history")
            self._raise_if_token_crosses_gap_locked(
                cluster_time - 1,
                "start_at_operation_time is no longer available in retained change stream history",
            )
            for index, event in enumerate(self._events):
                if event.token >= cluster_time:
                    return self._base_offset + index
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
        with self._condition:
            self._raise_if_degraded_locked()
            event = ChangeEventSnapshot(
                token=self._next_token,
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
            if offset < self._base_offset:
                raise OperationFailure("change stream history is no longer available")
            if timeout_seconds is None:
                while self._end_offset_locked() <= offset:
                    self._condition.wait()
                    self._raise_if_closed_locked()
                    self._raise_if_degraded_locked()
            else:
                deadline = time.monotonic() + timeout_seconds
                while self._end_offset_locked() <= offset:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        return offset, None
                    self._condition.wait(remaining)
                    self._raise_if_closed_locked()
                    self._raise_if_degraded_locked()
            if offset < self._base_offset:
                raise OperationFailure("change stream history is no longer available")
            if self._end_offset_locked() <= offset:
                return offset, None
            return offset + 1, self._events[offset - self._base_offset]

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
            if timeout_seconds is None:
                await waiter
            else:
                try:
                    await asyncio.wait_for(waiter, timeout_seconds)
                except TimeoutError:
                    return offset, None
        finally:
            with self._condition:
                self._async_waiters.discard(registration)
        with self._condition:
            if stop_event is not None and stop_event.is_set():
                return offset, None
            self._raise_if_closed_locked()
            return self._event_at_offset_locked(offset) or (offset, None)

    def _event_at_offset_locked(
        self,
        offset: int,
    ) -> tuple[int, ChangeEventSnapshot | None] | None:
        self._raise_if_degraded_locked()
        if offset < self._base_offset:
            raise OperationFailure(_HISTORY_UNAVAILABLE_MESSAGE)
        if self._end_offset_locked() <= offset:
            return None
        return offset + 1, self._events[offset - self._base_offset]

    def _raise_if_closed_locked(self) -> None:
        if self._closed:
            raise OperationFailure(_HUB_CLOSED_MESSAGE)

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
        return self._base_offset + len(self._events)

    def _retained_start_token_locked(self) -> int | None:
        if not self._events:
            return None
        return self._events[0].token

    def _raise_if_token_crosses_gap_locked(self, token: int, message: str) -> None:
        if self._gaps and token < self._gaps[-1][1]:
            raise OperationFailure(message)

    def _prune_locked(self) -> bool:
        if self._max_retained_events is None:
            return False
        excess = len(self._events) - self._max_retained_events
        if excess <= 0:
            return False
        del self._events[:excess]
        self._base_offset += excess
        retained_start = self._events[0].token
        self._gaps = [
            (start, end) for start, end in self._gaps if end >= retained_start
        ]
        return True

    def _persist_locked(self) -> None:
        if self._journal_path is None:
            return
        journal_dir = os.path.dirname(self._journal_path)
        if journal_dir:
            os.makedirs(journal_dir, exist_ok=True)
        payload = journal_payload(
            base_offset=self._base_offset,
            next_token=self._next_token,
            events=self._events,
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
                "next_token": self._next_token,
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
        floor = self._base_offset
        if self._max_retained_events is not None:
            floor += max(0, len(self._events) + 1 - self._max_retained_events)
        payload = journal_event_entry(event, retained_base_offset=floor)
        with open(self._journal_event_log_path, "a", encoding="utf-8") as handle:
            handle.write(payload)
            handle.write("\n")
            if self._journal_fsync:
                handle.flush()
                os.fsync(handle.fileno())
        if self._journal_fsync:
            fsync_parent_directory(self._journal_event_log_path)
        self._journal_log_entries_since_compaction += 1
        self._journal_log_bytes_since_compaction += len(payload.encode("utf-8")) + 1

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
        self._journal_log_entries_since_compaction = 0
        self._journal_log_bytes_since_compaction = 0
        self._journal_compaction_count += 1
        self._last_compaction_time_monotonic = time.monotonic()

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
            self._events = [snapshot_from_document(item) for item in raw_events]
            self._base_offset = base_offset
            self._next_token = next_token
            self._prune_locked()
        self._replay_journal_log()

    def _replay_journal_log(self) -> None:
        if self._journal_event_log_path is None:
            return
        path = Path(self._journal_event_log_path)
        try:
            with path.open("rb") as handle:
                self._read_log_entries(handle)
        except FileNotFoundError:
            return
        except OSError as exc:
            message = "change stream journal could not be loaded"
            raise OperationFailure(message) from exc

    def _read_log_entries(self, handle) -> None:
        retained_floor = self._base_offset
        entries = 0
        message = "change stream journal could not be loaded"
        for line in handle:
            if not line.strip():
                continue
            entries += 1
            try:
                entry = json.loads(line)
                event = snapshot_from_log_entry(entry)
                floor = entry["event"].get("retained_base_offset", 0)
                if type(floor) is not int or floor < 0:
                    raise ValueError(message)
            except Exception as exc:
                if not line.endswith(b"\n"):
                    break
                raise OperationFailure(message) from exc
            if event.token < self._next_token:
                continue
            if floor > self._end_offset_locked():
                raise OperationFailure(message)
            retained_floor = max(retained_floor, floor)
            self._events.append(event)
            self._next_token = event.token + 1
        byte_count = handle.tell()
        del self._events[:retained_floor - self._base_offset]
        self._base_offset = retained_floor
        self._prune_locked()
        self._journal_log_entries_since_compaction = entries
        self._journal_log_bytes_since_compaction = byte_count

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
        self._publish_failure = OperationFailure(error)
