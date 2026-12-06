"""Pull-based aggregation transforms and ownership of externally sorted pages."""

from __future__ import annotations

from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING

from mongoeco.core.aggregation import apply_pipeline
from mongoeco.core.aggregation.extensions import (
    get_registered_aggregation_stage_registration,
)
from mongoeco.core.aggregation.planning import _require_sort


if TYPE_CHECKING:
    from mongoeco.types import Document


_NONEXPANDING_STREAM_STAGES = frozenset(
    {
        "$match",
        "$project",
        "$set",
        "$addFields",
        "$unset",
        "$replaceRoot",
        "$replaceWith",
        "$lookup",
        "$graphLookup",
    }
)


def first_expanding_stage(pipeline):
    return next(
        (
            index
            for index, stage in enumerate(pipeline)
            if next(iter(stage)) not in _NONEXPANDING_STREAM_STAGES
            or get_registered_aggregation_stage_registration(next(iter(stage)))
            is not None
        ),
        None,
    )


@dataclass(slots=True)
class _RemainingWindow:
    skip: int
    limit: int | None

    @property
    def open(self) -> bool:
        return self.limit != 0

    def apply(self, documents: list[Document]) -> list[Document]:
        if self.skip:
            if len(documents) <= self.skip:
                self.skip -= len(documents)
                return []
            documents = documents[self.skip :]
            self.skip = 0
        if self.limit is not None:
            documents = documents[: self.limit]
            self.limit -= len(documents)
        return documents


class _CursorPageSource:
    """Own a cursor iterator and expose one finite pull operation at a time."""

    def __init__(self, cursor) -> None:
        self._cursor = cursor
        iterator_factory = getattr(cursor, "__aiter__", None)
        self._iterator = iterator_factory() if callable(iterator_factory) else None
        self._pull_chunk = getattr(self._iterator, "pull_chunk", None)
        self._materialized: list[Document] | None = None
        self._offset = 0
        self.blocking_sort = False

    async def prepare(self) -> None:
        classify = getattr(self._cursor, "_sort_uses_index", None)
        if callable(classify) and getattr(self._cursor, "_sort", None):
            self.blocking_sort = not await classify(self._cursor._base_operation())
        if not callable(self._pull_chunk):
            self._materialized = list(await self._cursor.to_list())

    async def pull(self, maximum: int) -> list[Document]:
        if callable(self._pull_chunk):
            page = list(await self._pull_chunk(maximum))
            self._offset += len(page)
            return page
        materialized = self._materialized or []
        page = materialized[self._offset : self._offset + maximum]
        self._offset += len(page)
        return page

    @property
    def bound_reached(self):
        if getattr(self._cursor, "_defer_bounded_sort_eof", False):
            return False
        limit = getattr(self._cursor, "_limit", None)
        reached = getattr(self._cursor, "_bounded_source_reached", None)
        return (limit is not None and self._offset >= limit) or (
            callable(reached) and reached(self._offset)
        )

    async def aclose(self) -> None:
        close_cursor = getattr(self._cursor, "close", None)
        if callable(close_cursor):
            await close_cursor()
            return
        close_iterator = getattr(self._iterator, "aclose", None)
        if callable(close_iterator):
            await close_iterator()


class AggregationResponseRows:
    def __init__(self):
        self.source_eof = False

    def transform(  # noqa: PLR0913 - demand and source completion are separate facts
        self,
        documents,
        pipeline,
        window,
        *,
        runtime_options,
        source_bound_reached=False,
        reports_window_eof=None,
        source_count=None,
    ):
        """Schedule a streamable suffix within the response's document-count demand.

        An expanding stage may produce a whole array from one source row. Its
        downstream stages run on demand too, rather than evaluating the rest of
        that array before the first response can be returned.
        """
        if reports_window_eof is None:
            reports_window_eof = runtime_options["dialect"].behavior_flag(
                "aggregate_window_reports_eof", default=False
            )
        read_count = 0
        pending = [(iter(documents), pipeline)]
        while pending and window.open:
            source, current = pending[-1]
            try:
                document = next(source)
            except StopIteration:
                pending.pop()
                continue
            page = [document]
            if len(pending) == 1:
                read_count += 1
            expanding = first_expanding_stage(current)
            prefix = current if expanding is None else current[: expanding + 1]
            transformed = (
                apply_pipeline(page, prefix, **runtime_options) if prefix else page
            )
            if expanding is not None:
                pending.append((iter(transformed), current[expanding + 1 :]))
            else:
                output = window.apply(transformed)
                for index, document in enumerate(output):
                    if index == len(output) - 1 and (
                        (not window.open and reports_window_eof)
                        or (not pipeline and source_bound_reached)
                        or (source_count is not None and read_count >= source_count)
                    ):
                        self.source_eof = True
                    yield document


@asynccontextmanager
async def sorted_page_output(cursor, plan, input_window, *, page_size, runtime_options):
    """Own the input cursor, sorted runs and output iterator until consumption ends."""
    spill_policy = runtime_options["spill_policy"]
    spool = spill_policy.open_sort_spool(
        _require_sort(plan.sort_spec),
        dialect=runtime_options["dialect"],
        collation=runtime_options["collation"],
        deadline=runtime_options["deadline"],
    )
    sorted_documents = None
    try:
        if cursor is not None:
            source = _CursorPageSource(cursor)
            try:
                await source.prepare()
                while input_window.open:
                    page = await source.pull(page_size)
                    if not page:
                        break
                    spool.add(
                        input_window.apply(
                            apply_pipeline(page, plan.prefix, **runtime_options)
                        )
                    )
            finally:
                await source.aclose()
        sorted_documents = spool.finish()
        yield sorted_documents
    finally:
        try:
            close_output = getattr(sorted_documents, "close", None)
            if callable(close_output):
                close_output()
        finally:
            spool.close()
