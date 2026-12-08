import sys
import time

from collections import deque
from collections.abc import AsyncIterable, Callable, Mapping
from copy import deepcopy
from dataclasses import replace
from typing import TYPE_CHECKING, cast

from mongoeco.api._async._response import ResponseBatchReader
from mongoeco.api.argument_validation import (
    HintSpec,
    normalize_cursor_limit,
    normalize_sort_spec as _normalize_sort_spec,
    sort_document,
    validate_batch_size as _validate_batch_size,
    validate_hint_spec as _validate_hint_spec,
    validate_max_time_ms as _validate_max_time_ms,
)
from mongoeco.api.bson_input import encode_operation_bson
from mongoeco.api.operations import FindOperation
from mongoeco.compat import MONGODB_DIALECT_70
from mongoeco.core.error_documents import error_message
from mongoeco.core.expression_context import ExpressionExecutionContext
from mongoeco.core.operation_context import (
    OperationContext,
    resolve_operation_session,
)
from mongoeco.core.projections import _ProjectionExecutor
from mongoeco.core.query_plan import QueryNode
from mongoeco.core.runtime_metadata import (
    _RuntimeReadDocument,
    ensure_runtime_state,
    runtime_read_document,
)
from mongoeco.core.server_errors import response_operation_error
from mongoeco.engines.adapter import EngineSpiAdapter
from mongoeco.engines.semantic_core import (
    EngineFindSemantics,
    find_has_primary_key_order,
)
from mongoeco.engines.virtual_indexes import query_can_use_index_order
from mongoeco.errors import InvalidOperation, OperationFailure
from mongoeco.session import ClientSession
from mongoeco.session_guards import transaction_statement
from mongoeco.types import (
    CollationDocument,
    Document,
    Filter,
    PlanningMode,
    Projection,
    QueryPlanExplanation,
    SortSpec,
)
from mongoeco._async_lifecycle import finish_cleanup


if TYPE_CHECKING:
    from typing import Protocol

    class _ReadSourceFactory(Protocol):
        def __call__(
            self, operation: FindOperation, *, session: ClientSession | None
        ) -> AsyncIterable[Document]: ...


_DEFAULT_LOCAL_PREFETCH_SIZE = 101


def _engine_spi(collection) -> EngineSpiAdapter:
    adapter = getattr(collection, "_validated_engine_spi", None)
    return adapter if adapter is not None else EngineSpiAdapter(collection._engine)


def _serialize_explanation(result: object) -> dict[str, object]:
    to_document = getattr(result, "to_document", None)
    if callable(to_document):
        return to_document()
    if isinstance(result, dict):
        return result
    raise TypeError(f"Unsupported explain result type: {type(result)!r}")


def _find_explain_cxp_projection(filter_spec: Filter) -> dict[str, object]:
    from mongoeco.cxp.exchange import (  # noqa: PLC0415
        build_mongodb_exchange_explain_projection,
    )

    metadata: dict[str, object] | None = None
    if isinstance(filter_spec, dict) and "$text" in filter_spec:
        metadata = {"nonCanonicalFeature": "classicText"}
    return build_mongodb_exchange_explain_projection(
        capability="read",
        metadata=metadata,
    )


def _operation_issue_message(operation) -> str:
    mode = getattr(getattr(operation, "planning_mode", None), "value", None)
    prefix = "operation has deferred planning issues"
    if isinstance(mode, str) and mode:
        prefix = f"{prefix} ({mode})"
    issues = getattr(operation, "planning_issues", ())
    details: list[str] = []
    for issue in issues:
        scope = getattr(issue, "scope", None)
        message = getattr(issue, "message", None)
        if isinstance(scope, str) and scope:
            details.append(f"{scope}: {message}")
        else:
            details.append(str(message))
    if not details:
        return prefix
    return f"{prefix}: {', '.join(details)}"


def _ensure_operation_executable(collection, operation) -> None:
    checker = getattr(collection, "_ensure_operation_executable", None)
    if callable(checker):
        checker(operation)
        return
    if getattr(operation, "planning_issues", ()):
        raise OperationFailure(_operation_issue_message(operation))


class _AsyncCursorIterator:
    def __init__(
        self,
        cursor: "AsyncCursor",
        *,
        batch_size: int | None,
        enforce_ownership: bool,
        source_factory: Callable[[], AsyncIterable[Document]] | None = None,
    ):
        self._cursor = cursor
        self._batch_size = batch_size
        self._enforce_ownership = enforce_ownership
        self._buffer = deque()
        self._closed = False
        # Source offsets count BSON documents; the client query limit counts
        # the decoder's batch length, which may describe different cardinality.
        self._position = 0
        self._retrieved = 0
        self._source = None
        self._source_owner = None
        self._source_factory = source_factory
        self._response_reader = ResponseBatchReader(dialect=cursor._current_dialect())
        self._initial_response = True

    def __aiter__(self):
        return self

    async def _open_source(self) -> None:
        if self._source_factory is None:
            return
        await self._cursor._resolve_operation_collation()
        self._source_owner = self._source_factory()
        self._source_factory = None
        self._source = aiter(self._source_owner)

    async def _release_source(self) -> None:
        self._retire_owned_source()
        await self._cursor._close_retired_sources()

    def _retire_owned_source(self) -> None:
        self._cursor._retire_source(self._source_owner)
        self._cursor._retire_source(self._source)
        self._source = self._source_owner = self._source_factory = None

    async def _close_after_failure(self) -> None:
        failure = sys.exception()
        try:
            await finish_cleanup(self.close())
        except BaseException as cleanup_error:
            if failure is None:
                raise
            failure.add_note(
                f"cursor cleanup failed: {type(cleanup_error).__name__}: "
                f"{cleanup_error}"
            )
            for note in getattr(cleanup_error, "__notes__", ()):
                failure.add_note(note)

    async def __anext__(self) -> Document:
        if self._closed:
            raise StopAsyncIteration
        await self._cursor._close_retired_sources()
        if self._enforce_ownership and self._cursor._active_async_iterable is not self:
            self._closed = True
            raise StopAsyncIteration
        if not self._buffer:
            if self._cursor._exhausted:
                await self.close()
                raise StopAsyncIteration
            await self._fill_buffer()
        if not self._buffer:
            if self._cursor._exhausted:
                await self.close()
            raise StopAsyncIteration
        return self._buffer.popleft()

    async def pull_chunk(self, max_items: int) -> list[Document]:
        if self._closed or max_items <= 0:
            return []
        await self._cursor._close_retired_sources()
        if self._enforce_ownership and self._cursor._active_async_iterable is not self:
            self._closed = True
            return []

        items: list[Document] = []
        while len(items) < max_items:
            if self._buffer:
                count = min(len(self._buffer), max_items - len(items))
                items.extend(self._buffer.popleft() for _ in range(count))
                continue
            if self._source is not None or self._source_factory is not None:
                try:
                    with transaction_statement(
                        self._cursor._collection._engine, self._cursor._session
                    ):
                        await self._open_source()
                        try:
                            document = await self._response_reader.next_document(
                                self._source.__anext__
                            )
                        except StopAsyncIteration:
                            self._cursor._exhausted = True
                            await self._release_source()
                            if not items:
                                await self.close()
                            break
                    if self._cursor._apply_codec_options:
                        document = self._cursor._materialize_document(document)
                    items.append(document)
                    continue
                except BaseException as error:
                    self._cursor._exhausted = True
                    await self._close_after_failure()
                    self._cursor._raise_expression_diagnostic(error)
                    raise
            if not self._buffer:
                if self._cursor._exhausted:
                    await self.close()
                    break
                maximum = self._batch_size or (
                    _DEFAULT_LOCAL_PREFETCH_SIZE if self._initial_response else None
                )
                self._buffer.extend(await self._read_response(maximum))
            if not self._buffer:
                await self.close()
                break
        return items

    async def _fetch_response(self, maximum, *, initial=None):
        if initial is None:
            initial = self._initial_response
        self._initial_response = False
        if maximum == 0:
            return []
        try:
            with transaction_statement(
                self._cursor._collection._engine, self._cursor._session
            ):
                if self._source is not None or self._source_factory is not None:
                    await self._open_source()

                    async def pull(_remaining):
                        try:
                            return await self._source.__anext__()
                        except StopAsyncIteration:
                            self._cursor._exhausted = True
                            await self._release_source()
                            raise

                    raw = await self._response_reader.read(
                        pull, maximum, initial=initial
                    )
                    if (
                        self._cursor._limit is not None
                        and self._position + len(raw) >= self._cursor._limit
                        and not self._cursor._defer_bounded_sort_eof
                    ):
                        self._cursor._exhausted = True
                else:
                    raw = await self._cursor._fetch_raw_batch(
                        self._position, maximum, initial=initial
                    )
            page, count = self._cursor._materialize_response(raw, initial=initial)
            self._retrieved += count
            if (
                self._cursor._bounded_source_reached(self._position + len(raw))
                and self._response_reader._pending is None
            ):
                self._cursor._exhausted = True
        except BaseException as error:
            self._cursor._exhausted = True
            await self._close_after_failure()
            self._cursor._raise_expression_diagnostic(error, initial=initial)
            raise
        self._position += len(raw)
        if initial and self._cursor._single_batch:
            self._cursor._exhausted = True
            await self._close_source()
        return page

    async def _read_response(self, maximum, *, initial=None):
        await self._cursor._close_retired_sources()
        if self._buffer:
            page = list(self._buffer)
            self._buffer.clear()
            return page
        if self._closed or self._cursor._exhausted:
            return []
        return await self._fetch_response(maximum, initial=initial)

    async def _read_driver_response(self, maximum=None):
        initial = self._initial_response
        if maximum is None:
            maximum = self._batch_size or (
                _DEFAULT_LOCAL_PREFETCH_SIZE if initial else None
            )
        limit = self._cursor._limit
        if (
            initial and not self._cursor._single_batch
            and self._batch_size is not None and limit == self._batch_size
        ):
            maximum = self._batch_size + 1
        elif not initial and limit is not None:
            remaining = limit - self._retrieved
            if remaining <= 0:
                self._cursor._exhausted = True
                await self._close_source()
                return []
            maximum = remaining if maximum is None else min(maximum, remaining)
        page = await self._read_response(maximum)
        if limit is not None and self._retrieved >= limit:
            self._cursor._exhausted = True
            await self._close_source()
        return page

    async def _fill_buffer(self) -> None:
        self._buffer.extend(await self._read_driver_response())

    async def close(self) -> None:
        if self._closed:
            return
        await self._close_source()
        if self._cursor._active_async_iterable is self:
            self._cursor._active_async_iterable = None
        if self._cursor._active_async_iterable is None and self._cursor._exhausted:
            self._cursor._started = True
        self._closed = True

    async def _close_source(self):
        self._source_factory = None
        if self._source is not None or self._source_owner is not None:
            await self._release_source()
        self._response_reader.clear()
        self._cursor._response_reader.clear()
        await self._cursor._close_batch_source()

    async def aclose(self) -> None:
        await self.close()

    def retire(self) -> None:
        """Detach resources so synchronous rewind can close them on next I/O."""
        self._closed = True
        self._retire_owned_source()
        self._response_reader.clear()
        if self._cursor._active_async_iterable is self:
            self._cursor._active_async_iterable = None


def _resolve_planning_mode(collection) -> object:
    planning_mode = getattr(collection, "planning_mode", None)
    if planning_mode is not None:
        return planning_mode
    return getattr(collection, "_planning_mode", None) or PlanningMode.STRICT


class AsyncCursor:
    """Cursor async mínimo y explícito sobre una colección."""

    def __init__(
        self,
        collection,
        filter_spec: Filter,
        plan: QueryNode | None,
        projection: Projection | Mapping[str, object] | None,
        *,
        collation: CollationDocument | None = None,
        sort: SortSpec | None = None,
        skip: int = 0,
        limit: int | None = None,
        single_batch: bool = False,
        hint: HintSpec | None = None,
        comment: object | None = None,
        max_time_ms: int | None = None,
        batch_size: int | None = None,
        let: Mapping[str, object] | None = None,
        execution_variables: Mapping[str, object] | None = None,
        operation_context: OperationContext | None = None,
        session: ClientSession | None = None,
        apply_codec_options: bool = True,
    ):
        self._collection = collection
        self._filter_spec = filter_spec
        self._plan = plan
        self._projection = projection
        self._collation = collation
        self._sort = sort
        self._skip = skip
        self._limit = limit
        self._single_batch = single_batch
        self._hint = hint
        self._comment = comment
        self._max_time_ms = max_time_ms
        self._batch_size = batch_size
        self._let = let
        self._execution_variables = execution_variables
        if operation_context is None and plan is not None:
            context_factory = getattr(collection, "_new_operation_context", None)
            if callable(context_factory):
                operation_context = context_factory(
                    session=session,
                    collation=collation,
                    bindings=let,
                )
            else:
                operation_context = OperationContext.create(
                    dialect=getattr(
                        collection,
                        "mongodb_dialect",
                        MONGODB_DIALECT_70,
                    ),
                    session=session,
                    collation=collation,
                    bindings=let,
                )
        self._operation_context = operation_context
        self._session = resolve_operation_session(operation_context, session)
        self._apply_codec_options = apply_codec_options
        self._started = False
        self._exhausted = False
        self._bounded_source_count = None
        self._defer_bounded_sort_eof = False
        self._sort_index_order = None
        self._closed = False
        self._active_async_iterable: _AsyncCursorIterator | None = None
        self._operation_cache: FindOperation | None = None
        self._semantics_cache: EngineFindSemantics | None = None
        self._batch_source = None
        self._retired_sources: list[object] = []
        self._response_reader = ResponseBatchReader(dialect=self._current_dialect())

    def _ensure_mutable(self) -> None:
        if self._closed:
            raise InvalidOperation("cannot modify cursor after it has been closed")
        if self._started:
            raise InvalidOperation("cannot modify cursor after iteration has started")

    def _invalidate_execution_cache(self) -> None:
        self._operation_cache = None
        self._semantics_cache = None
        self._bounded_source_count = None
        self._defer_bounded_sort_eof = False
        self._sort_index_order = None
        self._retire_batch_source()

    def _retire_source(self, source: object | None) -> None:
        if source is not None and all(
            candidate is not source for candidate in self._retired_sources
        ):
            self._retired_sources.append(source)

    def _retire_batch_source(self) -> None:
        self._retire_source(self._batch_source)
        self._batch_source = None

    async def _close_source(self, source: object | None) -> None:
        close = getattr(source, "aclose", None)
        if callable(close):
            await close()

    async def _close_batch_source(self) -> None:
        source = self._batch_source
        await self._close_source(source)
        self._batch_source = None

    async def _close_retired_sources(self) -> None:
        if not self._retired_sources:
            return

        async def close_all():
            first_error: BaseException | None = None
            failed = []
            try:
                while self._retired_sources:
                    source = self._retired_sources.pop()
                    try:
                        await self._close_source(source)
                    except BaseException as error:
                        failed.append(source)
                        if first_error is None:
                            first_error = error
                        else:
                            first_error.add_note(
                                f"cursor cleanup failed: {type(error).__name__}: "
                                f"{error}"
                            )
            finally:
                # A failed owner must not prevent closing the remaining owners.
                for source in reversed(failed):
                    self._retire_source(source)
            if first_error is not None:
                raise first_error

        await finish_cleanup(close_all())

    def _current_dialect(self):
        return getattr(self._collection, "mongodb_dialect", MONGODB_DIALECT_70)

    def _base_operation(self) -> FindOperation:
        if self._operation_cache is None:
            self._operation_cache = self._as_operation()
        return self._operation_cache

    def _base_semantics(self) -> EngineFindSemantics:
        if self._semantics_cache is None:
            from mongoeco.engines.semantic_core import (  # noqa: PLC0415
                compile_find_semantics_from_operation,
            )

            self._semantics_cache = compile_find_semantics_from_operation(
                self._base_operation(),
                dialect=self._current_dialect(),
                variables=self._execution_variables,
            )
        return self._semantics_cache

    def _open_read_source(
        self, *, skip: int, limit: int | None
    ) -> AsyncIterable[Document]:
        operation = self._base_operation()
        # Reuse the identical canonical window, preserving bool/int distinctions.
        if skip is not operation.skip or limit is not operation.limit:
            operation = replace(operation, skip=skip, limit=limit)
        _ensure_operation_executable(self._collection, operation)
        if (
            operation.sort
            and all(direction in (1, -1) for _, direction in operation.sort)
            and limit is not None
            and limit > 0
        ):
            return self._bounded_sorted_source(operation)
        return self._open_prepared_read_source(operation)

    async def _sort_uses_index(self, operation):
        if self._sort_index_order is not None:
            return self._sort_index_order
        result = await self._resolve_sort_index_order(operation)
        self._sort_index_order = result
        return result

    async def _resolve_sort_index_order(self, operation):
        if self._base_semantics().text_query is not None:
            return False
        if find_has_primary_key_order(self._base_semantics()):
            return True
        loader = getattr(self._collection._engine, "list_indexes", None)
        if not callable(loader):
            # Custom providers retain their existing streaming contract.
            return True
        indexes = await loader(
            self._collection._db_name,
            self._collection._collection_name,
            context=self._session,
        )
        semantics = self._base_semantics()
        for index in indexes:
            keys = list(index.get("key", {}).items())
            if operation.hint is not None and operation.hint not in (
                index.get("name"),
                keys,
            ):
                continue
            if query_can_use_index_order(
                index,
                semantics.query_plan,
                operation.sort,
                dialect=semantics.dialect,
                collation=operation.collation,
            ):
                return True
        return False

    async def _bounded_sorted_source(self, operation):
        index_order = await self._sort_uses_index(operation)
        reports_eof = self._current_dialect().behavior_flag(
            "bounded_sort_reports_eof", default=False
        )
        if index_order or not reports_eof:
            self._defer_bounded_sort_eof = not index_order
            source = self._open_prepared_read_source(operation)
            try:
                async for document in source:
                    yield document
            finally:
                await self._close_source(source)
            return
        # A bounded blocking sort knows its actual result cardinality. Keep
        # projection outside materialization: later-row errors and decoders
        # must remain in the response which consumes that row.
        project = _ProjectionExecutor(
            operation.projection,
            selector_filter=operation.filter_spec,
            dialect=self._current_dialect(),
            variables=operation.let,
            collation=operation.collation,
        )
        source = self._open_prepared_read_source(replace(operation, projection=None))
        try:
            documents = [document async for document in source]
        finally:
            await self._close_source(source)
        self._bounded_source_count = len(documents)
        for document in documents:
            if isinstance(document, _RuntimeReadDocument):
                state = ensure_runtime_state(document)
                projected = runtime_read_document(
                    state.with_document(project(state))
                )
            else:
                projected = project(document)
            yield projected

    def _bounded_source_reached(self, position):
        return (
            self._bounded_source_count is not None
            and position >= self._bounded_source_count
        )

    def _open_prepared_read_source(self, operation):
        open_snapshot = getattr(self._collection, "_engine_scan_with_operation", None)
        if callable(open_snapshot):
            factory = cast("_ReadSourceFactory", open_snapshot)
            return factory(operation, session=self._session)
        return EngineSpiAdapter(self._collection._engine).open_read_snapshot(
            self._collection._db_name,
            self._collection._collection_name,
            replace(
                self._base_semantics(),
                skip=operation.skip,
                limit=operation.limit,
                projection=operation.projection,
            ),
            operation_context=operation.context,
        )

    _expression_error_operation = "find_runtime"

    def _raise_expression_diagnostic(self, error, *, initial=True):
        """Render expression diagnostics once, preserving unrelated failures."""
        if (
            not isinstance(error, OperationFailure)
            or self._expression_error_operation is None
        ):
            return
        resolved = response_operation_error(
            error,
            self._expression_error_operation,
            self._current_dialect().key,
            initial=initial,
            namespace=getattr(self._collection, "full_name", None),
        )
        if resolved is not error:
            raise resolved from error

    def _materialize_document(self, document: Document) -> Document:
        applier = getattr(self._collection, "_apply_codec_options_to_document", None)
        if callable(applier):
            return applier(document)
        return document

    def _materialize_response(self, batch, *, initial):
        if not self._apply_codec_options:
            return batch, len(batch)
        materialize = getattr(self._collection, "_materialize_query_response", None)
        if callable(materialize):
            return materialize(
                batch, cursor_id=0 if self._exhausted else id(self), initial=initial
            )
        return [self._materialize_document(document) for document in batch], len(batch)

    async def _resolve_operation_collation(self):
        resolver = getattr(self._collection, "_resolve_operation_context", None)
        if not callable(resolver):
            return
        operation = self._base_operation()
        context = cast("OperationContext", operation.context)
        if context.collation_resolved:
            return
        context = await resolver(context)
        self._operation_context = context
        self._execution_variables = context.expressions
        self._operation_cache = (
            replace(operation, context=context)
            if context.collation == operation.context.collation
            and context.expressions is operation.context.expressions
            else replace(operation, context=None).bind(context)
        )
        self._semantics_cache = None

    def _prepare_scan(self, *, limit: int | None = None):
        self._started = True
        engine = self._collection._engine
        record_runtime_opcounter = getattr(engine, "_record_runtime_opcounter", None)
        if callable(record_runtime_opcounter):
            record_runtime_opcounter("query")
        return lambda: self._scan(limit=limit)

    def _scan(self, *, limit: int | None = None) -> AsyncIterable[Document]:
        return self._open_read_source(
            skip=self._skip, limit=self._limit if limit is None else limit
        )

    async def _fetch_batch(
        self, offset: int, batch_size: int | None, *, initial=None
    ) -> list[Document]:
        if self._exhausted:
            return []
        raw = await self._fetch_raw_batch(offset, batch_size, initial=initial)
        page, _count = self._materialize_response(
            raw, initial=offset == 0 if initial is None else initial
        )
        return page

    async def _fetch_raw_batch(self, offset, batch_size, *, initial=None):
        await self._close_retired_sources()
        if self._exhausted:
            return []
        await self._resolve_operation_collation()
        if self._limit is not None:
            remaining = self._limit - offset
            if remaining <= 0:
                self._exhausted = True
                return []
        self._started = True
        engine = self._collection._engine
        record_runtime_opcounter = getattr(engine, "_record_runtime_opcounter", None)
        if callable(record_runtime_opcounter):
            record_runtime_opcounter("query" if offset == 0 else "getmore")
        if self._batch_source is None:
            source = self._open_read_source(
                skip=self._skip,
                limit=self._limit,
            )
            self._batch_source = source.__aiter__()

        async def pull(_remaining):
            try:
                return await self._batch_source.__anext__()
            except StopAsyncIteration:
                await self._close_batch_source()
                self._exhausted = True
                raise

        raw = await self._response_reader.read(
            pull, batch_size, initial=offset == 0 if initial is None else initial
        )
        if (
            self._limit is not None
            and offset + len(raw) >= self._limit
            and not self._defer_bounded_sort_eof
        ) or (
            self._bounded_source_reached(offset + len(raw))
            and self._response_reader._pending is None
        ):
            self._exhausted = True
            await self._close_batch_source()
        return raw

    def _iter(
        self, *, limit: int | None = None, enforce_ownership: bool = True
    ) -> _AsyncCursorIterator:
        self._started = True
        if self._batch_size is None:
            return _AsyncCursorIterator(
                self,
                batch_size=None,
                enforce_ownership=enforce_ownership,
                source_factory=self._prepare_scan(limit=limit),
            )
        batch_size = self._batch_size if limit is None else limit
        return _AsyncCursorIterator(
            self, batch_size=batch_size, enforce_ownership=enforce_ownership
        )

    async def _read_response(self, maximum, *, initial=None):
        if self._closed or (self._exhausted and self._active_async_iterable is None):
            return []
        iterator = self.__aiter__()
        return await iterator._read_response(maximum, initial=initial)

    async def _read_driver_response(self, maximum=None):
        if self._closed or (self._exhausted and self._active_async_iterable is None):
            return []
        iterator = self.__aiter__()
        return await iterator._read_driver_response(maximum)

    def __aiter__(self):
        if self._closed or (self._exhausted and self._active_async_iterable is None):

            async def _empty():
                if False:
                    yield None

            return _empty()
        if self._active_async_iterable is None:
            self._active_async_iterable = self._iter()
        return self._active_async_iterable

    def sort(
        self,
        key_or_list: SortSpec | str,
        direction: int | None = None,
    ) -> "AsyncCursor":
        self._ensure_mutable()
        sort = (
            [(key_or_list, 1 if direction is None else direction)]
            if isinstance(key_or_list, str)
            else key_or_list
        )
        self._sort = (
            sort_document(sort) if self._plan is None else _normalize_sort_spec(sort)
        )
        self._invalidate_execution_cache()
        return self

    def hint(self, hint: HintSpec) -> "AsyncCursor":
        self._ensure_mutable()
        _validate_hint_spec(hint)
        self._hint = hint if isinstance(hint, str) else _normalize_sort_spec(hint)
        self._invalidate_execution_cache()
        return self

    def comment(self, comment: object) -> "AsyncCursor":
        self._ensure_mutable()
        self._comment = comment
        self._invalidate_execution_cache()
        return self

    def max_time_ms(self, max_time_ms: int) -> "AsyncCursor":
        self._ensure_mutable()
        _validate_max_time_ms(max_time_ms)
        self._max_time_ms = max_time_ms
        self._invalidate_execution_cache()
        return self

    def batch_size(self, batch_size: int) -> "AsyncCursor":
        self._ensure_mutable()
        _validate_batch_size(batch_size)
        self._batch_size = batch_size
        self._invalidate_execution_cache()
        return self

    def skip(self, skip: int) -> "AsyncCursor":
        self._ensure_mutable()
        if skip < 0:
            raise ValueError("skip must be >= 0")
        self._skip = skip
        self._invalidate_execution_cache()
        return self

    def limit(self, limit: int | None) -> "AsyncCursor":
        self._ensure_mutable()
        self._limit, self._single_batch = normalize_cursor_limit(limit)
        self._invalidate_execution_cache()
        return self

    async def to_list(
        self,
        length: int | None = None,
    ) -> list[Document]:
        if isinstance(length, int) and length < 1:
            raise ValueError("to_list() length must be greater than 0")
        if self._closed:
            return []
        if self._limit == 0:
            return []
        if (
            length is None
            and self._limit == 1
            and self._active_async_iterable is None
            and not self._started
            and not self._exhausted
            and not getattr(
                getattr(self._collection, "codec_options", None), "type_registry", ()
            )
        ):
            first = await self.first()
            self._exhausted = True
            self._started = True
            return [] if first is None else [first]
        operation = self._as_operation()
        started_at = time.perf_counter_ns()
        try:
            documents: list[Document] = []
            iterator = self.__aiter__()
            while length is None or len(documents) < length:
                try:
                    documents.append(await iterator.__anext__())
                except StopAsyncIteration:
                    break
        except Exception as exc:
            profiler = getattr(self._collection, "_profile_operation", None)
            if callable(profiler):
                await profiler(
                    op="query",
                    command={
                        "find": self._collection._collection_name,
                        "filter": operation.filter_spec,
                    },
                    duration_ns=time.perf_counter_ns() - started_at,
                    operation=operation,
                    errmsg=error_message(exc),
                )
            raise
        profiler = getattr(self._collection, "_profile_operation", None)
        if callable(profiler):
            await profiler(
                op="query",
                command={
                    "find": self._collection._collection_name,
                    "filter": operation.filter_spec,
                },
                duration_ns=time.perf_counter_ns() - started_at,
                operation=operation,
            )
        return documents

    async def close(self) -> None:
        if self._closed:
            return
        active = self._active_async_iterable
        if active is not None:
            await active.close()
        else:
            await self._close_batch_source()
        await self._close_retired_sources()
        self._active_async_iterable = None
        self._response_reader.clear()
        self._exhausted = True
        self._closed = True

    def _close_nowait_if_idle(self) -> bool:
        """Complete close without scheduling when no physical owner remains."""
        if self._closed:
            return True
        if (
            self._active_async_iterable is not None
            or self._batch_source is not None
            or self._retired_sources
        ):
            return False
        self._exhausted = True
        self._closed = True
        return True

    async def first(self) -> Document | None:
        operation = self._as_operation()
        started_at = time.perf_counter_ns()
        if self._limit == 0:
            return None
        active = self._active_async_iterable
        if active is not None:
            try:
                value = await active.__anext__()
            except StopAsyncIteration:
                value = None
            except Exception as exc:
                profiler = getattr(self._collection, "_profile_operation", None)
                if callable(profiler):
                    await profiler(
                        op="query",
                        command={
                            "find": self._collection._collection_name,
                            "filter": operation.filter_spec,
                        },
                        duration_ns=time.perf_counter_ns() - started_at,
                        operation=operation,
                        errmsg=error_message(exc),
                    )
                raise
            else:
                profiler = getattr(self._collection, "_profile_operation", None)
                if callable(profiler):
                    await profiler(
                        op="query",
                        command={
                            "find": self._collection._collection_name,
                            "filter": operation.filter_spec,
                        },
                        duration_ns=time.perf_counter_ns() - started_at,
                        operation=operation,
                    )
                return value
            return value
        if self._exhausted:
            return None
        iterator = _AsyncCursorIterator(
            self,
            batch_size=1,
            enforce_ownership=False,
            source_factory=self._prepare_scan(limit=1),
        )
        try:
            document = await iterator.__anext__()
        except StopAsyncIteration:
            document = None
        finally:
            await iterator.close()
        if document is not None:
            profiler = getattr(self._collection, "_profile_operation", None)
            if callable(profiler):
                await profiler(
                    op="query",
                    command={
                        "find": self._collection._collection_name,
                        "filter": operation.filter_spec,
                    },
                    duration_ns=time.perf_counter_ns() - started_at,
                    operation=operation,
                )
            return document
        profiler = getattr(self._collection, "_profile_operation", None)
        if callable(profiler):
            await profiler(
                op="query",
                command={
                    "find": self._collection._collection_name,
                    "filter": operation.filter_spec,
                },
                duration_ns=time.perf_counter_ns() - started_at,
                operation=operation,
            )
        return None

    def rewind(self) -> "AsyncCursor":
        active = self._active_async_iterable
        if isinstance(active, _AsyncCursorIterator):
            active.retire()
        elif active is not None:
            self._active_async_iterable = None
        self._retire_batch_source()
        self._response_reader.clear()
        self._started = False
        self._exhausted = False
        self._bounded_source_count = None
        self._defer_bounded_sort_eof = False
        self._sort_index_order = None
        self._semantics_cache = None
        if self._plan is None:
            self._operation_cache = None
            self._operation_context = None
            self._execution_variables = None
        if (
            isinstance(self._let, ExpressionExecutionContext)
            and self._let.command_let is not None
        ):
            expressions = ExpressionExecutionContext(
                self._let.command_let_base or {},
                now=self._let.now,
                maintenance_now=self._let.maintenance_now,
            ).with_command_let(
                self._let.command_let,
                dialect=self._operation_context.dialect,
            )
            self._operation_context = replace(
                self._operation_context, expressions=expressions
            )
            self._execution_variables = expressions
            self._let = expressions
            self._invalidate_execution_cache()
        return self

    def _fresh_operation_context(self):
        if self._plan is None:
            return None
        create_context = getattr(self._collection, "_new_operation_context", None)
        if not callable(create_context):
            return None
        if isinstance(self._let, ExpressionExecutionContext):
            create_expressions = getattr(
                self._collection, "_new_execution_context", None
            )
            if callable(create_expressions):
                base = (
                    self._let.command_let_base
                    if self._let.command_let is not None
                    else self._let.bindings
                )
                expressions = create_expressions().with_bindings(base)
                if self._let.command_let is not None:
                    expressions = expressions.with_command_let(
                        self._let.command_let, dialect=self._operation_context.dialect
                    )
                return create_context(
                    session=self._session,
                    collation=self._collation,
                    expressions=expressions,
                )
            bindings = (
                self._let.command_let
                if self._let.command_let is not None
                else self._let.bindings
            )
        else:
            bindings = self._let
        return create_context(
            session=self._session, collation=self._collation, bindings=bindings
        )

    def clone(self) -> "AsyncCursor":
        operation_context = self._fresh_operation_context()
        execution_variables = (
            operation_context.expressions if operation_context is not None else None
        )
        return type(self)(
            self._collection,
            deepcopy(self._filter_spec) if self._plan is None else self._filter_spec,
            self._plan,
            deepcopy(self._projection) if self._plan is None else self._projection,
            collation=(
                deepcopy(self._collation) if self._plan is None else self._collation
            ),
            sort=deepcopy(self._sort) if self._plan is None else self._sort,
            skip=self._skip,
            limit=self._limit,
            single_batch=self._single_batch,
            hint=deepcopy(self._hint) if self._plan is None else self._hint,
            comment=deepcopy(self._comment) if self._plan is None else self._comment,
            max_time_ms=self._max_time_ms,
            batch_size=self._batch_size,
            let=deepcopy(self._let) if self._plan is None else self._let,
            execution_variables=execution_variables,
            operation_context=operation_context,
            session=self._session,
            apply_codec_options=self._apply_codec_options,
        )

    def _as_operation(self) -> FindOperation:
        if self._operation_cache is None:
            from mongoeco.api.operations import compile_find_operation

            options = {
                "filter_spec": self._filter_spec, "projection": self._projection,
                "collation": self._collation, "sort": self._sort,
                "skip": self._skip, "limit": self._limit, "hint": self._hint,
                "comment": self._comment, "max_time_ms": self._max_time_ms,
                "batch_size": self._batch_size, "let": self._let,
            }
            if self._plan is None:
                options = encode_operation_bson(
                    options, codec_options=self._collection._codec_options
                )
            context = self._operation_context
            if context is None:
                context_factory = getattr(
                    self._collection, "_new_operation_context", None
                )
                arguments = {
                    "session": self._session,
                    "collation": options["collation"],
                    "bindings": options["let"],
                }
                context = (
                    context_factory(**arguments) if callable(context_factory)
                    else OperationContext.create(
                        dialect=self._current_dialect(), **arguments
                    )
                )
            operation = compile_find_operation(
                options["filter_spec"],
                projection=options["projection"], collation=options["collation"],
                sort=options["sort"], skip=options["skip"], limit=options["limit"],
                hint=options["hint"], comment=options["comment"],
                max_time_ms=options["max_time_ms"], batch_size=options["batch_size"],
                variables=(
                    context.expressions if self._plan is None else options["let"]
                ),
                dialect=self._current_dialect(),
                planning_mode=_resolve_planning_mode(self._collection),
                plan=self._plan,
            )
            operation = operation.bind(context)
            # Publish the cached artifact only after the complete request and
            # frame have succeeded. A failed context must not leave a usable
            # but unbound operation behind.
            self._operation_context = context
            if self._execution_variables is None:
                self._execution_variables = context.expressions
            self._operation_cache = operation
        return self._operation_cache

    @property
    def alive(self) -> bool:
        active = self._active_async_iterable
        return not self._closed and (
            not self._exhausted or (active is not None and bool(active._buffer))
        )

    @property
    def collection(self):
        return self._collection

    async def explain(self) -> dict[str, object]:
        if self._plan is not None:
            return await self._explain_operation()
        # Like the SDK, explain owns a separate request. Do not freeze the
        # original cursor's live filter/let or capture its execution frame.
        explained = self.clone()
        try:
            return await explained._explain_operation()
        finally:
            await explained.close()

    async def _explain_operation(self) -> dict[str, object]:
        await self._resolve_operation_collation()
        operation = self._as_operation()
        if operation.planning_issues:
            explanation = QueryPlanExplanation(
                engine="planner",
                strategy="deferred",
                plan="planning-issues",
                sort=operation.sort,
                skip=operation.skip,
                limit=operation.limit,
                hint=operation.hint,
                hinted_index=None,
                comment=operation.comment,
                max_time_ms=operation.max_time_ms,
                details={"reason": _operation_issue_message(operation)},
                planning_mode=operation.planning_mode,
                planning_issues=operation.planning_issues,
            ).to_document()
            explanation["cxp"] = _find_explain_cxp_projection(self._filter_spec)
            return explanation
        semantics = self._base_semantics()
        result = await _engine_spi(self._collection).explain_find_semantics(
            self._collection._db_name,
            self._collection._collection_name,
            semantics,
            context=self._session,
        )
        explanation = _serialize_explanation(result)
        explanation["cxp"] = _find_explain_cxp_projection(self._filter_spec)
        return explanation
