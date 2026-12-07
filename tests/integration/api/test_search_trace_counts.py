from dataclasses import replace

import pytest

from mongoeco.compat import MONGODB_DIALECT_70
from mongoeco.core.operation_context import OperationContext
from mongoeco.core.search import compile_search_stage
from mongoeco.core.search_execution import SearchRequest
from mongoeco.core.search_models import SearchExecutionMode, SearchExplainVerbosity
from mongoeco.engines.adapter import EngineSpiAdapter
from mongoeco.types import SearchIndexDefinition

from tests.support import open_engine


def request_for(operator, specification):
    metadata = operator == "$searchMeta"
    return SearchRequest(
        operator=operator,
        specification=specification,
        query=compile_search_stage(operator, specification),
        mode=SearchExecutionMode.METADATA if metadata else SearchExecutionMode.HITS,
        operation_context=OperationContext.create(dialect=MONGODB_DIALECT_70),
        runtime_operator="$search" if metadata else None,
        runtime_specification=specification if metadata else None,
    )


async def prepare(engine, request):
    for identifier in range(5):
        await engine.insert_document(
            "db",
            "items",
            {"_id": identifier, "title": "Ada"},
            operation_context=request.operation_context,
        )
    await engine.create_search_index(
        "db",
        "items",
        SearchIndexDefinition(
            {"mappings": {"dynamic": False, "fields": {"title": {"type": "string"}}}},
            name="by_text",
        ),
    )


def query_metric(trace):
    return next(m for m in trace["metrics"] if m["name"] == "queryMatchedCount")


@pytest.mark.asyncio
@pytest.mark.parametrize("engine_name", ["memory", "sqlite"])
async def test_hit_window_and_downstream_filter_do_not_claim_query_total(engine_name):
    specification = {"index": "by_text", "text": {"query": "ada", "path": "title"}}
    request = request_for("$search", specification)
    async with open_engine(engine_name) as engine:
        await prepare(engine, request)
        adapter = EngineSpiAdapter(engine)
        for limit, predicate, hits, total in (
            (None, None, 5, 5),
            (1, None, 1, None),
            (0, None, 0, None),
            (8, None, 5, 5),
            (None, {"_id": 0}, 1, None),
        ):
            outcome = await adapter.execute_search(
                "db",
                "items",
                replace(
                    request, result_limit_hint=limit, downstream_filter_spec=predicate
                ),
            )
            trace = outcome.trace.to_document()
            assert trace["returnedHitCount"] == hits == len(outcome.documents)
            assert trace["queryMatchedCount"] == total
            assert query_metric(trace)["availability"] == (
                "unavailable" if total is None else "available"
            )


@pytest.mark.asyncio
async def test_sqlite_lower_bound_only_marks_truncated_observations():
    specification = {"index": "by_text", "text": {"query": "ada", "path": "title"}}
    async with open_engine("sqlite") as engine:
        await prepare(engine, request_for("$search", specification))
        adapter = EngineSpiAdapter(engine)
        for threshold, with_facet, observed, exactness in (
            (1, False, 2, "lower-bound"),
            (5, False, 5, "exact"),
            (1, True, 5, "exact"),
        ):
            stage = {
                **specification,
                "count": {"type": "lowerBound", "threshold": threshold},
            }
            if with_facet:
                stage["facet"] = {"path": "title", "type": "string"}
            request = request_for("$searchMeta", stage)
            outcome = await adapter.execute_search("db", "items", request)
            assert outcome.metadata.count.value == threshold
            explain = await adapter.explain_search(
                "db", "items", request, SearchExplainVerbosity.EXECUTION_STATS
            )
            for trace in (
                outcome.trace.to_document(),
                explain.details["executionStats"],
            ):
                assert trace["queryMatchedCount"] == observed
                assert query_metric(trace)["exactness"] == exactness
