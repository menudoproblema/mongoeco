from dataclasses import replace

import pytest

from mongoeco.conformance import (
    ConformanceProfile,
    EngineConformanceProvider,
    run_engine_conformance,
)
from mongoeco.core.search_models import SearchExplainVerbosity
from mongoeco.engines import MemoryEngine


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ["field", "value"],
    [
        ("countPreview", {}),
        ("facetPreview", {}),
        ("highlightPreview", {}),
        ("matchedCount", 1),
        ("operationId", None),
        ("operationId", "another-request"),
        ("executionContext", {}),
        ("executionContext", {"bound": False, "snapshotCaptured": True}),
        ("executionContext", {"bound": True, "snapshotCaptured": False}),
        ("executed", False),
        ("state", "planned"),
    ],
)
async def test_search_profile_rejects_each_invalid_explain_field(field, value):
    class InvalidExplain(MemoryEngine):
        async def explain_search(self, db, coll, request, verbosity):
            plan = await super().explain_search(db, coll, request, verbosity)
            if verbosity is not SearchExplainVerbosity.EXECUTION_STATS:
                return plan
            details = dict(plan.details)
            if field.endswith("Preview"):
                option = {
                    "countPreview": "count",
                    "facetPreview": "facet",
                    "highlightPreview": "highlight",
                }[field]
                if option in request.specification:
                    details[field] = value
            else:
                stats = dict(details["executionStats"])
                if value is None:
                    del stats[field]
                else:
                    stats[field] = value
                details["executionStats"] = stats
            return replace(plan, details=details)

    report = await run_engine_conformance(
        EngineConformanceProvider("invalid", InvalidExplain),
        profiles=(ConformanceProfile.SEARCH_V1,),
    )
    assert not report.passed
    assert field in report.checks[0].detail
