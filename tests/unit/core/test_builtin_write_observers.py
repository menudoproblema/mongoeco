"""Built-in engine write observers receive one outcome per applied document."""

import pytest

from mongoeco.api.operations import compile_update_operation
from mongoeco.compat import MONGODB_DIALECT_70
from mongoeco.core.operation_context import ChangePublicationPolicy, OperationContext
from mongoeco.engines import MemoryEngine
from mongoeco.errors import OperationFailure

from tests.support import ENGINE_FACTORIES, open_engine


@pytest.mark.asyncio
@pytest.mark.parametrize("engine_name", ENGINE_FACTORIES)
async def test_observers_receive_only_applied_insert_and_merge_outcomes(engine_name):
    callbacks = []
    context = OperationContext.create(dialect=MONGODB_DIALECT_70)
    kwargs = {"operation_context": context, "on_commit": callbacks.append}
    async with open_engine(engine_name) as engine:
        single = await engine.insert_document(
            "db", "c", {"_id": 1}, overwrite=False, **kwargs
        )
        batch = await engine.insert_documents(
            "db", "c", [{"_id": 2}, {"_id": 1}, {"_id": 3}], **kwargs
        )
        assert [out.applied for out in batch] == [True, False]
        assert callbacks == [single, batch[0]]
        options = {"when_matched": "merge", "when_not_matched": "discard", **kwargs}
        for document in ({"_id": 2}, {"_id": 3}):
            outcome = await engine.merge_document("db", "c", document, **options)
            assert not outcome.applied
        changed = await engine.merge_document("db", "c", {"_id": 2, "v": 1}, **options)
        assert changed.after_document == {"_id": 2, "v": 1}
        assert callbacks == [single, batch[0], changed]
        with pytest.raises(ValueError, match="_id"):
            await engine.merge_document("db", "c", {"v": 1}, **options)
        assert callbacks == [single, batch[0], changed]


@pytest.mark.asyncio
@pytest.mark.parametrize("engine_name", ENGINE_FACTORIES)
async def test_observer_can_follow_upsert_update_and_delete_images(engine_name):
    callbacks = []
    context = OperationContext.create(dialect=MONGODB_DIALECT_70)
    kwargs = {"operation_context": context, "on_commit": callbacks.append}
    update = compile_update_operation(
        {"_id": "row"}, update_spec={"$inc": {"count": 1}}, dialect=context.dialect
    ).bind(context)
    async with open_engine(engine_name) as engine:
        inserted = await engine.update_with_operation(
            "db", "c", update, upsert=True, upsert_seed={"_id": "row"}, **kwargs
        )
        updated = await engine.update_with_operation("db", "c", update, **kwargs)
        deleted = await engine.delete_with_operation("db", "c", update, **kwargs)
        assert inserted.after_document == {"_id": "row", "count": 1}
        assert updated.before_document == inserted.after_document
        assert updated.after_document == {"_id": "row", "count": 2}
        assert deleted.deleted_document == updated.after_document
        assert callbacks == [inserted, updated, deleted]


@pytest.mark.asyncio
async def test_retired_memory_observer_cannot_resume_an_evicted_sequence():
    engine = MemoryEngine(change_log_max_entries=1)
    await engine.connect()
    try:
        engine.register_change_consumer("active")
        engine.register_change_consumer("other")
        context = OperationContext.create(
            dialect=MONGODB_DIALECT_70,
            publication=ChangePublicationPolicy.EMIT,
            change_operation_type="insert",
        )
        for identifier in (1, 2):
            await engine.insert_document(
                "db", "rows", {"_id": identifier}, operation_context=context
            )
        engine.unregister_change_consumer("active")
        with pytest.raises(RuntimeError, match="must be registered"):
            engine.dispatch_committed_changes("active", lambda _change: None)
        with pytest.raises(OperationFailure, match="behind retained history"):
            engine.register_change_consumer("active", initial_checkpoint=0)
        engine.register_change_consumer("active", initial_checkpoint=1)
        events = []
        engine.dispatch_committed_changes("active", events.append)
        assert [change.payload["document_key"] for change in events] == [{"_id": 2}]
    finally:
        await engine.disconnect()
