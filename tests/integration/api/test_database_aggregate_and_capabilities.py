import pytest

from mongoeco import AsyncMongoClient, MongoClient
from mongoeco.engines import MemoryEngine, SQLiteEngine
from mongoeco.errors import (
    ExecutionTimeout,
    InvalidOperation,
    OperationFailure,
    UnsupportedCapability,
    unsupported_capability,
)


COMMAND_NOT_SUPPORTED = 115
BAD_VALUE = 2
MAX_TIME_MS_EXPIRED = 50
ENGINES = (MemoryEngine, SQLiteEngine)
ROWS = [{"n": n} for n in range(5)]
SOURCE = [{"$documents": ROWS}]


@pytest.mark.parametrize("engine", ENGINES)
@pytest.mark.parametrize("batch_size", [0, 1, 10])
def test_database_aggregation_reads_native_batches(engine, batch_size):
    with MongoClient(engine()) as client:
        db = client.example
        cursor = db.aggregate(SOURCE, batchSize=batch_size)
        assert next(cursor) == ROWS[0]
        assert cursor.to_list(2) == ROWS[1:3]
        assert list(cursor) == ROWS[3:]
        cursor.close()
        assert db.list_collection_names() == []


@pytest.mark.parametrize("engine", ENGINES)
@pytest.mark.asyncio
async def test_async_database_cursor_can_close_after_one_document(engine):
    async with AsyncMongoClient(engine()) as client:
        db = client.example
        cursor = await db.aggregate(
            [*SOURCE, {"$project": {"n": 1, "key": "$$key"}}],
            batchSize=1,
            let={"key": 42},
            allowDiskUse=False,
        )
        assert await anext(cursor) == {"n": 0, "key": 42}
        await cursor.close()
        assert [row async for row in cursor] == []
        assert await db.list_collection_names() == []


@pytest.mark.parametrize("engine", ENGINES)
def test_database_aggregate_first_or_later_response_error(engine):
    pipeline = [
        {"$documents": [{"n": 1}, {"n": 0}]},
        {"$project": {"x": {"$divide": [1, "$n"]}}},
    ]
    with MongoClient(engine()) as client:
        db = client.example
        with pytest.raises(OperationFailure) as first:
            db.aggregate(pipeline)
        cursor = db.aggregate(pipeline, batchSize=0)
        with pytest.raises(OperationFailure) as later:
            cursor.to_list()
        assert later.value.code == first.value.code == BAD_VALUE
        assert unsupported_capability(later.value) is None
        cursor.close()
        with pytest.raises(InvalidOperation):
            cursor.to_list()
        with pytest.raises(TypeError, match="pipeline"):
            db.aggregate(tuple(pipeline))
        with pytest.raises(TypeError, match="unknownField"):
            db.aggregate(SOURCE, unknownField=True)


@pytest.mark.parametrize(
    ["engine", "backend"], [(MemoryEngine, "memory"), (SQLiteEngine, "sqlite")]
)
def test_classify_local_capabilities_without_message_matching(engine, backend):
    with MongoClient(engine(), mongodb_dialect="9.0") as client:
        db = client.example
        for call, operation, option in (
            (lambda: db.items.aggregate([{"$out": "copy"}]), "aggregate", "$out"),
            (
                lambda: db.create_collection("events", capped=True, size=8192),
                "create",
                "capped",
            ),
            (
                lambda: db.command({"find": "items", "returnKey": True}),
                "find",
                "returnKey",
            ),
            (
                lambda: client.admin.command(
                    {"renameCollection": "a.items", "to": "b.items"}
                ),
                "renameCollection",
                "crossDatabase",
            ),
            (
                lambda: client.admin.command(
                    {"aggregate": 1, "pipeline": [{"$currentOp": {}}], "cursor": {}}
                ),
                "aggregate",
                "$currentOp",
            ),
        ):
            with pytest.raises(OperationFailure) as caught:
                call()
            assert unsupported_capability(caught.value) == UnsupportedCapability(
                operation, option, backend, "9.0"
            )
        for spec in (
            {"aggregate": 1, "pipeline": [{"$match": {}}], "cursor": {}},
            {"find": "items", "filter": {"$typo": 7}},
            {"validate": "items", "background": True},
        ):
            with pytest.raises(OperationFailure) as caught:
                db.command(spec)
            assert unsupported_capability(caught.value) is None
        assert unsupported_capability(ValueError("not supported")) is None


@pytest.mark.parametrize("engine", ENGINES)
@pytest.mark.parametrize("dialect", ["7.0", "9.0"])
def test_embedded_item_explain_returns_plan_and_preserves_original(engine, dialect):
    with MongoClient(engine(), mongodb_dialect=dialect) as client:
        items = client.example.items
        original = {"_id": 1, "n": 3}
        items.insert_one(original)
        result = client.example.command(
            {
                "explain": {
                    "findAndModify": "items",
                    "query": {},
                    "update": [
                        {"$set": {"mch_embedded_item_probe": {"$literal": None}}}
                    ],
                },
                "verbosity": "queryPlanner",
            }
        )
        assert result["ok"]
        assert result["physical_plan"]
        assert result["explained_command"] == "findAndModify"
        assert items.find_one({"_id": 1}) == original


@pytest.mark.parametrize(
    "details",
    [
        None,
        {"code": 115},
        {"mongoecoUnsupportedCapability": []},
        {"mongoecoUnsupportedCapability": {"operation": 42, "option": "capped"}},
        {
            "mongoecoUnsupportedCapability": {
                "operation": "create",
                "option": "capped",
                "engine": {},
            }
        },
    ],
)
def test_foreign_diagnostics_are_not_local_capabilities(details):
    assert (
        unsupported_capability(OperationFailure("unsupported", details=details)) is None
    )


@pytest.mark.parametrize("engine", ENGINES)
@pytest.mark.parametrize(
    ["opening", "continuation", "code"],
    [
        (True, "abort", 50740),
        (True, "commit", 50740),
        (True, "restart", 50741),
        (False, "start", 50739),
    ],
)
@pytest.mark.asyncio
async def test_get_more_requires_the_opening_transaction(
    engine, opening, continuation, code
):
    async with AsyncMongoClient(engine(), mongodb_dialect="9.0") as client:
        db = client.example
        with client.start_session() as session:
            if opening:
                session.start_transaction()
                await db.events.insert_one({"_id": 0}, session=session)
            cursor = await db.aggregate(
                [
                    *SOURCE,
                    {
                        "$lookup": {
                            "from": "events",
                            "localField": "n",
                            "foreignField": "_id",
                            "as": "events",
                        }
                    },
                ],
                batchSize=1,
                session=session,
            )
            if continuation == "commit":
                session.commit_transaction()
            elif opening:
                session.abort_transaction()
            await db.events.insert_one({"_id": 1})
            if continuation in {"start", "restart"}:
                session.start_transaction()
            # A row already delivered to the driver needs no getMore.
            assert (await anext(cursor))["n"] == 0
            with pytest.raises(OperationFailure) as caught:
                await anext(cursor)
            assert caught.value.code == code
            await cursor.close()


@pytest.mark.parametrize("engine", ENGINES)
def test_database_aggregate_honors_fail_command_once(engine):
    with MongoClient(engine()) as client:
        client.admin.command(
            {
                "configureFailPoint": "failCommand",
                "mode": {"times": 1},
                "data": {"failCommands": ["aggregate"], "errorCode": 50},
            }
        )
        with pytest.raises(ExecutionTimeout) as caught:
            client.example.aggregate(SOURCE)
        assert caught.value.code == MAX_TIME_MS_EXPIRED
        result = client.example.command(
            {"aggregate": 1, "pipeline": SOURCE, "cursor": {}}
        )
        assert result["cursor"]["firstBatch"] == ROWS


@pytest.mark.parametrize("engine", ENGINES)
def test_collectionless_hint_and_initial_cursor_options(engine):
    pipeline = [{"$documents": [{"v": 0}]}, {"$project": {"v": {"$divide": [1, "$v"]}}}]
    with MongoClient(engine()) as client:
        db = client.example
        options = {"batchSize": 0}
        cursor = db.aggregate(pipeline, cursor=options)
        with pytest.raises(OperationFailure):
            cursor.to_list()
        with pytest.raises(OperationFailure):
            db.aggregate(pipeline, cursor=options, batchSize=1)
        assert options == {"batchSize": 0}
        assert db.aggregate(SOURCE, hint="missing_index").to_list() == ROWS
        with pytest.raises((TypeError, ValueError, OperationFailure)):
            db.aggregate(SOURCE, hint=72)
        db.items.insert_one({"n": 1})
        with pytest.raises(OperationFailure):
            db.items.aggregate([], hint="missing_index").to_list()


@pytest.mark.parametrize("engine", ENGINES)
@pytest.mark.parametrize(
    ["command", "code"],
    [
        ({"aggregate": 1, "pipeline": [{"$currentOp": 32}], "cursor": {}}, 14),
        ({"aggregate": 1, "pipeline": [{"$currentOp": {}}], "cursor": {}}, 73),
        ({"find": "items", "returnKey": "bad"}, 14),
        ({"find": "items", "returnKey": True, "showRecordId": "bad"}, 14),
        ({"find": "items", "returnKey": True, "wrongArgument": 12}, 40415),
        ({"aggregate": 1, "pipeline": SOURCE, "cursor": {"unexpected": 3}}, 40415),
        ({"create": "v", "viewOn": 18}, 14),
    ],
)
def test_invalid_command_never_classified_as_missing_capability(engine, command, code):
    with MongoClient(engine(), mongodb_dialect="9.0") as client:
        with pytest.raises(OperationFailure) as caught:
            client.example.command(command)
        assert caught.value.code == code
        assert unsupported_capability(caught.value) is None


@pytest.mark.parametrize(
    ["options", "code"],
    [
        ({"allUsers": True}, 115),
        ({"truncateOps": True}, 115),
        ({"allUsers": 1}, 14),
        ({"idleThreads": True}, 40415),
        ({"targetAllNodes": True}, 9),
    ],
)
def test_current_op_classification_requires_valid_admin_options(options, code):
    with MongoClient(mongodb_dialect="9.0") as client:
        with pytest.raises(OperationFailure) as caught:
            client.admin.command(
                {"aggregate": 1, "pipeline": [{"$currentOp": options}], "cursor": {}}
            )
        assert caught.value.code == code
        assert (unsupported_capability(caught.value) is not None) == (
            code == COMMAND_NOT_SUPPORTED
        )


@pytest.mark.parametrize(
    ["destination", "code"],
    [
        (34, 16990),
        ("", 73),
        ("system.users", 17385),
        ({"db": "dst"}, 40414),
        ({"db": "dst", "coll": 15}, 14),
        ({"coll": "x", "db": "dst", "foo": 3}, 40415),
        ({"db": "dst", "coll": "results"}, COMMAND_NOT_SUPPORTED),
        ({"db": "dst", "coll": "x", "timeseries": {}}, COMMAND_NOT_SUPPORTED),
        ("bad$name", COMMAND_NOT_SUPPORTED),
    ],
)
def test_out_destination_is_validated_before_classification(destination, code):
    with MongoClient() as client:
        with pytest.raises(OperationFailure) as caught:
            client.example.items.aggregate([{"$out": destination}]).to_list()
        assert caught.value.code == code
        expected = destination == {"db": "dst", "coll": "results"}
        assert (unsupported_capability(caught.value) is not None) == expected


@pytest.mark.parametrize(
    ["command", "code"],
    [
        (
            {
                "aggregate": 1,
                "pipeline": [{"$currentOp": {}}],
                "cursor": {"batchSize": "x"},
            },
            14,
        ),
        (
            {
                "aggregate": 1,
                "pipeline": [{"$currentOp": {}}, {"$unknown": 1}],
                "cursor": {},
            },
            None,
        ),
        (
            {
                "aggregate": 1,
                "pipeline": [{"$currentOp": {}}],
                "cursor": {},
                "badOption": 1,
            },
            None,
        ),
        ({"find": "x", "returnKey": True, "tailable": "bad"}, None),
        ({"create": "v", "viewOn": "s", "unknownOption": 1}, None),
        (
            {"create": "v", "viewOn": "s", "pipeline": [{"$unknown": 1}]},
            None,
        ),
    ],
)
def test_unvalidated_compound_request_cannot_be_skipped_as_a_capability(command, code):
    with MongoClient(mongodb_dialect="9.0") as client:
        with pytest.raises(OperationFailure) as caught:
            client.admin.command(command)
        if code is not None:
            assert caught.value.code == code
        assert unsupported_capability(caught.value) is None
