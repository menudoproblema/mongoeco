"""Observe transaction admission, execution and individual write errors."""


def transaction_statement_effects(collection):
    db = collection.database
    client = getattr(collection, "_client", None) or db.client
    output = {}
    for case in (
        "ordered",
        "unordered",
        "singleton",
        "divide",
        "later_batch",
        "convert",
        "out",
        "array_id",
        "upsert_id",
        "stage_shape",
        "raw_stage_shape",
        "late_stage_shape",
        "stage_name",
        "stage_argument",
        "missing_documents",
        "missing_documents_bad_order",
        "insert_shape",
        "insert_item",
        "distinct",
        "empty_command",
        "drop_command",
        "rename_command",
    ):
        coll = db[collection.name + "_" + case]
        db.create_collection(coll.name, validator={"valid": True})
        coll.insert_many(
            [{"_id": i, "v": v, "valid": True} for i, v in enumerate([2, 1, 0])]
        )
        coll.create_index("v")
        with client.start_session() as session:
            session.start_transaction()
            collection.insert_one({"_id": case}, session=session)
            failed = _observe(_statement, case, coll, session, client)
            following = _observe(
                collection.insert_one, {"_id": case + "_next"}, session=session
            )
            commit = _observe(session.commit_transaction)
        output[case] = {
            "statement": failed,
            "next": following,
            "commit": commit,
            "visible": collection.count_documents(
                {"_id": {"$in": [case, case + "_next"]}}
            ),
            "rows": coll.count_documents({}),
            "index": "v_1" in coll.index_information(),
        }
    return output


def _observe(call, *args, **kwargs):
    try:
        reply = call(*args, **kwargs)
    except Exception as error:
        details = getattr(error, "details", None) or {}
        if "writeErrors" in details:
            return [type(error).__name__, _write_errors(details), details["nInserted"]]
        return [type(error).__name__, getattr(error, "code", None)]
    if isinstance(reply, dict) and "writeErrors" in reply:
        return ["reply", _write_errors(reply), reply["n"]]
    return ["ok"]


def _write_errors(reply):
    return [[entry["index"], entry["code"]] for entry in reply["writeErrors"]]


def _statement(case, coll, session, client):
    db = coll.database
    documents = [{"_id": 8, "valid": True}, {"_id": 9}]
    if case in {"ordered", "unordered", "singleton"}:
        return coll.insert_many(
            documents[1:] if case == "singleton" else documents,
            ordered=case != "unordered",
            session=session,
        )
    divide = {"$project": {"v": {"$divide": [1, "$v"]}}}
    malformed_stage = {"$limit": 1, "$out": "tmp"}
    pipelines = {
        "divide": [divide],
        "later_batch": [divide],
        "convert": [{"$project": {"v": {"$toInt": "invalid"}}}],
        "out": [{"$out": coll.name + "_out"}],
        "stage_shape": [malformed_stage],
        "late_stage_shape": [{"$out": "tmp"}, malformed_stage],
        "stage_name": [{"$unknown": 1}, {"$out": "tmp"}],
        "stage_argument": [{"$limit": "bad"}, {"$out": "tmp"}],
    }
    if case in pipelines:
        options = {"batchSize": 1} if case == "later_batch" else {}
        return list(coll.aggregate(pipelines[case], session=session, **options))
    if case == "array_id":
        return coll.insert_one({"_id": [], "valid": True}, session=session)
    if case == "upsert_id":
        return coll.replace_one(
            {"_id": "missing"},
            {"_id": "other", "valid": True},
            upsert=True,
            session=session,
        )
    if case == "rename_command":
        return client.admin.command(
            {"renameCollection": coll.full_name, "to": coll.full_name + "_new"},
            session=session,
        )
    commands = {
        "raw_stage_shape": {
            "aggregate": coll.name, "pipeline": [malformed_stage], "cursor": {}
        },
        "missing_documents": {"insert": coll.name},
        "missing_documents_bad_order": {"insert": coll.name, "ordered": "bad"},
        "insert_shape": {"insert": coll.name, "documents": documents, "ordered": "bad"},
        "insert_item": {"insert": coll.name, "documents": [{"_id": [], "valid": True}]},
        "distinct": {"distinct": coll.name, "key": "v", "query": {"v": {"$bad": 1}}},
        "empty_command": {},
        "drop_command": {"drop": coll.name},
    }
    return db.command(commands[case], session=session)
