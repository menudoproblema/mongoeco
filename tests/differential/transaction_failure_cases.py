"""Observe command admission, statement failure and subsequent transaction state."""


def _observe(call):
    try:
        call()
    except Exception as error:
        return [
            getattr(error, "code", None),
            error.has_error_label("TransientTransactionError"),
        ]
    return [0, False]


def transaction_failure_states(collection):
    db = collection.database
    client = getattr(collection, "_client", None)
    if client is None:
        client = db.client
    cases = {}
    for mode in (
        "inc",
        "modifier",
        "filter",
        "duplicate",
        "count",
        "count_documents",
        "index",
        "repeat_index",
        "empty_index",
        "new_index",
        "staged_index",
        "command_update",
        "command_find",
        "new_empty",
        "new_twice",
    ):
        cases[mode] = _transaction_case(collection, client, mode)
    return cases


def _transaction_case(collection, client, mode):
    db = collection.database
    coll = db[collection.name + "_" + mode]
    coll.drop()
    if mode == "empty_index":
        db.create_collection(coll.name)
    elif mode not in {"new_index", "staged_index", "new_empty", "new_twice"}:
        coll.insert_one({"_id": 1, "v": "text"})
    if mode == "repeat_index":
        coll.create_index("v")
    # A separate collection records whether an earlier write really committed.
    with client.start_session() as session:
        session.start_transaction()
        collection.insert_one({"_id": mode}, session=session)
        if mode == "new_empty":
            db.command({"create": coll.name}, session=session)
        elif mode == "new_twice":
            coll.create_index("other", session=session)
        if mode == "staged_index":
            coll.insert_one({"_id": 1}, session=session)
        if mode in {
            "index",
            "repeat_index",
            "empty_index",
            "new_index",
            "staged_index",
            "new_empty",
            "new_twice",
        }:

            def action():
                return coll.create_index("v", session=session)
        elif mode == "command_update":

            def action():
                reply = db.command(
                    {
                        "update": coll.name,
                        "updates": [{"q": {"_id": 1}, "u": {"$inc": {"v": 1}}}],
                    },
                    session=session,
                )
                return reply["writeErrors"][0]["code"]
        else:
            actions = {
                "inc": lambda: coll.update_one({}, {"$inc": {"v": 1}}, session=session),
                "modifier": lambda: coll.update_one(
                    {}, {"$bogus": {"x": 1}}, session=session
                ),
                "filter": lambda: list(
                    coll.find({"v": {"$bogus": 1}}, session=session)
                ),
                "duplicate": lambda: coll.insert_one({"_id": 1}, session=session),
                "count": lambda: db.command({"count": coll.name}, session=session),
                "count_documents": lambda: coll.count_documents({}, session=session),
                "command_find": lambda: db.command(
                    {"find": coll.name, "filter": {"v": {"$bogus": 1}}}, session=session
                ),
            }
            action = actions[mode]
        first = [action(), False] if mode == "command_update" else _observe(action)
        following = _observe(
            lambda: collection.insert_one({"_id": mode + "_next"}, session=session)
        )
        commit = _observe(session.commit_transaction)
    return {
        "first": first,
        "next": following,
        "commit": commit,
        "visible": collection.count_documents({"_id": {"$in": [mode, mode + "_next"]}}),
        "index": "v_1" in coll.index_information(),
    }
