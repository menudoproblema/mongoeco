"""Results and physical effects of public unacknowledged writes."""

from functools import partial


try:
    from pymongo import InsertOne
except ImportError:
    from mongoeco.types import InsertOne


def _observe(method, *args, **kwargs):
    try:
        return method(*args, **kwargs)
    except Exception as error:
        return type(error).__name__


def _write_result(result, fields):
    return {
        "acknowledged": result.acknowledged,
        **{field: _observe(getattr, result, field) for field in fields},
    }


def collection_write_concern(collection):
    concern = type(collection.write_concern)
    db = collection.database.with_options(write_concern=concern(w=0))
    coll = db[collection.name]
    query = {"_id": 0}
    update = {"$inc": {"v": 1}}
    counters = ("matched_count", "modified_count", "upserted_id")
    output = {"journal": _observe(concern, w=0, j=True)}
    for method in (coll.update_one, coll.update_many, coll.replace_one):
        change = {"v": 10} if method.__name__ == "replace_one" else update
        output[method.__name__] = _write_result(method(query, change), counters)
    output["acknowledged_update"] = _write_result(
        coll.with_options(write_concern=concern(w=1)).update_one(query, update),
        counters,
    )
    for method in (coll.delete_one, coll.delete_many):
        output[method.__name__] = _write_result(
            method({"_id": "absent"}), ("deleted_count",)
        )
    for ordered in (True, False):
        ids = [f"first-{ordered}", 0, f"last-{ordered}"]
        result = coll.bulk_write([InsertOne({"_id": i}) for i in ids], ordered=ordered)
        output[f"bulk-{ordered}"] = _write_result(
            result,
            (
                "inserted_count",
                "matched_count",
                "modified_count",
                "deleted_count",
                "upserted_count",
                "upserted_ids",
                "bulk_api_result",
            ),
        )
    output["invalid_filter"] = _observe(coll.delete_many, [])
    output["invalid_change"] = _observe(coll.update_one, {}, {"v": 12})
    output["collation"] = _observe(
        coll.delete_one, query, collation={"locale": "simple"}
    )
    output["array_filters"] = _observe(coll.update_one, query, update, array_filters=[])
    output["bypass"] = _observe(
        coll.bulk_write, [InsertOne({"_id": "bypass"})], bypass_document_validation=True
    )
    output["invalid_increment"] = _write_result(
        coll.update_one(query, {"$inc": {"v": "text"}}), counters
    )
    for label, method in (
        (
            "find_update",
            partial(coll.find_one_and_update, query, update, return_document=True),
        ),
        ("find_replace", partial(coll.find_one_and_replace, query, {"v": 100})),
        ("find_delete", partial(coll.find_one_and_delete, query)),
    ):
        output[label] = method()
    output["documents"] = sorted(
        (str(row["_id"]), row.get("v")) for row in collection.find()
    )
    return output
