import json

from mongoeco import MongoClient
from mongoeco.cxp.exchange import load_mongodb_catalog, load_mongodb_profile
from mongoeco.engines.memory import MemoryEngine


def main() -> None:
    catalog = load_mongodb_catalog()
    print("Catalog identity", catalog.payload["identity"])
    print("Catalog SHA-256", catalog.sha256)
    print("Core profile requirements")
    print(json.dumps(load_mongodb_profile("mongodb-core").payload["requirement"], indent=2))

    print("Selected operations in the catalog")
    for capability in catalog.payload["capabilities"]:
        for operation in capability["operations"]:
            if operation["name"] in {"find", "update_one", "aggregate"}:
                print(capability["name"], json.dumps(operation, indent=2))

    with MongoClient(MemoryEngine()) as client:
        items = client.demo.items
        items.insert_many([{"_id": 1, "score": 8}, {"_id": 2, "score": 3}])
        predicate = {"score": {"$gte": 8}}
        reads = items.find(predicate).explain()["cxp"]
        print("Installed provider profile verdicts")
        print(json.dumps(reads["profileVerdicts"], indent=2))
        if reads["profileVerdicts"]["mongodb-core"] == "compatible":
            print("Matching items", items.find(predicate).to_list())
        print("Find projection", json.dumps(reads, indent=2))
        aggregate = items.aggregate([{"$match": predicate}]).explain()["cxp"]
        print("Aggregate projection", json.dumps(aggregate, indent=2))


if __name__ == "__main__":
    main()
