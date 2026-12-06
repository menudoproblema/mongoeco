"""Vector candidates, catalog and public scores use the same file snapshot."""

from mongoeco import MongoClient, SearchIndexModel
from mongoeco.engines import SQLiteEngine, _sqlite_search_runtime as runtime


def test_vector_cache_follows_file_commits_and_preserves_open_snapshot(
    tmp_path, monkeypatch
):
    path = str(tmp_path / "vector.db")
    builds = []
    build = runtime.build_sqlite_vector_backend

    def observe(**kwargs):
        builds.append(len(kwargs["documents"]))
        return build(**kwargs)

    monkeypatch.setattr(runtime, "build_sqlite_vector_backend", observe)
    with (
        MongoClient(SQLiteEngine(path)) as first,
        MongoClient(SQLiteEngine(path)) as second,
        first.start_session() as session,
    ):
        coll = first.txn.vectors
        coll.insert_many([{"_id": i, "v": [0.0, float(i)]} for i in [1, 2]])
        coll.create_search_index(
            SearchIndexModel(
                {
                    "fields": [
                        {
                            "type": "vector",
                            "path": "v",
                            "numDimensions": 2,
                            "similarity": "dotProduct",
                        }
                    ]
                },
                name="v",
                type="vectorSearch",
            )
        )
        pipeline = [
            {
                "$vectorSearch": {
                    "index": "v",
                    "path": "v",
                    "queryVector": [0, 1],
                    "limit": 2,
                    "numCandidates": 10,
                }
            }
        ]

        def ids(active=None):
            return [r["_id"] for r in coll.aggregate(pipeline, session=active)]

        assert ids() == ids() == [2, 1]
        assert builds == [2]
        session.start_transaction()
        assert ids(session) == ids(session) == [2, 1]
        second.txn.vectors.insert_one({"_id": 3, "v": [0.0, 3.0]})
        assert ids(session) == [2, 1]
        session.commit_transaction()
        assert ids() == ids() == [3, 2]
        assert builds == [2, 2, 3]
        select = runtime.search_sqlite_vector_backend

        def update_after_selection(*args, **kwargs):
            hits = select(*args, **kwargs)
            second.txn.vectors.update_one({"_id": 3}, {"$set": {"v": [0.0, -3.0]}})
            return hits

        with monkeypatch.context() as patch:
            patch.setattr(
                runtime, "search_sqlite_vector_backend", update_after_selection
            )
            assert ids() == [3, 2]
        assert ids() == [2, 1]
        second.txn.vectors.delete_one({"_id": 3})
        assert ids() == [2, 1]
        assert builds == [2, 2, 3, 3, 2]
