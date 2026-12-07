from mongoeco import MongoClient, SearchIndexModel
from mongoeco.engines import SQLiteEngine, _sqlite_search_runtime


def test_sqlite_search_collectors_share_snapshot_across_clients(tmp_path, monkeypatch):
    path = str(tmp_path / "collectors.sqlite")
    with (
        MongoClient(SQLiteEngine(path)) as reader,
        MongoClient(SQLiteEngine(path)) as writer,
    ):
        items = reader.db.items
        documents = [{"_id": i, "title": "Ada", "kind": "old"} for i in range(2)]
        items.insert_many(documents)
        items.create_search_index(
            SearchIndexModel(
                {
                    "mappings": {
                        "dynamic": False,
                        "fields": {
                            "title": {"type": "string"},
                            "kind": {"type": "token"},
                        },
                    }
                },
                name="by_text",
            ),
        )
        pipeline = [
            {
                "$searchMeta": {
                    "index": "by_text",
                    "text": {"query": "ada", "path": "title"},
                    "count": {"type": "total"},
                    "facet": {"path": "kind", "type": "token"},
                }
            }
        ]
        (before,) = items.aggregate(pipeline)
        assert before["count"] == {"total": 2, "exact": True}
        assert before["facet"]["buckets"] == [{"value": "old", "count": 2}]
        collect = _sqlite_search_runtime._collect_sqlite_search_facets

        def commit_before_reading_buckets(*args, **kwargs):
            result = writer.db.items.update_many(
                {}, {"$set": {"title": "Other", "kind": "new"}}
            )
            assert result.modified_count == len(documents)
            return collect(*args, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(
                _sqlite_search_runtime,
                "_collect_sqlite_search_facets",
                commit_before_reading_buckets,
            )
            (during,) = items.aggregate(pipeline)
        assert during == before
        (after,) = items.aggregate(pipeline)
        assert after["count"] == {"total": 0, "exact": True}
        assert after["facet"]["buckets"] == []
