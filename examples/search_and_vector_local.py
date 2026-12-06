from __future__ import annotations

import datetime

from mongoeco import MongoClient
from mongoeco.engines.sqlite import SQLiteEngine
from mongoeco.types import CodecOptions, UuidRepresentation
from _demo_support import (
    LOCAL_SEARCH_DOCUMENTS,
    build_content_search_index,
    build_vector_index,
    create_demo_search_indexes,
    demo_database_path,
    load_demo_documents,
)


def main() -> None:
    database_path = demo_database_path("mongoeco-search-example.db")

    codec_options = CodecOptions(uuid_representation=UuidRepresentation.STANDARD)
    with MongoClient(SQLiteEngine(database_path), codec_options=codec_options) as client:
        collection = client.demo.docs

        load_demo_documents(collection, LOCAL_SEARCH_DOCUMENTS)
        create_demo_search_indexes(
            collection,
            [
                build_content_search_index(name="content_search"),
                build_vector_index(name="embedding_search"),
            ],
        )

        exact_phrase_results = collection.aggregate(
            [
                {
                    "$search": {
                        "index": "content_search",
                        "phrase": {
                            "query": "Ada designed local search patterns",
                            "path": "body",
                        },
                    }
                },
                {"$project": {"_id": 1, "title": 1, "body": 1}},
            ]
        ).to_list()
        print("$search phrase exact results:", exact_phrase_results)

        slop_phrase_results = collection.aggregate(
            [
                {
                    "$search": {
                        "index": "content_search",
                        "phrase": {
                            "query": "Ada designed local search patterns",
                            "path": "body",
                            "slop": 2,
                        },
                    }
                },
                {"$project": {"_id": 1, "title": 1, "body": 1}},
            ]
        ).to_list()
        print("$search phrase with slop results:", slop_phrase_results)
        slop_explain = collection.aggregate(
            [
                {
                    "$search": {
                        "index": "content_search",
                        "phrase": {
                            "query": "Ada designed local search patterns",
                            "path": "body",
                            "slop": 2,
                        },
                    }
                }
            ]
        ).explain()
        print(
            "$search phrase with slop explain:",
            slop_explain["engine_plan"]["details"]["slop"],
            slop_explain["engine_plan"]["details"]["backend"],
            slop_explain["engine_plan"]["details"].get("postCandidateValidationRequired"),
        )

        contributor_results = collection.aggregate(
            [
                {
                    "$search": {
                        "index": "content_search",
                        "text": {
                            "query": "Ada",
                            "path": "contributors.name",
                        },
                    }
                },
                {"$project": {"_id": 1, "title": 1, "contributors": 1}},
            ]
        ).to_list()
        print(
            "$search embeddedDocuments contributor results:",
            contributor_results,
        )

        contributor_parent_results = collection.aggregate(
            [
                {
                    "$search": {
                        "index": "content_search",
                        "text": {
                            "query": "Ada",
                            "path": "contributors",
                        },
                    }
                },
                {"$project": {"_id": 1, "title": 1}},
            ]
        ).to_list()
        print(
            "$search embeddedDocuments parent-path results:",
            contributor_parent_results,
        )

        contributor_autocomplete_results = collection.aggregate(
            [
                {
                    "$search": {
                        "index": "content_search",
                        "autocomplete": {
                            "query": "Ada Lo",
                            "path": "contributors",
                        },
                    }
                },
                {"$project": {"_id": 1, "title": 1}},
            ]
        ).to_list()
        print(
            "$search embeddedDocuments parent-path autocomplete results:",
            contributor_autocomplete_results,
        )
        contributor_autocomplete_explain = collection.aggregate(
            [
                {
                    "$search": {
                        "index": "content_search",
                        "autocomplete": {
                            "query": "Ada Lo",
                            "path": "contributors",
                        },
                    }
                }
            ]
        ).explain()
        print(
            "$search embeddedDocuments parent-path autocomplete explain:",
            contributor_autocomplete_explain["engine_plan"]["details"]["pathSummary"],
        )
        print(
            "$search embeddedDocuments parent-path autocomplete semantics:",
            contributor_autocomplete_explain["engine_plan"]["details"]["querySemantics"],
        )
        contributor_sequential_autocomplete_results = collection.aggregate(
            [
                {
                    "$search": {
                        "index": "content_search",
                        "autocomplete": {
                            "query": "Ada Lo",
                            "path": "contributors",
                            "tokenOrder": "sequential",
                        },
                    }
                },
                {"$project": {"_id": 1, "title": 1}},
            ]
        ).to_list()
        print(
            "$search embeddedDocuments parent-path sequential autocomplete results:",
            contributor_sequential_autocomplete_results,
        )

        contributor_equals_results = collection.aggregate(
            [
                {
                    "$search": {
                        "index": "content_search",
                        "equals": {
                            "path": "contributors.verified",
                            "value": True,
                        },
                    }
                },
                {"$project": {"_id": 1, "title": 1}},
            ]
        ).to_list()
        print(
            "$search embeddedDocuments equals results:",
            contributor_equals_results,
        )
        contributor_equals_explain = collection.aggregate(
            [
                {
                    "$search": {
                        "index": "content_search",
                        "equals": {
                            "path": "contributors.verified",
                            "value": True,
                        },
                    }
                }
            ]
        ).explain()
        print(
            "$search embeddedDocuments equals explain:",
            contributor_equals_explain["engine_plan"]["details"]["pathSummary"],
        )

        contributor_near_results = collection.aggregate(
            [
                {
                    "$search": {
                        "index": "content_search",
                        "near": {
                            "path": "contributors.impact",
                            "origin": 8,
                            "pivot": 3,
                        },
                    }
                },
                {"$project": {"_id": 1, "title": 1, "contributors": 1}},
            ]
        ).to_list()
        print(
            "$search embeddedDocuments near results:",
            contributor_near_results,
        )

        nested_document_results = collection.aggregate(
            [
                {
                    "$search": {
                        "index": "content_search",
                        "text": {
                            "query": "Local",
                            "path": "metadata.topic",
                        },
                    }
                },
                {"$project": {"_id": 1, "title": 1, "metadata": 1}},
            ]
        ).to_list()
        print(
            "$search document mapping metadata results:",
            nested_document_results,
        )

        nested_document_parent_results = collection.aggregate(
            [
                {
                    "$search": {
                        "index": "content_search",
                        "text": {
                            "query": "Local",
                            "path": "metadata",
                        },
                    }
                },
                {"$project": {"_id": 1, "title": 1, "metadata": 1}},
            ]
        ).to_list()
        print(
            "$search document parent-path results:",
            nested_document_parent_results,
        )

        nested_document_wildcard_results = collection.aggregate(
            [
                {
                    "$search": {
                        "index": "content_search",
                        "wildcard": {
                            "query": "*search*",
                            "path": "metadata",
                        },
                    }
                },
                {"$project": {"_id": 1, "title": 1, "metadata": 1}},
            ]
        ).to_list()
        print(
            "$search document parent-path wildcard results:",
            nested_document_wildcard_results,
        )

        contributor_regex_results = collection.aggregate(
            [
                {
                    "$search": {
                        "index": "content_search",
                        "regex": {
                            "query": "Charles.*",
                            "path": "contributors",
                        },
                    }
                },
                {"$project": {"_id": 1, "title": 1, "contributors": 1}},
            ]
        ).to_list()
        print(
            "$search embeddedDocuments parent-path regex results:",
            contributor_regex_results,
        )
        contributor_regex_explain = collection.aggregate(
            [
                {
                    "$search": {
                        "index": "content_search",
                        "regex": {
                            "query": "charles.*",
                            "path": "contributors",
                            "flags": "i",
                        },
                    }
                }
            ]
        ).explain()
        print(
            "$search embeddedDocuments parent-path regex semantics:",
            contributor_regex_explain["engine_plan"]["details"]["querySemantics"],
        )

        nested_document_exists_results = collection.aggregate(
            [
                {
                    "$search": {
                        "index": "content_search",
                        "exists": {
                            "path": "metadata",
                        },
                    }
                },
                {"$project": {"_id": 1, "title": 1, "metadata": 1}},
            ]
        ).to_list()
        print(
            "$search document parent-path exists results:",
            nested_document_exists_results,
        )

        embedded_exists_results = collection.aggregate(
            [
                {
                    "$search": {
                        "index": "content_search",
                        "exists": {
                            "path": "contributors",
                        },
                    }
                },
                {"$project": {"_id": 1, "title": 1, "contributors": 1}},
            ]
        ).to_list()
        print(
            "$search embeddedDocuments parent-path exists results:",
            embedded_exists_results,
        )

        near_results = collection.aggregate(
            [
                {
                    "$search": {
                        "index": "content_search",
                        "near": {
                            "path": "score",
                            "origin": 10,
                            "pivot": 2,
                        },
                    }
                },
                {"$project": {"_id": 1, "title": 1, "score": 1}},
            ]
        ).to_list()
        print("$search near results:", near_results)
        near_explain = collection.aggregate(
            [
                {
                    "$search": {
                        "index": "content_search",
                        "near": {
                            "path": "score",
                            "origin": 10,
                            "pivot": 2,
                        },
                    }
                }
            ]
        ).explain()
        print(
            "$search near explain:",
            near_explain["engine_plan"]["details"]["originKind"],
            near_explain["engine_plan"]["details"]["ranking"]["scoreFormula"],
            near_explain["engine_plan"]["details"]["pathSummary"],
            near_explain["engine_plan"]["details"]["querySemantics"],
        )

        near_date_results = collection.aggregate(
            [
                {
                    "$search": {
                        "index": "content_search",
                        "near": {
                            "path": "metadata.publishedAt",
                            "origin": datetime.datetime(2024, 1, 15, tzinfo=datetime.UTC),
                            "pivot": 10 * 86400,
                        },
                    }
                },
                {"$project": {"_id": 1, "title": 1, "metadata": 1}},
            ]
        ).to_list()
        print("$search date near results:", near_date_results)
        near_date_explain = collection.aggregate(
            [
                {
                    "$search": {
                        "index": "content_search",
                        "near": {
                            "path": "metadata.publishedAt",
                            "origin": datetime.datetime(2024, 1, 15, tzinfo=datetime.UTC),
                            "pivot": 10 * 86400,
                        },
                    }
                }
            ]
        ).explain()
        print(
            "$search date near explain:",
            near_date_explain["engine_plan"]["details"]["originKind"],
            near_date_explain["engine_plan"]["details"]["pathSummary"],
        )

        score_range_explain = collection.aggregate(
            [
                {
                    "$search": {
                        "index": "content_search",
                        "range": {
                            "path": "score",
                            "gte": 9,
                            "lte": 10,
                        },
                    }
                }
            ]
        ).explain()
        print(
            "$search range explain:",
            score_range_explain["engine_plan"]["details"]["range"],
            score_range_explain["engine_plan"]["details"]["pathSummary"],
        )
        advanced_search_results = collection.aggregate(
            [
                {
                    "$search": {
                        "index": "content_search",
                        "text": {
                            "query": "Ada",
                            "path": ["title", "body"],
                        },
                        "count": {"type": "total"},
                        "highlight": {
                            "path": ["title", "body"],
                            "maxChars": 40,
                        },
                        "facet": {
                            "path": "metadata.series",
                            "numBuckets": 5,
                        },
                    }
                },
                {"$project": {"_id": 1, "title": 1, "searchHighlights": 1}},
            ]
        ).to_list()
        print("$search count/highlight/facet results:", advanced_search_results)
        advanced_search_explain = collection.aggregate(
            [
                {
                    "$search": {
                        "index": "content_search",
                        "text": {
                            "query": "Ada",
                            "path": ["title", "body"],
                        },
                        "count": {"type": "total"},
                        "highlight": {
                            "path": ["title", "body"],
                            "maxChars": 40,
                        },
                        "facet": {
                            "path": "metadata.series",
                            "numBuckets": 5,
                        },
                    }
                }
            ]
        ).explain()
        print(
            "$search count/highlight/facet explain:",
            advanced_search_explain["engine_plan"]["details"]["stageOptions"],
            advanced_search_explain["engine_plan"]["details"]["countPreview"],
            advanced_search_explain["engine_plan"]["details"]["facetPreview"],
            advanced_search_explain["engine_plan"]["details"]["highlightPreview"],
        )

        search_results = collection.aggregate(
            [
                {
                    "$search": {
                        "index": "content_search",
                        "compound": {
                            "must": [
                                {
                                    "phrase": {
                                        "query": "Ada algorithms",
                                        "path": "title",
                                    }
                                }
                            ],
                            "filter": [
                                {"in": {"path": "kind", "value": ["note", "reference"]}},
                                {"equals": {"path": "published", "value": True}},
                                {"range": {"path": "score", "gte": 9}},
                                {"equals": {"path": "contributors.verified", "value": True}},
                            ],
                            "should": [
                                {
                                    "phrase": {
                                        "query": "Ada designed local search patterns",
                                        "path": "body",
                                        "slop": 2,
                                    }
                                },
                                {
                                    "near": {
                                        "path": "score",
                                        "origin": 10,
                                        "pivot": 2,
                                    }
                                },
                                {
                                    "text": {
                                        "query": "Ada",
                                        "path": "contributors.name",
                                    }
                                },
                                {
                                    "near": {
                                        "path": "contributors.impact",
                                        "origin": 8,
                                        "pivot": 3,
                                    }
                                },
                                {"exists": {"path": "summary"}},
                                {"regex": {"query": "Algorithm.*", "path": "summary"}},
                            ],
                        },
                    }
                },
                {
                    "$project": {
                        "_id": 1,
                        "title": 1,
                        "published": 1,
                        "score": 1,
                        "summary": 1,
                        "body": 1,
                    }
                },
            ]
        ).to_list()
        print(
            "$search compound phrase + equals + in + range + near + exists + regex results:",
            search_results,
        )
        search_explain = collection.aggregate(
            [
                {
                    "$search": {
                        "index": "content_search",
                        "compound": {
                            "must": [
                                {
                                    "phrase": {
                                        "query": "Ada algorithms",
                                        "path": "title",
                                    }
                                }
                            ],
                            "filter": [
                                {"in": {"path": "kind", "value": ["note", "reference"]}},
                                {"equals": {"path": "published", "value": True}},
                                {"range": {"path": "score", "gte": 9}},
                                {"equals": {"path": "contributors.verified", "value": True}},
                            ],
                            "should": [
                                {
                                    "phrase": {
                                        "query": "Ada designed local search patterns",
                                        "path": "body",
                                        "slop": 2,
                                    }
                                },
                                {
                                    "near": {
                                        "path": "score",
                                        "origin": 10,
                                        "pivot": 2,
                                    }
                                },
                                {
                                    "text": {
                                        "query": "Ada",
                                        "path": "contributors.name",
                                    }
                                },
                                {
                                    "near": {
                                        "path": "contributors.impact",
                                        "origin": 8,
                                        "pivot": 3,
                                    }
                                },
                                {"exists": {"path": "summary"}},
                                {"regex": {"query": "Algorithm.*", "path": "summary"}},
                            ],
                        },
                    }
                }
            ]
        ).explain()
        print("$search compound explain operator:", search_explain["engine_plan"]["details"]["queryOperator"])
        print("$search compound explain should operators:", search_explain["engine_plan"]["details"]["compound"]["shouldOperators"])
        print("$search compound explain paths:", search_explain["engine_plan"]["details"]["pathSummary"])
        print(
            "$search compound explain embedded paths:",
            search_explain["engine_plan"]["details"]["pathSummary"]["embeddedPaths"],
            search_explain["engine_plan"]["details"]["pathSummary"]["embeddedPathSections"],
        )
        print(
            "$search compound explain resolved leaf paths:",
            search_explain["engine_plan"]["details"]["pathSummary"]["resolvedTextualLeafPaths"],
            search_explain["engine_plan"]["details"]["pathSummary"]["resolvedScalarLeafPaths"],
        )
        print("$search compound explain ranking:", search_explain["engine_plan"]["details"]["ranking"])

        vector_results = collection.aggregate(
            [
                {
                    "$vectorSearch": {
                        "index": "embedding_search",
                        "path": "embedding",
                        "queryVector": [1.0, 0.0, 0.0],
                        "numCandidates": 10,
                        "limit": 2,
                        "filter": {
                            "$and": [
                                {"kind": {"$in": ["note", "reference"]}},
                                {"score": {"$gte": 9}},
                                {"title": {"$regex": "Ada"}},
                            ]
                        },
                    }
                },
                {
                    "$project": {
                        "_id": 1,
                        "title": 1,
                        "score": 1,
                        "vectorScore": {"$meta": "vectorSearchScore"},
                    }
                },
                {"$sort": {"vectorScore": -1, "_id": 1}},
            ]
        ).to_list()
        print("$vectorSearch results:", vector_results)
        vector_explain = collection.aggregate(
            [
                {
                    "$vectorSearch": {
                        "index": "embedding_search",
                        "path": "embedding",
                        "queryVector": [1.0, 0.0, 0.0],
                        "numCandidates": 10,
                        "limit": 2,
                        "filter": {
                            "$and": [
                                {"kind": {"$in": ["note", "reference"]}},
                                {"score": {"$gte": 9}},
                                {"title": {"$regex": "Ada"}},
                            ]
                        },
                    }
                }
            ]
        ).explain()
        details = vector_explain["engine_plan"]["details"]
        print("$vectorSearch similarity:", details["similarity"])
        print("$vectorSearch mode:", details["mode"])
        print(
            "$vectorSearch numCandidates requested/evaluated:",
            details["candidatesRequested"],
            details["candidatesEvaluated"],
        )
        print("$vectorSearch fallback:", details["exactFallbackReason"])
        print("$vectorSearch prefilter:", details["vectorFilterPrefilter"])
        print("$vectorSearch residual:", details["vectorFilterResidual"])


if __name__ == "__main__":
    main()
