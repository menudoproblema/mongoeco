import asyncio
import unittest


try:
    from pymongo import (
        MongoClient as PyMongoClient,
        ReturnDocument as PyMongoReturnDocument,
    )
    from pymongo.errors import OperationFailure as PyMongoOperationFailure
except Exception:  # pragma: no cover
    PyMongoClient = None
    PyMongoReturnDocument = None

from mongoeco.engines.memory import MemoryEngine
from mongoeco.engines.sqlite import SQLiteEngine
from mongoeco.wire import AsyncMongoEcoProxyServer, WireAuthUser

from tests.integration.api.admin_command_cases import (
    _COMMAND_SHAPE_REFERENCE,
    RAW_COMMAND_SHAPES,
)


@unittest.skipIf(PyMongoClient is None, "pymongo is required for wire proxy tests")
class WireProxyIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def test_sdk_retries_snapshot_conflict_and_commits_disjoint_records(self):
        async with AsyncMongoEcoProxyServer(engine=MemoryEngine()) as proxy:

            def exercise():
                with PyMongoClient(proxy.address.uri) as client:
                    coll = client.txn.docs
                    coll.insert_one({"_id": 0, "v": 0})
                    observed = []

                    def write(session):
                        observed.append(coll.find_one(0, session=session)["v"])
                        if len(observed) == 1:
                            coll.update_one({"_id": 0}, {"$inc": {"v": 1}})
                        else:
                            coll.insert_one({"_id": 2})
                        coll.update_one({"_id": 0}, {"$inc": {"v": 1}}, session=session)

                    with client.start_session() as session:
                        session.with_transaction(write)
                    self.assertEqual(observed, [0, 1])
                    self.assertEqual(list(coll.find().sort("_id")), [
                        {"_id": 0, "v": 2}, {"_id": 2}
                    ])

            await asyncio.to_thread(exercise)

    async def test_sdk_duplicate_aborts_the_transaction_and_releases_unique_keys(self):
        for factory in (MemoryEngine, SQLiteEngine):
            with self.subTest(engine=factory.__name__):
                async with AsyncMongoEcoProxyServer(engine=factory()) as proxy:

                    def exercise():
                        with PyMongoClient(proxy.address.uri) as client:
                            coll = client.txn.docs
                            coll.create_index("v", unique=True)
                            coll.insert_one({"_id": 0, "v": 0})
                            with client.start_session() as session:
                                session.start_transaction()
                                coll.insert_one({"_id": 1, "v": 1}, session=session)
                                with self.assertRaises(PyMongoOperationFailure) as dup:
                                    coll.insert_one({"_id": 2, "v": 0}, session=session)
                                self.assertEqual(dup.exception.code, 11000)
                                for operation in (
                                    lambda: coll.insert_one(
                                        {"_id": 3}, session=session
                                    ),
                                    session.commit_transaction,
                                ):
                                    with self.assertRaises(
                                        PyMongoOperationFailure
                                    ) as error:
                                        operation()
                                    self.assertEqual(error.exception.code, 251)
                                    self.assertEqual(
                                        error.exception.details["codeName"],
                                        "NoSuchTransaction",
                                    )
                                    self.assertTrue(
                                        error.exception.has_error_label(
                                            "TransientTransactionError"
                                        )
                                    )
                            self.assertEqual(list(coll.find()), [{"_id": 0, "v": 0}])
                            coll.insert_one({"_id": 1, "v": 1})

                    await asyncio.to_thread(exercise)

    async def test_sdk_authenticates_negotiated_and_explicit_password_mechanisms(self):
        username = "reader,=."
        password = "sa\u00adlt"  # noqa: S105 - RFC 4013 test input
        source = "accounts"
        users = (WireAuthUser(username, password, source),)
        async with AsyncMongoEcoProxyServer(auth_users=users) as proxy:

            def exercise():
                for mechanism, expected in (
                    (None, "SCRAM-SHA-256"),
                    ("SCRAM-SHA-256", "SCRAM-SHA-256"),
                    ("SCRAM-SHA-1", "SCRAM-SHA-1"),
                    ("PLAIN", "PLAIN"),
                ):
                    with self.subTest(mechanism=mechanism):
                        options = {"authMechanism": mechanism} if mechanism else {}
                        with PyMongoClient(
                            proxy.address.uri,
                            username=username,
                            password=password,
                            authSource=source,
                            serverSelectionTimeoutMS=3000,
                            **options,
                        ) as client:
                            mechs = client.admin.command(
                                "hello", saslSupportedMechs=f"{source}.{username}"
                            )
                            self.assertEqual(
                                mechs["saslSupportedMechs"],
                                ["SCRAM-SHA-256", "SCRAM-SHA-1"],
                            )
                            status = client.admin.command("connectionStatus")
                            self.assertEqual(
                                status["authInfo"]["authenticatedUsers"],
                                [
                                    {
                                        "user": username,
                                        "db": source,
                                        "mechanism": expected,
                                    }
                                ],
                            )
                            self.assertEqual(client.admin.command("ping")["ok"], 1.0)

            await asyncio.to_thread(exercise)

    async def test_proxy_coll_mod_changes_validation_and_retains_connection(self):
        for factory in (MemoryEngine, SQLiteEngine):
            with self.subTest(engine=factory.__name__):
                async with AsyncMongoEcoProxyServer(engine=factory()) as proxy:

                    def exercise():
                        with PyMongoClient(proxy.address.uri) as client:
                            collection = client.alpha.create_collection(
                                "items", validator={"a": {"$gte": 0}}
                            )
                            collection.insert_one({"_id": 1, "a": 1})
                            result = client.alpha.command(
                                {"collMod": "items", "validator": {"a": {"$gte": 2}}}
                            )
                            self.assertEqual(result["ok"], 1.0)
                            with self.assertRaises(PyMongoOperationFailure) as error:
                                collection.update_one({"_id": 1}, {"$set": {"a": 0}})
                            self.assertEqual(error.exception.code, 121)
                            self.assertEqual(collection.find_one({"_id": 1})["a"], 1)
                            client.alpha.command(
                                {"collMod": "items", "validationLevel": "moderate"}
                            )
                            collection.update_one({"_id": 1}, {"$set": {"a": 0}})
                            self.assertEqual(collection.find_one({"_id": 1})["a"], 0)
                            self.assertEqual(
                                collection.options()["validationLevel"], "moderate"
                            )
                            self.assertEqual(client.admin.command("ping")["ok"], 1.0)

                    await asyncio.to_thread(exercise)

    async def test_proxy_coll_mod_rejects_invalid_options_without_effects(self):
        for factory in (MemoryEngine, SQLiteEngine):
            with self.subTest(engine=factory.__name__):
                async with AsyncMongoEcoProxyServer(engine=factory()) as proxy:

                    def exercise():
                        with PyMongoClient(proxy.address.uri) as client:
                            collection = client.alpha.create_collection(
                                "items", validator={"a": {"$gte": 0}}
                            )
                            collection.insert_one({"_id": 1, "a": 1})
                            before = collection.options()
                            for spec, code in (
                                ({"collMod": "items", "validationLevel": "invalid"}, 2),
                                ({"collMod": "items", "unsupported": True}, 40415),
                                ({"collMod": "absent", "validationLevel": "off"}, 26),
                            ):
                                with self.assertRaises(
                                    PyMongoOperationFailure
                                ) as error:
                                    client.alpha.command(spec)
                                self.assertEqual(error.exception.code, code)
                                self.assertEqual(collection.options(), before)
                            with self.assertRaises(PyMongoOperationFailure) as error:
                                collection.insert_one({"_id": 2, "a": -1})
                            self.assertEqual(error.exception.code, 121)
                            self.assertEqual(
                                list(collection.find()), [{"_id": 1, "a": 1}]
                            )
                            self.assertNotIn(
                                "absent", client.alpha.list_collection_names()
                            )

                    await asyncio.to_thread(exercise)

    async def test_proxy_does_not_negotiate_unsupported_wire_compression(self):
        async with AsyncMongoEcoProxyServer(engine=MemoryEngine()) as proxy:
            uri = proxy.address.uri

            def _exercise() -> tuple[float, str]:
                client = PyMongoClient(
                    uri,
                    compressors="zlib",
                    serverSelectionTimeoutMS=3000,
                    directConnection=True,
                )
                try:
                    ping = client.admin.command("ping")
                    client.alpha.events.insert_one({"kind": "uncompressed"})
                    found = client.alpha.events.find_one({"kind": "uncompressed"})
                    return ping["ok"], found["kind"]
                finally:
                    client.close()

            ok, kind = await asyncio.to_thread(_exercise)
            self.assertEqual(ok, 1.0)
            self.assertEqual(kind, "uncompressed")

    async def test_proxy_exposes_nested_create_indexes_noop_contract(self):
        async with AsyncMongoEcoProxyServer(engine=MemoryEngine()) as proxy:
            uri = proxy.address.uri

            def _exercise() -> tuple[dict, dict, str]:
                client = PyMongoClient(
                    uri,
                    serverSelectionTimeoutMS=3000,
                    directConnection=True,
                )
                try:
                    help_document = client.admin.command("listCommands")["commands"][
                        "createIndexes"
                    ]
                    result = client.alpha.command(
                        {
                            "createIndexes": "items",
                            "indexes": [
                                {
                                    "key": {"$**": 1},
                                    "name": "wild_idx",
                                    "background": True,
                                    "wildcardProjection": {"private": 0},
                                }
                            ],
                        }
                    )
                    installed = client.alpha.items.index_information()["wild_idx"]
                    try:
                        client.alpha.command(
                            {
                                "createIndexes": "items",
                                "indexes": [{"key": {"x": 1}, "unlisted": True}],
                            }
                        )
                    except Exception as error:
                        invalid = str(error)
                    else:
                        invalid = ""
                    return (
                        help_document,
                        {"result": result, "installed": installed},
                        invalid,
                    )
                finally:
                    client.close()

            help_document, outcome, invalid = await asyncio.to_thread(_exercise)
            self.assertEqual(
                help_document["supportedOptions"], ["comment", "maxTimeMS"]
            )
            self.assertIn("wildcardProjection", help_document["indexSpecFields"])
            self.assertEqual(
                help_document["acceptedNoopIndexSpecFields"],
                ["background", "wildcardProjection", "wildcard_projection"],
            )
            self.assertEqual(outcome["result"]["ok"], 1.0)
            self.assertNotIn("wildcardProjection", outcome["installed"])
            self.assertNotIn("background", outcome["installed"])
            self.assertIn("unsupported createIndexes options", invalid)

    async def test_proxy_supports_ping_insert_find_and_aggregate_through_pymongo(self):
        async with AsyncMongoEcoProxyServer(engine=MemoryEngine(), mongodb_dialect="8.0") as proxy:
            uri = proxy.address.uri

            def _exercise() -> tuple[dict, dict, list[dict]]:
                client = PyMongoClient(
                    uri,
                    serverSelectionTimeoutMS=3000,
                    directConnection=True,
                )
                try:
                    ping = client.admin.command("ping")
                    collection = client.alpha.events
                    insert_result = collection.insert_one({"kind": "view", "score": 2})
                    found = collection.find_one({"_id": insert_result.inserted_id})
                    aggregated = list(
                        collection.aggregate(
                            [
                                {"$match": {"kind": "view"}},
                                {"$project": {"_id": 0, "score": {"$add": ["$score", 1]}}},
                            ],
                            allowDiskUse=True,
                        )
                    )
                    return ping, found, aggregated
                finally:
                    client.close()

            ping, found, aggregated = await asyncio.to_thread(_exercise)

            self.assertEqual(ping["ok"], 1.0)
            self.assertEqual(found["kind"], "view")
            self.assertEqual(found["score"], 2)
            self.assertEqual(aggregated, [{"score": 3}])

    async def test_proxy_supports_get_more_batches_through_pymongo_cursor(self):
        async with AsyncMongoEcoProxyServer(engine=MemoryEngine(), mongodb_dialect="8.0") as proxy:
            uri = proxy.address.uri

            def _exercise() -> list[int]:
                client = PyMongoClient(
                    uri,
                    serverSelectionTimeoutMS=3000,
                    directConnection=True,
                )
                try:
                    collection = client.alpha.events
                    collection.insert_many(
                        [{"seq": 1}, {"seq": 2}, {"seq": 3}, {"seq": 4}]
                    )
                    return [doc["seq"] for doc in collection.find({}, sort=[("seq", 1)], batch_size=2)]
                finally:
                    client.close()

            sequences = await asyncio.to_thread(_exercise)

            self.assertEqual(sequences, [1, 2, 3, 4])

    async def test_proxy_supports_explicit_pymongo_sessions(self):
        async with AsyncMongoEcoProxyServer(engine=MemoryEngine()) as proxy:
            uri = proxy.address.uri

            def _exercise() -> tuple[str, int]:
                client = PyMongoClient(
                    uri,
                    serverSelectionTimeoutMS=3000,
                    directConnection=True,
                )
                try:
                    collection = client.alpha.events
                    with client.start_session() as session:
                        insert_result = collection.insert_one(
                            {"kind": "session", "score": 7},
                            session=session,
                        )
                        found = collection.find_one(
                            {"_id": insert_result.inserted_id},
                            session=session,
                        )
                    return found["kind"], found["score"]
                finally:
                    client.close()

            kind, score = await asyncio.to_thread(_exercise)

            self.assertEqual(kind, "session")
            self.assertEqual(score, 7)

    async def test_proxy_supports_admin_listing_stats_and_index_surfaces_through_pymongo(self):
        async with AsyncMongoEcoProxyServer(engine=MemoryEngine()) as proxy:
            uri = proxy.address.uri

            def _exercise() -> tuple[list[str], list[str], dict, dict, dict[str, dict]]:
                client = PyMongoClient(
                    uri,
                    serverSelectionTimeoutMS=3000,
                    directConnection=True,
                )
                try:
                    collection = client.alpha.events
                    collection.insert_many([{"kind": "view"}, {"kind": "click"}])
                    collection.create_index("kind", name="kind_idx")
                    collection_names = client.alpha.list_collection_names()
                    database_names = client.list_database_names()
                    coll_stats = client.alpha.command({"collStats": "events"})
                    db_stats = client.alpha.command({"dbStats": 1})
                    index_information = collection.index_information()
                    return collection_names, database_names, coll_stats, db_stats, index_information
                finally:
                    client.close()

            collection_names, database_names, coll_stats, db_stats, index_information = await asyncio.to_thread(_exercise)

            self.assertIn("events", collection_names)
            self.assertIn("alpha", database_names)
            self.assertEqual(coll_stats["ns"], "alpha.events")
            self.assertGreater(coll_stats["totalIndexSize"], 0)
            self.assertEqual(db_stats["db"], "alpha")
            self.assertGreater(db_stats["indexSize"], 0)
            self.assertIn("_id_", index_information)
            self.assertIn("kind_idx", index_information)

    async def test_proxy_supports_find_and_modify_and_index_drop_through_pymongo(self):
        async with AsyncMongoEcoProxyServer(engine=MemoryEngine()) as proxy:
            uri = proxy.address.uri

            def _exercise() -> tuple[dict, dict[str, dict]]:
                client = PyMongoClient(
                    uri,
                    serverSelectionTimeoutMS=3000,
                    directConnection=True,
                )
                try:
                    collection = client.alpha.events
                    collection.insert_one({"kind": "view", "score": 1})
                    collection.create_index("kind", name="kind_idx")
                    updated = collection.find_one_and_update(
                        {"kind": "view"},
                        {"$set": {"score": 2}},
                        return_document=PyMongoReturnDocument.AFTER,
                    )
                    collection.drop_index("kind_idx")
                    return updated, collection.index_information()
                finally:
                    client.close()

            updated, index_information = await asyncio.to_thread(_exercise)

            self.assertEqual(updated["kind"], "view")
            self.assertEqual(updated["score"], 2)
            self.assertEqual(set(index_information), {"_id_"})

    async def test_proxy_supports_count_distinct_validate_and_explain_through_pymongo_commands(self):
        async with AsyncMongoEcoProxyServer(engine=MemoryEngine()) as proxy:
            uri = proxy.address.uri

            def _exercise() -> tuple[dict, dict, dict, dict]:
                client = PyMongoClient(
                    uri,
                    serverSelectionTimeoutMS=3000,
                    directConnection=True,
                )
                try:
                    collection = client.alpha.events
                    collection.insert_many(
                        [
                            {"kind": "view", "tag": "python", "rank": 2, "expires_at": "soon"},
                            {"kind": "view", "tag": "mongodb", "rank": 1},
                            {"kind": "click", "tag": "python", "rank": 3},
                        ]
                    )
                    collection.create_index("kind", name="kind_idx")
                    collection.create_index("expires_at", name="expires_at_ttl", expireAfterSeconds=30)
                    counted = client.alpha.command(
                        {
                            "count": "events",
                            "query": {"kind": "view"},
                            "hint": "kind_idx",
                            "skip": 1,
                            "limit": 1,
                        }
                    )
                    distinct = client.alpha.command(
                        {
                            "distinct": "events",
                            "key": "tag",
                            "query": {"kind": "view"},
                            "hint": "kind_idx",
                        }
                    )
                    validated = client.alpha.command(
                        {
                            "validate": "events",
                            "full": True,
                            "comment": "wire validate",
                        }
                    )
                    explained = client.alpha.command(
                        {
                            "explain": {
                                "count": "events",
                                "query": {"kind": "view"},
                                "hint": "kind_idx",
                                "comment": "wire count explain",
                            },
                            "verbosity": "queryPlanner",
                        }
                    )
                    return counted, distinct, validated, explained
                finally:
                    client.close()

            counted, distinct, validated, explained = await asyncio.to_thread(_exercise)

            self.assertEqual(counted, {"n": 1, "ok": 1.0})
            self.assertEqual(distinct, {"values": ["python", "mongodb"], "ok": 1.0})
            self.assertEqual(validated["ns"], "alpha.events")
            self.assertTrue(validated["valid"])
            self.assertEqual(
                validated["warnings"],
                [
                    "validate full is accepted for compatibility but does not change local validation behavior",
                    "TTL index 'expires_at_ttl' on 'events.expires_at' has 1 document(s) with no date values; those documents will not expire under local TTL semantics",
                ],
            )
            self.assertEqual(explained["verbosity"], "queryPlanner")
            self.assertEqual(explained["command"], "count")
            self.assertEqual(explained["hint"], "kind_idx")
            self.assertEqual(explained["comment"], "wire count explain")
            self.assertEqual(explained["ok"], 1.0)

    async def test_proxy_supports_classic_text_query_and_text_score_through_pymongo(self):
        async with AsyncMongoEcoProxyServer(engine=MemoryEngine(), mongodb_dialect="8.0") as proxy:
            uri = proxy.address.uri

            def _exercise() -> tuple[list[dict], dict]:
                client = PyMongoClient(
                    uri,
                    serverSelectionTimeoutMS=3000,
                    directConnection=True,
                )
                try:
                    collection = client.alpha.articles
                    collection.insert_many(
                        [
                            {"_id": "1", "content": "Ada wrote the first algorithm"},
                            {"_id": "2", "content": "Grace built the first compiler"},
                        ]
                    )
                    collection.create_index([("content", "text")], name="content_text")
                    found = list(
                        collection.find(
                            {"$text": {"$search": "algorithm"}},
                            {"score": {"$meta": "textScore"}},
                            sort={"score": {"$meta": "textScore"}},
                        )
                    )
                    explained = client.alpha.command(
                        {
                            "explain": {
                                "find": "articles",
                                "filter": {"$text": {"$search": "algorithm"}},
                            }
                        }
                    )
                    return found, explained
                finally:
                    client.close()

            found, explained = await asyncio.to_thread(_exercise)

            self.assertEqual(found, [{"_id": "1", "score": 1.0}])
            self.assertEqual(explained["engine"], "memory")
            self.assertEqual(explained["strategy"], "python-text")
            self.assertIn("textQuery", explained["details"])

    async def test_proxy_supports_advanced_projection_and_hidden_indexes(self):
        async with AsyncMongoEcoProxyServer(engine=MemoryEngine(), mongodb_dialect="8.0") as proxy:
            uri = proxy.address.uri

            def _exercise() -> tuple[dict, list[dict], dict[str, dict]]:
                client = PyMongoClient(
                    uri,
                    serverSelectionTimeoutMS=3000,
                    directConnection=True,
                )
                try:
                    collection = client.alpha.schools
                    collection.insert_one(
                        {
                            "_id": "1",
                            "students": [{"school": 101, "age": 10}, {"school": 102, "age": 11}],
                            "tags": ["python", "mongo", "sqlite"],
                            "grades": [{"subject": "math", "score": 10}, {"subject": "history", "score": 8}],
                        }
                    )
                    positional = collection.find_one(
                        {"students.school": 102},
                        {"students.$": 1, "_id": 0},
                    )
                    projected = list(
                        collection.find(
                            {"_id": "1"},
                            {"tags": {"$slice": 2}, "grades": {"$elemMatch": {"subject": "history"}}, "_id": 0},
                        )
                    )
                    hidden_result = client.alpha.command(
                        {
                            "createIndexes": "schools",
                            "indexes": [{"key": {"tags": 1}, "name": "tags_hidden", "hidden": True, "background": True}],
                        }
                    )
                    try:
                        list(collection.find({"_id": "1"}, hint="tags_hidden"))
                    except Exception as exc:
                        hidden_error = str(exc)
                    else:  # pragma: no cover
                        hidden_error = None
                    return (
                        {
                            "positional": positional,
                            "projected": projected,
                            "hiddenResult": hidden_result,
                            "hiddenError": hidden_error,
                        },
                        list(collection.list_indexes()),
                        collection.index_information(),
                    )
                finally:
                    client.close()

            payload, indexes, info = await asyncio.to_thread(_exercise)

            self.assertEqual(payload["positional"], {"students": [{"school": 102, "age": 11}]})
            self.assertEqual(
                payload["projected"],
                [{"tags": ["python", "mongo"], "grades": [{"subject": "history", "score": 8}]}],
            )
            self.assertEqual(payload["hiddenResult"]["ok"], 1.0)
            self.assertIn("hint does not correspond to a usable index", payload["hiddenError"])
            self.assertIn("tags_hidden", {document["name"] for document in indexes})
            self.assertTrue(info["tags_hidden"]["hidden"])

    async def test_proxy_supports_admin_introspection_and_profile_commands_through_pymongo(self):
        async with AsyncMongoEcoProxyServer(engine=MemoryEngine(), mongodb_dialect="8.0") as proxy:
            uri = proxy.address.uri

            def _exercise() -> tuple[dict, dict, dict, dict, dict, dict, dict, dict, dict]:
                client = PyMongoClient(
                    uri,
                    serverSelectionTimeoutMS=3000,
                    directConnection=True,
                )
                try:
                    client.alpha.users.insert_many([{"_id": "1", "name": "Ada"}, {"_id": "2", "name": "Bob"}])
                    build_info = client.alpha.command("buildInfo")
                    list_commands = client.alpha.command("listCommands")
                    connection_status = client.alpha.command({"connectionStatus": 1, "showPrivileges": True})
                    server_status = client.alpha.command("serverStatus")
                    host_info = client.alpha.command("hostInfo")
                    cmd_line_opts = client.alpha.command("getCmdLineOpts")
                    whats_my_uri = client.alpha.command("whatsmyuri")
                    db_hash = client.alpha.command({"dbHash": 1, "collections": ["users"]})
                    profile_status = client.alpha.command({"profile": -1})
                    return (
                        build_info,
                        list_commands,
                        connection_status,
                        server_status,
                        host_info,
                        cmd_line_opts,
                        whats_my_uri,
                        db_hash,
                        profile_status,
                    )
                finally:
                    client.close()

            (
                build_info,
                list_commands,
                connection_status,
                server_status,
                host_info,
                cmd_line_opts,
                whats_my_uri,
                db_hash,
                profile_status,
            ) = await asyncio.to_thread(_exercise)

            self.assertEqual(build_info["version"], "8.0.0")
            self.assertIn("find", list_commands["commands"])
            self.assertIn("validate", list_commands["commands"])
            self.assertEqual(list_commands["commands"]["find"]["adminFamily"], "admin_read")
            self.assertTrue(list_commands["commands"]["find"]["supportsWire"])
            self.assertTrue(list_commands["commands"]["find"]["supportsExplain"])
            self.assertTrue(list_commands["commands"]["find"]["supportsComment"])
            self.assertIn("comment", list_commands["commands"]["find"]["supportedOptions"])
            self.assertEqual(connection_status["authInfo"]["authenticatedUsers"], [])
            self.assertEqual(connection_status["authInfo"]["authenticatedUserPrivileges"], [])
            self.assertEqual(server_status["storageEngine"]["name"], "memory")
            self.assertTrue(server_status["mongoeco"]["embedded"])
            self.assertGreaterEqual(server_status["mongoeco"]["adminCommandSurfaceCount"], 1)
            self.assertGreaterEqual(server_status["mongoeco"]["adminFamilies"]["admin_read"], 1)
            self.assertGreaterEqual(server_status["mongoeco"]["explainableCommandCount"], 1)
            self.assertIn("collation", server_status["mongoeco"])
            self.assertIn("sdam", server_status["mongoeco"])
            self.assertIn("changeStreams", server_status["mongoeco"])
            self.assertIn("hostname", host_info["system"])
            self.assertEqual(cmd_line_opts["parsed"]["net"]["bindIp"], "127.0.0.1")
            self.assertEqual(whats_my_uri["ok"], 1.0)
            self.assertRegex(whats_my_uri["you"], r"^127\.0\.0\.1:[1-9]\d*$")
            self.assertEqual(list(db_hash["collections"]), ["users"])
            self.assertEqual(len(db_hash["md5"]), 32)
            self.assertIn("was", profile_status)
            self.assertIn("level", profile_status)
            self.assertIn("entryCount", profile_status)
            self.assertIn("namespaceVisible", profile_status)
            self.assertIn("trackedDatabases", profile_status)
            self.assertIn("visibleNamespaces", profile_status)
            self.assertEqual(profile_status["ok"], 1.0)

    async def test_proxy_list_commands_distinguishes_accepted_noop_options(self):
        async with AsyncMongoEcoProxyServer(engine=MemoryEngine()) as proxy:
            uri = proxy.address.uri

            def _exercise() -> dict:
                client = PyMongoClient(
                    uri, serverSelectionTimeoutMS=3000, directConnection=True
                )
                try:
                    return client.admin.command("listCommands")["commands"]
                finally:
                    client.close()

            commands = await asyncio.to_thread(_exercise)
            self.assertEqual(len(commands), 47)
            self.assertEqual(commands["getMore"]["adminFamily"], "cursor")
            self.assertEqual(commands["saslStart"]["adminFamily"], "auth")
            self.assertEqual(
                commands["listCollections"]["acceptedNoopOptions"],
                ["authorizedCollections"],
            )
            self.assertEqual(
                commands["validate"]["acceptedNoopOptions"],
                ["background", "full", "scandata"],
            )

    async def test_proxy_rejects_invalid_introspection_command_values_through_pymongo(
        self,
    ):
        async with AsyncMongoEcoProxyServer(engine=MemoryEngine()) as proxy:
            uri = proxy.address.uri

            def _exercise() -> None:
                client = PyMongoClient(
                    uri, serverSelectionTimeoutMS=3000, directConnection=True
                )
                try:
                    for command_name in (
                        "buildInfo",
                        "getCmdLineOpts",
                        "hostInfo",
                        "listCommands",
                        "serverStatus",
                        "whatsmyuri",
                    ):
                        with self.subTest(command=command_name), self.assertRaisesRegex(
                            Exception,
                            f"wire {command_name} requires the command value 1",
                        ):
                            client.admin.command({command_name: 0})
                finally:
                    client.close()

            await asyncio.to_thread(_exercise)

    async def test_proxy_create_and_drop_preserve_namespace_on_invalid_names(self):
        async with AsyncMongoEcoProxyServer(engine=MemoryEngine()) as proxy:
            uri = proxy.address.uri

            def _exercise() -> None:
                client = PyMongoClient(
                    uri, serverSelectionTimeoutMS=3000, directConnection=True
                )
                try:
                    database = client.alpha
                    self.assertEqual(database.command({"create": "events"})["ok"], 1.0)
                    self.assertIn("events", database.list_collection_names())
                    with self.assertRaisesRegex(
                        Exception, "wire create requires a non-empty collection name"
                    ):
                        database.command({"create": ""})
                    with self.assertRaisesRegex(
                        Exception, "Invalid namespace for drop"
                    ):
                        database.command({"drop": ""})
                    self.assertIn("events", database.list_collection_names())
                    self.assertEqual(database.command({"drop": "events"})["ok"], 1.0)
                    self.assertNotIn("events", database.list_collection_names())
                finally:
                    client.close()

            await asyncio.to_thread(_exercise)

    async def test_proxy_current_op_and_kill_op_validate_operational_ids(self):
        async with AsyncMongoEcoProxyServer(engine=MemoryEngine()) as proxy:
            uri = proxy.address.uri

            def _exercise() -> None:
                client = PyMongoClient(
                    uri, serverSelectionTimeoutMS=3000, directConnection=True
                )
                try:
                    current = client.admin.command({"currentOp": 1})
                    self.assertIsInstance(current["inprog"], list)
                    kill_result = client.admin.command({"killOp": 1, "op": "missing"})
                    self.assertEqual(kill_result["numKilled"], 0)
                    with self.assertRaisesRegex(
                        Exception, "wire currentOp requires the command value 1"
                    ):
                        client.admin.command({"currentOp": 0})
                    with self.assertRaisesRegex(
                        Exception, "wire killOp requires a non-empty string op"
                    ):
                        client.admin.command({"killOp": 1, "op": ""})
                finally:
                    client.close()

            await asyncio.to_thread(_exercise)

    async def test_proxy_server_status_reports_live_local_opcounters(self):
        async with AsyncMongoEcoProxyServer(engine=MemoryEngine(), mongodb_dialect="8.0") as proxy:
            uri = proxy.address.uri

            def _exercise() -> dict:
                client = PyMongoClient(
                    uri,
                    serverSelectionTimeoutMS=3000,
                    directConnection=True,
                )
                try:
                    collection = client.alpha.events
                    collection.insert_many(
                        [
                            {"_id": "1", "seq": 1, "kind": "view"},
                            {"_id": "2", "seq": 2, "kind": "view"},
                            {"_id": "3", "seq": 3, "kind": "view"},
                        ]
                    )
                    list(collection.find({}, sort=[("seq", 1)], batch_size=1))
                    collection.find_one({"_id": "1"})
                    collection.update_one({"_id": "1"}, {"$set": {"kind": "click"}})
                    collection.delete_one({"_id": "3"})
                    list(collection.aggregate([{"$match": {"kind": "view"}}]))
                    client.alpha.command("ping")
                    return client.alpha.command("serverStatus")
                finally:
                    client.close()

            status = await asyncio.to_thread(_exercise)

            self.assertGreaterEqual(status["opcounters"]["insert"], 1)
            self.assertGreaterEqual(status["opcounters"]["query"], 1)
            self.assertGreaterEqual(status["opcounters"]["update"], 1)
            self.assertGreaterEqual(status["opcounters"]["delete"], 1)
            self.assertGreaterEqual(status["opcounters"]["getmore"], 1)
            self.assertGreaterEqual(status["opcounters"]["command"], 2)

    async def test_proxy_surfaces_database_command_shape_errors_through_pymongo(self):
        async with AsyncMongoEcoProxyServer(engine=MemoryEngine()) as proxy:
            uri = proxy.address.uri

            def _exercise() -> None:
                client = PyMongoClient(
                    uri,
                    serverSelectionTimeoutMS=3000,
                    directConnection=True,
                )
                try:
                    for index, spec in enumerate(RAW_COMMAND_SHAPES):
                        with self.subTest(command=index):
                            expected = _COMMAND_SHAPE_REFERENCE[f"absent/{index}"]
                            if expected["ok"]:
                                self.assertEqual(client.alpha.command(spec)["ok"], 1.0)
                            else:
                                with self.assertRaises(
                                    PyMongoOperationFailure
                                ) as caught:
                                    client.alpha.command(spec)
                                self.assertEqual(
                                    caught.exception.code, expected["code"]
                                )
                                self.assertEqual(
                                    caught.exception.details["codeName"],
                                    expected["code_name"],
                                )
                                self.assertEqual(
                                    caught.exception.details["errmsg"].replace(
                                        "alpha.events", "<db>.events"
                                    ),
                                    expected["message"],
                                )
                            self.assertEqual(client.alpha.command("ping")["ok"], 1.0)
                    listed = client.alpha.command({"listCollections": 1, "comment": 1})
                    self.assertEqual(listed["ok"], 1.0)
                    with self.assertRaisesRegex(
                        Exception,
                        "wire createIndexes each index specification must be a dict",
                    ):
                        client.alpha.command(
                            {"createIndexes": "events", "indexes": [1]}
                        )
                    with self.assertRaisesRegex(
                        Exception,
                        "wire dbHash collections must be a list of non-empty strings",
                    ):
                        client.alpha.command(
                            {"dbHash": 1, "collections": ["events", ""]}
                        )
                    with self.assertRaisesRegex(
                        Exception, "wire dbHash comment must be a string"
                    ):
                        client.alpha.command({"dbHash": 1, "comment": 1})
                    with self.assertRaisesRegex(Exception, "value must be >= 1"):
                        client.alpha.command({"collStats": "events", "scale": 0})
                    with self.assertRaisesRegex(
                        Exception, "wire profile level must be an integer"
                    ):
                        client.alpha.command({"profile": "bad"})
                    with self.assertRaisesRegex(
                        Exception, "wire profile slowms must be an integer"
                    ):
                        client.alpha.command({"profile": 2, "slowms": "bad"})
                finally:
                    client.close()

            await asyncio.to_thread(_exercise)
