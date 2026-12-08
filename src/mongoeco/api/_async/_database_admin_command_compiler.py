from __future__ import annotations

from typing import TYPE_CHECKING

from mongoeco.api._command_bson import (
    command_count_limit,
    command_nonnegative,
    command_number_long,
    command_type_name,
    has_only_diagnosed_fields,
    require_command_type,
    validate_find_fields,
)
from mongoeco.api.admin_parsing import (
    normalize_aggregate_namespace,
    normalize_command_batch_size,
    normalize_command_collation,
    normalize_command_document,
    normalize_command_hint,
    normalize_command_max_time_ms,
    normalize_command_projection,
    normalize_command_sort_document,
    normalize_delete_specs,
    normalize_filter_document,
    normalize_index_models_from_command,
    normalize_insert_documents,
    normalize_namespace,
    normalize_update_specs,
    require_collection_name,
    resolve_collection_reference,
)
from mongoeco.api.operations import (
    AggregateOperation,
    FindOperation,
    compile_aggregate_operation,
    compile_find_operation,
    compile_find_selection_from_update_operation,
    compile_update_operation,
)
from mongoeco.core.server_errors import (
    ErrorScope,
    capability_error,
    operation_error,
    server_error,
)
from mongoeco.errors import OperationFailure


if TYPE_CHECKING:
    from mongoeco.api._async.database_admin import AsyncDatabaseAdminService
    from mongoeco.types import Document, Filter, IndexModel, Projection


class DatabaseAdminCommandCompiler:
    def __init__(self, admin: AsyncDatabaseAdminService) -> None:
        self._admin = admin

    @staticmethod
    def normalize_filter(filter_spec: object | None) -> Filter:
        return normalize_filter_document(filter_spec)

    @staticmethod
    def normalize_command(
        command: object, kwargs: dict[str, object]
    ) -> dict[str, object]:
        return normalize_command_document(command, kwargs)

    @staticmethod
    def require_collection_name(value: object, field_name: str) -> str:
        return require_collection_name(value, field_name)

    @staticmethod
    def resolve_collection_reference(value: object, field_name: str) -> str:
        return resolve_collection_reference(value, field_name)

    @staticmethod
    def normalize_index_models(indexes: object) -> list[IndexModel]:
        return normalize_index_models_from_command(indexes)

    @staticmethod
    def normalize_sort_document(sort: object | None) -> list[tuple[str, int]] | None:
        return normalize_command_sort_document(sort)

    @staticmethod
    def normalize_hint(hint: object | None) -> object | None:
        return normalize_command_hint(hint)

    @staticmethod
    def normalize_max_time_ms(max_time_ms: object | None) -> int | None:
        return normalize_command_max_time_ms(max_time_ms)

    @staticmethod
    def normalize_projection(projection: object | None) -> dict[str, object] | None:
        return normalize_command_projection(projection)

    def compile_find_operation(
        self,
        spec: dict[str, object],
        *,
        collection_field: str,
        filter_field: str = "filter",
        projection_field: str = "projection",
        sort_field: str = "sort",
        hint_field: str = "hint",
        comment_field: str = "comment",
        max_time_ms_field: str = "maxTimeMS",
        skip_field: str = "skip",
        limit_field: str = "limit",
        batch_size_field: str | None = "batchSize",
        let_field: str | None = "let",
        default_projection: Projection | None = None,
        default_limit: int | None = None,
    ) -> tuple[str, FindOperation]:
        collection_name = self.require_collection_name(
            spec.get(collection_field),
            collection_field,
        )
        dialect = self._admin._mongodb_dialect.key
        filter_spec = normalize_filter_document(
            spec.get(filter_field),
            field=f"{collection_field}.{filter_field}"
            if collection_field in {"count", "distinct"}
            else None,
        )
        projection = normalize_command_projection(
            spec.get(projection_field, default_projection),
            dialect=dialect,
            present=projection_field in spec,
        )
        sort = normalize_command_sort_document(
            spec.get(sort_field),
            dialect=dialect,
            present=sort_field in spec,
        )
        request = (
            "FindCommandRequest"
            if collection_field == "find" and dialect != "9.0"
            else collection_field
        )
        skip = spec.get(skip_field, 0)
        if skip is None:
            skip = 0
        skip = command_number_long(skip, f"{request}.{skip_field}")
        command_nonnegative(skip, skip_field, dialect=dialect)
        limit = spec.get(limit_field, default_limit)
        if collection_field == "count" and limit_field in spec:
            limit = command_count_limit(limit, dialect=dialect)
        elif limit is not None:
            limit = command_number_long(limit, f"{request}.{limit_field}")
            command_nonnegative(limit, limit_field, dialect=dialect)
        batch_size = (
            None
            if batch_size_field is None
            else normalize_command_batch_size(
                spec.get(batch_size_field),
                dialect=dialect,
                field=f"{request}.{batch_size_field}",
            )
        )

        operation = compile_find_operation(
                filter_spec,
                projection=projection,
                collation=normalize_command_collation(
                    spec, field=f"{request}.collation",
                    null_allowed=collection_field != "find",
                ),
                sort=sort,
                skip=skip,
                limit=limit,
                hint=normalize_command_hint(spec.get(hint_field)),
                comment=spec.get(comment_field),
                max_time_ms=normalize_command_max_time_ms(spec.get(max_time_ms_field)),
                batch_size=batch_size,
                variables=None if let_field is None else spec.get(let_field),
                dialect=self._admin._mongodb_dialect,
        )
        flags = [field for field in ("returnKey", "showRecordId") if field in spec]
        if flags:
            validate_find_fields(spec)
            for field in flags:
                require_command_type(spec[field], f"find.{field}", "bool")
            message = "returnKey/showRecordId are outside Mongoeco's supported subset"
            if not has_only_diagnosed_fields(
                spec,
                {
                    "find",
                    "filter",
                    "returnKey",
                    "showRecordId",
                    "skip",
                    "limit",
                    "batchSize",
                    "sort",
                    "projection",
                    "maxTimeMS",
                    "hint",
                    "collation",
                },
            ):
                raise server_error(message, code=115)
            raise capability_error(
                message,
                collection_field,
                flags[0],
                engine=self._admin._engine,
                dialect=dialect,
            )
        return collection_name, operation

    def compile_aggregate_operation(
        self,
        spec: dict[str, object],
        *,
        collection_field: str = "aggregate",
        pipeline_field: str = "pipeline",
        cursor_field: str = "cursor",
        batch_size_field: str = "batchSize",
        hint_field: str = "hint",
        comment_field: str = "comment",
        max_time_ms_field: str = "maxTimeMS",
        allow_disk_use_field: str = "allowDiskUse",
        let_field: str = "let",
    ) -> tuple[str, AggregateOperation]:
        namespace = normalize_aggregate_namespace(
            spec.get(collection_field), dialect=self._admin._mongodb_dialect.key
        )
        collection_name = namespace if namespace is not None else "$cmd.aggregate"
        pipeline = spec.get(pipeline_field)
        if not isinstance(pipeline, list):
            raise TypeError("pipeline must be a list")
        cursor_spec = spec.get(cursor_field, {})
        if not isinstance(cursor_spec, dict):
            message = "cursor field must be missing or an object"
            raise server_error(message, code=14, scope=ErrorScope.COMMAND)
        for field in cursor_spec.keys() - {batch_size_field}:
            message = f"BSON field 'cursor.{field}' is an unknown field."
            raise server_error(message, code=40415, scope=ErrorScope.COMMAND)
        if allow_disk_use_field in spec and not isinstance(
            spec[allow_disk_use_field], bool
        ):
            actual = command_type_name(spec[allow_disk_use_field])
            message = (
                f"Field '{allow_disk_use_field}' should be a boolean value, "
                f"but found: {actual}"
            )
            raise server_error(message, code=14, scope=ErrorScope.COMMAND)
        if spec.get(let_field) is not None:
            require_command_type(spec[let_field], f"aggregate.{let_field}", "object")
        if cursor_field not in spec:
            message = (
                "The 'cursor' option is required, except for aggregate "
                "with the explain argument"
            )
            raise server_error(message, code=9, scope=ErrorScope.COMMAND)
        hint = self.normalize_hint(spec.get(hint_field))
        batch_size = normalize_command_batch_size(
            cursor_spec.get(batch_size_field),
            dialect=self._admin._mongodb_dialect.key,
            field=f"{cursor_field}.{batch_size_field}",
        )
        if namespace is None and (
            not pipeline
            or not isinstance(pipeline[0], dict)
            or "$documents" not in pipeline[0]
        ):
            self._reject_collectionless_source(pipeline, spec)
        return (
            collection_name,
            compile_aggregate_operation(
                pipeline,
                collection=namespace,
                collation=normalize_command_collation(
                    spec, field="aggregate.collation"
                ),
                hint=hint if namespace is not None else None,
                comment=spec.get(comment_field),
                max_time_ms=self.normalize_max_time_ms(spec.get(max_time_ms_field)),
                batch_size=batch_size,
                allow_disk_use=spec.get(allow_disk_use_field),
                let=spec.get(let_field),
                dialect=self._admin._mongodb_dialect,
            ),
        )

    def _reject_collectionless_source(self, pipeline, spec):
        message = "Database-level aggregation currently requires a $documents source"
        if not pipeline or not isinstance(pipeline[0], dict) or len(pipeline[0]) != 1:
            raise server_error(message, code=115)
        stage, value = next(iter(pipeline[0].items()))
        db = self._admin._db_name
        if stage == "$currentOp":
            require_command_type(value, stage, "object")
            if db != "admin":
                message = "$currentOp requires the admin database"
                raise server_error(message, code=73)
            for option, setting in value.items():
                if option not in {
                    "allUsers",
                    "idleConnections",
                    "idleCursors",
                    "idleSessions",
                    "localOps",
                    "backtrace",
                    "targetAllNodes",
                    "truncateOps",
                }:
                    detail = f"BSON field '$currentOp.{option}' is an unknown field."
                    raise server_error(detail, code=40415)
                require_command_type(setting, f"{stage}.{option}", "bool")
                if option == "targetAllNodes" and setting:
                    detail = "$currentOp targetAllNodes requires a sharded cluster"
                    raise server_error(detail, code=9)
        elif value != {} or not (
            stage == "$listLocalSessions"
            or (stage == "$changeStream" and db not in {"admin", "config", "local"})
            or (stage == "$listSampledQueries" and db == "admin")
        ):
            # Publish a capability only for source shapes we can validate.
            raise server_error(message, code=115)
        if len(pipeline) != 1 or not has_only_diagnosed_fields(
            spec, {"aggregate", "pipeline", "cursor"}
        ):
            raise server_error(message, code=115)
        raise capability_error(
            message,
            "aggregate",
            stage,
            engine=self._admin._engine,
            dialect=self._admin._mongodb_dialect.key,
        )

    def compile_update_selection_operation(
        self,
        update_spec: dict[str, object],
        *,
        comment: object | None,
        max_time_ms: object | None,
        limit: int | None,
        command_let: object | None = None,
    ) -> FindOperation:
        return compile_find_selection_from_update_operation(
            compile_update_operation(
                self.normalize_filter(update_spec.get("q")),
                collation=update_spec.get("collation"),
                hint=self.normalize_hint(update_spec.get("hint")),
                comment=comment,
                max_time_ms=self.normalize_max_time_ms(max_time_ms),
                let=update_spec.get("let", command_let),
                dialect=self._admin._mongodb_dialect,
            ),
            projection={"_id": 1},
            limit=limit,
        )

    def compile_delete_selection_operation(
        self,
        delete_spec: dict[str, object],
        *,
        comment: object | None,
        max_time_ms: object | None,
        limit: int | None,
        command_let: object | None = None,
    ) -> FindOperation:
        return compile_find_selection_from_update_operation(
            compile_update_operation(
                self.normalize_filter(delete_spec.get("q")),
                collation=delete_spec.get("collation"),
                hint=self.normalize_hint(delete_spec.get("hint")),
                comment=comment,
                max_time_ms=self.normalize_max_time_ms(max_time_ms),
                let=delete_spec.get("let", command_let),
                dialect=self._admin._mongodb_dialect,
            ),
            projection={"_id": 1},
            limit=limit,
        )

    def compile_count_operation(
        self, spec: dict[str, object]
    ) -> tuple[str, FindOperation]:
        if "let" in spec:
            message = "BSON field 'count.let' is an unknown field."
            raise server_error(message, code=40415, scope=ErrorScope.COMMAND)
        return self.compile_find_operation(
            spec,
            collection_field="count",
            filter_field="query",
            default_projection={"_id": 1},
            let_field=None,
        )

    def compile_distinct_operation(
        self, spec: dict[str, object]
    ) -> tuple[str, str, FindOperation]:
        if "let" in spec:
            field = (
                "distinctCommandRequest"
                if self._admin._mongodb_dialect.behavior_flag(
                    "uses_distinct_command_request_field_name", default=False
                )
                else "distinct"
            )
            message = f"BSON field '{field}.let' is an unknown field."
            raise server_error(message, code=40415, scope=ErrorScope.COMMAND)
        collection_name = self.require_collection_name(
            spec.get("distinct"),
            "distinct",
        )
        key = spec.get("key")
        field = (
            "distinctCommandRequest"
            if self._admin._mongodb_dialect.key == "8.0"
            else "distinct"
        )
        require_command_type(key, f"{field}.key", "string", required=True)
        if not key and self._admin._mongodb_dialect.key != "9.0":
            message = "FieldPath cannot be constructed with empty string"
            raise server_error(message, code=40352, scope=ErrorScope.COMMAND)
        try:
            _, operation = self.compile_find_operation(
                spec,
                collection_field="distinct",
                filter_field="query",
                batch_size_field=None,
                let_field=None,
            )
        except OperationFailure as error:
            resolved = operation_error(
                error, "distinct", self._admin._mongodb_dialect.key
            )
            if resolved is error:
                raise
            raise resolved from error
        return collection_name, key, operation

    def compile_find_and_modify_selection_operation(
        self,
        options,
        *,
        projection: Projection | None = None,
        limit: int | None = 1,
    ) -> FindOperation:
        return compile_find_operation(
            options.query,
            projection=projection,
            collation=options.collation,
            sort=options.sort,
            limit=limit,
            hint=options.hint,
            comment=options.comment,
            max_time_ms=options.max_time_ms,
            variables=options.let,
            dialect=self._admin._mongodb_dialect,
        )

    def compile_id_lookup_operation(
        self,
        document_id: object,
        *,
        projection: Projection | None = None,
    ) -> FindOperation:
        return compile_find_operation(
            {"_id": document_id},
            projection=projection,
            limit=1,
            dialect=self._admin._mongodb_dialect,
        )

    @staticmethod
    def normalize_namespace(value: object, field_name: str) -> tuple[str, str]:
        return normalize_namespace(value, field_name)

    @staticmethod
    def normalize_insert_documents(spec: object) -> list[Document]:
        return normalize_insert_documents(spec)

    @staticmethod
    def normalize_update_specs(spec: object) -> list[dict[str, object]]:
        return normalize_update_specs(spec)

    @staticmethod
    def normalize_delete_specs(spec: object) -> list[dict[str, object]]:
        return normalize_delete_specs(spec)
