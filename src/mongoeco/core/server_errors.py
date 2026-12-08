"""Typed internal diagnostics; public exception constructors remain permissive."""

from __future__ import annotations

from collections.abc import Mapping
from copy import deepcopy
from dataclasses import dataclass
from enum import Enum
from types import MappingProxyType

from mongoeco.error_catalog import SERVER_CODE_NAMES
from mongoeco.errors import OperationFailure


def _freeze_context(value):
    if isinstance(value, Mapping):
        return MappingProxyType(
            {key: _freeze_context(item) for key, item in value.items()}
        )
    if isinstance(value, (list, tuple)):
        return tuple(_freeze_context(item) for item in value)
    return deepcopy(value)


def _copy_context(value):
    if isinstance(value, Mapping):
        return {key: _copy_context(item) for key, item in value.items()}
    if isinstance(value, tuple):
        return [_copy_context(item) for item in value]
    return deepcopy(value)


class ErrorScope(Enum):
    COMMAND = "command"
    ITEM = "item"


@dataclass(frozen=True, slots=True)
class ServerDiagnostic:
    code: int
    message: str
    scope: ErrorScope = ErrorScope.ITEM
    context: Mapping | None = None
    code_name: str | None = None
    reason: str | None = None

    def __post_init__(self):
        if not isinstance(self.code, int) or isinstance(self.code, bool):
            message = "server diagnostic code must be an integer"
            raise TypeError(message)
        if not isinstance(self.message, str) or not self.message:
            message = "server diagnostic message must be nonempty"
            raise ValueError(message)
        if not isinstance(self.scope, ErrorScope):
            message = "server diagnostic scope must be explicit"
            raise TypeError(message)
        object.__setattr__(self, "context", _freeze_context(self.context or {}))

    def command_document(self):
        return {
            "ok": 0.0,
            "errmsg": self.message,
            "code": self.code,
            "codeName": self.code_name
            or SERVER_CODE_NAMES.get(self.code, f"Location{self.code}"),
            **{
                key: value
                for key, value in _copy_context(self.context).items()
                if key not in {"ok", "errmsg", "code", "codeName"}
            },
        }

    def item_document(self, index=0):
        return {
            **_copy_context(self.context),
            "index": index,
            "code": self.code,
            "errmsg": self.message,
        }


def server_error(message, *, code, scope=ErrorScope.ITEM, context=None, reason=None):
    diagnostic = ServerDiagnostic(code, message, scope, context, reason=reason)
    error = OperationFailure(message, code=code, details=diagnostic.command_document())
    error._server_diagnostic = diagnostic
    return error


def storage_engine_name(engine):
    name = type(engine).__name__
    for backend in ("sqlite", "memory"):
        if backend in name.lower():
            return backend
    return name


def capability_error(  # noqa: PLR0913 - explicit diagnostic fields
    message, operation, option, *, engine=None, dialect=None, code=115
):
    return server_error(
        message,
        code=code,
        reason="capability_unsupported",
        context={
            "mongoecoUnsupportedCapability": {
                "operation": operation,
                "option": option,
                "engine": storage_engine_name(engine) if engine is not None else None,
                "dialect": dialect,
            }
        },
    )


def bind_capability_error(error, owner, dialect):
    diagnostic = getattr(error, "_server_diagnostic", None)
    if diagnostic is None or diagnostic.reason != "capability_unsupported":
        return error
    data = diagnostic.context["mongoecoUnsupportedCapability"]
    if data["engine"] is not None:
        return error
    engine = getattr(owner, "_engine", None)
    if engine is None:
        return error
    return capability_error(
        diagnostic.message,
        data["operation"],
        data["option"],
        engine=engine,
        dialect=dialect or data["dialect"],
        code=diagnostic.code,
    )


def transaction_index_error(db_name, coll_name):
    message = (
        f"Cannot create new indexes on existing collection {db_name}.{coll_name} "
        "in a multi-document transaction."
    )
    return server_error(message, code=263, scope=ErrorScope.COMMAND)


def transaction_write_conflict() -> OperationFailure:
    return server_error(
        "Write conflict during transaction",
        code=112,
        scope=ErrorScope.COMMAND,
        context={"errorLabels": ["TransientTransactionError"]},
    )


def error_scope(error):
    diagnostic = getattr(error, "_server_diagnostic", None)
    return (
        diagnostic.scope
        if isinstance(diagnostic, ServerDiagnostic)
        else ErrorScope.ITEM
    )


def retain_diagnostic(source, target):
    diagnostic = getattr(source, "_server_diagnostic", None)
    if diagnostic is not None:
        target._server_diagnostic = diagnostic
    for note in getattr(source, "__notes__", ()):
        target.add_note(note)
    return target


def _runtime_execution_prefix(operation, dialect, namespace):
    if operation in {"aggregate_runtime", "count_documents"}:
        prefix = (
            f"Executor error during aggregate command on namespace: {namespace} "
            ":: caused by :: "
            if dialect == "9.0"
            else "PlanExecutor error during aggregation :: caused by :: "
        )
    elif operation in {"find_runtime", "find_one"}:
        prefix = (
            "Executor error during find command :: caused by :: "
            if dialect == "7.0"
            else f"Executor error during find command: {namespace} :: caused by :: "
        )
    elif operation == "distinct":
        prefix = (
            "Executor error during distinct command on namespace: "
            f"{namespace} :: caused by :: "
            if dialect == "9.0"
            else "Executor error during distinct command :: caused by :: "
        )
    elif dialect == "9.0" and operation in {"update_one", "update_many"}:
        prefix = "Plan executor error during update :: caused by :: "
    else:
        return None
    return prefix


def _expression_operation_error(diagnostic, operation, dialect, namespace):
    if (
        diagnostic.reason == "expression_optimization"
        and operation == "aggregate_match"
    ):
        return server_error(
            "Failed to optimize pipeline :: caused by :: " + diagnostic.message,
            code=diagnostic.code,
            reason="expression_optimized_pipeline",
        )
    if diagnostic.reason != "expression_type":
        return None
    prefix = _runtime_execution_prefix(operation, dialect, namespace)
    if prefix is None:
        return None
    return server_error(
        prefix + diagnostic.message, code=diagnostic.code, reason="expression_execution"
    )


def operation_error(error, operation, dialect, *, namespace=None):
    """Resolve a semantic diagnostic using the operation's explicit server context."""
    diagnostic = getattr(error, "_server_diagnostic", None)
    if diagnostic is not None and diagnostic.reason in {
        "expression_type",
        "expression_optimization",
    }:
        resolved = _expression_operation_error(
            diagnostic, operation, dialect, namespace
        )
        if resolved is not None:
            error = resolved
    if diagnostic is not None and diagnostic.reason in {
        "arithmetic_overflow",
        "immutable_id",
        "stored_document_size",
    }:
        if operation.startswith("find_one_and_"):
            prefix = "Plan executor error during findAndModify :: caused by :: "
        elif dialect == "9.0" and (
            operation in {"update_one", "update_many"}
            or (
                operation == "replace_one"
                and diagnostic.reason == "stored_document_size"
            )
        ):
            prefix = "Plan executor error during update :: caused by :: "
        else:
            return error
        if diagnostic.message.startswith(prefix):
            return error
        return server_error(
            prefix + diagnostic.message,
            code=diagnostic.code,
            scope=diagnostic.scope,
            context=diagnostic.context,
            reason=diagnostic.reason,
        )
    if diagnostic is None or diagnostic.reason != "cluster_time_unavailable":
        return error
    code = diagnostic.code
    if dialect == "8.0" and operation in {"count_documents", "aggregate_match"}:
        code = 5611301
    elif dialect == "9.0" and operation in {
        "delete_one",
        "delete_many",
        "find_one_and_delete",
        "distinct",
    }:
        code = 51144
    if code == diagnostic.code:
        return error
    return server_error(
        diagnostic.message,
        code=code,
        scope=diagnostic.scope,
        context=diagnostic.context,
        reason=diagnostic.reason,
    )


def response_operation_error(error, operation, dialect, *, initial, namespace=None):
    """Render a semantic read error at its actual command-response boundary."""
    diagnostic = getattr(error, "_server_diagnostic", None)
    if (
        diagnostic is None
        or diagnostic.reason not in {
            "expression_type", "expression_runtime", "bson_document_size"
        }
        or operation not in {"find_runtime", "aggregate_runtime"}
    ):
        return operation_error(error, operation, dialect, namespace=namespace)
    prefix = (
        _runtime_execution_prefix(operation, dialect, namespace)
        if initial
        else "Executor error during getMore :: caused by :: "
    )
    rendered = server_error(
        prefix + diagnostic.message,
        code=diagnostic.code,
        scope=diagnostic.scope,
        context=diagnostic.context,
        reason="response_execution",
    )
    for note in getattr(error, "__notes__", ()):
        rendered.add_note(note)
    return rendered


def command_not_found(command_name):
    message = f"no such command: '{command_name}'"
    return server_error(
        message, code=59, scope=ErrorScope.COMMAND,
        context={"ok": 0.0, "errmsg": message},
    )
