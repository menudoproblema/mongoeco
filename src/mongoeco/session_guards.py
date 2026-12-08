from __future__ import annotations

from contextlib import contextmanager, nullcontext

from mongoeco.core.server_errors import ErrorScope, server_error
from mongoeco.errors import InvalidOperation, OperationFailure
from mongoeco.session import ClientSession  # noqa: TC001 - introspected annotation


def ensure_session_can_use_engine(engine: object, session: ClientSession | None) -> None:
    if session is None:
        return
    ensure_active = getattr(session, "ensure_active", None)
    if callable(ensure_active):
        ensure_active()
    ensure_engine = getattr(engine, "_ensure_session_can_use_engine", None)
    if callable(ensure_engine):
        ensure_engine(session)
        return
    engine_key = getattr(engine, "_engine_key", None)
    get_engine_context = getattr(session, "get_engine_context", None)
    if callable(engine_key) and callable(get_engine_context):
        if get_engine_context(engine_key()) is None:
            raise InvalidOperation(
                f"This session was not created by this {type(engine).__name__}"
            )



_OUTSIDE_TRANSACTION = nullcontext()


@contextmanager
def _active_statement(engine, session):
    ensure_session_can_use_engine(engine, session)
    try:
        yield
    except OperationFailure:
        session._abort_server_transaction()
        raise


def transaction_statement(engine, session):
    """Cover server statement execution after client and command admission."""
    if not getattr(session, "in_transaction", False):
        return _OUTSIDE_TRANSACTION
    return _active_statement(engine, session)


def validate_cursor_transaction(opening_number, transaction_number, *, cursor):
    if opening_number != transaction_number:
        if transaction_number is None:
            message = (
                f"Cannot run getMore on {cursor}, which was created in "
                f"transaction {opening_number}, without a txnNumber"
            )
            raise server_error(message, code=50740)
        if opening_number is None:
            message = (
                f"Cannot run getMore on {cursor}, which was not "
                f"created in a transaction, in transaction {transaction_number}"
            )
            raise server_error(message, code=50739)
        message = (
            f"Cannot run getMore on {cursor}, which was created in "
            f"transaction {opening_number}, in transaction "
            f"{transaction_number}"
        )
        raise server_error(message, code=50741)


def check_transaction_command(command: str, *, in_transaction: bool) -> None:
    if in_transaction and command in {"explain", "count", "drop", "renameCollection"}:
        message = f"Cannot run '{command}' in a multi-document transaction."
        if command == "count":
            message += (
                " Please see http://dochub.mongodb.org/core/transaction-count "
                "for a recommended alternative."
            )
        raise server_error(message, code=263, scope=ErrorScope.COMMAND)


def check_transaction_pipeline(engine, session, pipeline, dialect) -> None:
    if not getattr(session, "in_transaction", False) or not isinstance(pipeline, list):
        return
    from mongoeco.core.aggregation.preparation import (  # noqa: PLC0415 - lazy aggregation runtime
        admit_transaction_pipeline,
        reject_transaction_write_stage,
    )

    ensure_session_can_use_engine(engine, session)
    write_stage = admit_transaction_pipeline(pipeline)
    if write_stage is not None:
        with transaction_statement(engine, session):
            reject_transaction_write_stage(pipeline, write_stage, dialect)
