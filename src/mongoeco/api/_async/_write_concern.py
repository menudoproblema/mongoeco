"""Apply collection write concern at the SDK boundary, outside the storage SPI."""

from mongoeco.errors import ConfigurationError, OperationFailure


def write_acknowledged(collection, session):
    acknowledged = collection.write_concern.w != 0 or bool(
        session is not None and session.in_transaction
    )
    if not acknowledged and session is not None:
        concern = ", ".join(
            f"{key}={value!r}"
            for key, value in collection.write_concern.document.items()
        )
        message = (
            "Explicit sessions are incompatible with unacknowledged "
            f"write concern: WriteConcern({concern})"
        )
        raise ConfigurationError(message)
    return acknowledged


def validate_unacknowledged_bypass(bypass_document_validation: bool) -> None:
    if bypass_document_validation:
        # PyMongo rejects this option before sending a bulk command.
        raise OperationFailure(
            "Cannot set bypass_document_validation with unacknowledged write concern",  # noqa: EM101
            code=None,
        )


def validate_unacknowledged_options(
    dialect, *, collation=None, array_filters=None, sort=None
):
    if collation is not None:
        message = "Collation is unsupported for unacknowledged writes."
        raise ConfigurationError(message)
    if array_filters is not None:
        message = "arrayFilters is unsupported for unacknowledged writes."
        raise ConfigurationError(message)
    if sort is not None and dialect.key == "7.0":
        message = (
            "Must be connected to MongoDB 8.0+ to use sort on unacknowledged "
            "update commands."
        )
        raise ConfigurationError(message)


async def receive_write_reply(collection, session, operation):
    if collection.write_concern.w != 0 or (
        session is not None and session.in_transaction
    ):
        return await operation
    try:
        await operation
    except OperationFailure as error:
        # A local rejection, e.g. bypass_document_validation in a bulk, has no
        # server code and still reaches the caller. Server replies are discarded.
        if error.code is None:
            raise
    return None
