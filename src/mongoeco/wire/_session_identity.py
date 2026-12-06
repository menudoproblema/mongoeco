from __future__ import annotations

import uuid

from typing import TYPE_CHECKING

from mongoeco.errors import OperationFailure
from mongoeco.types import ObjectId


if TYPE_CHECKING:
    from mongoeco.wire.connections import WireConnectionContext


def wire_principal_key(
    connection: WireConnectionContext | None,
) -> tuple[tuple[str, str], ...]:
    if connection is None:
        return ()
    identities: set[tuple[str, str]] = set()
    for item in connection.authenticated_users:
        user = item.get("user")
        database = item.get("db")
        if (
            not isinstance(user, str)
            or not user
            or not isinstance(database, str)
            or not database
        ):
            message = "wire connection user identity is incomplete"
            raise OperationFailure(message, code=13)
        identities.add((database, user))
    return tuple(sorted(identities))


def wire_session_key(lsid: object) -> str:
    """Return the same stable key for equivalent wire session identifiers."""
    if isinstance(lsid, dict):
        return repr(tuple((key, _freeze(value)) for key, value in sorted(lsid.items())))
    return repr(_freeze(lsid))


def _freeze(value: object) -> object:
    if isinstance(value, dict):
        return tuple((key, _freeze(item)) for key, item in sorted(value.items()))
    if isinstance(value, list):
        return tuple(_freeze(item) for item in value)
    if isinstance(value, uuid.UUID):
        return ("uuid", str(value))
    if isinstance(value, (bytes, bytearray)):
        return ("bytes", bytes(value))
    if isinstance(value, ObjectId):
        return ("objectid", str(value))
    return value
