from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from mongoeco.session import ClientSession  # noqa: TC001 - introspectable request
from mongoeco.core.expression_context import ExpressionExecutionContext  # noqa: TC001 - introspectable request
from mongoeco.wire.capabilities import WireCommandCapability  # noqa: TC001 - introspectable request
from mongoeco.wire.connections import WireConnectionContext  # noqa: TC001 - introspectable request


@dataclass(frozen=True, slots=True)
class WireRequestContext:
    db_name: str
    command_name: str
    command_document: dict[str, Any]
    raw_body: dict[str, Any]
    capability: WireCommandCapability
    connection: WireConnectionContext
    session: ClientSession | None = None
    execution_context: ExpressionExecutionContext | None = None

    @property
    def transaction_number(self) -> int | None:
        if self.session is not None and self.raw_body.get("autocommit") is False:
            return self.session.transaction_number
        return None
