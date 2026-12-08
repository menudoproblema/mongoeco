from __future__ import annotations

from dataclasses import dataclass, field, fields
from typing import Any

from mongoeco._types.documents import BulkWriteErrorDetails, UpsertedWriteEntry
from mongoeco.errors import InvalidOperation


type Document = dict[str, Any]
type Filter = dict[str, Any]
type UpdateDocument = dict[str, Any]
type UpdatePipelineStage = dict[str, Any]
type UpdatePipeline = list[UpdatePipelineStage]
type Update = UpdateDocument | UpdatePipeline
type ArrayFilters = list[Filter]
type SortSpec = list[tuple[str, int]]


@dataclass(frozen=True, slots=True)
class InsertOne:
    document: Document


@dataclass(frozen=True, slots=True)
class UpdateOne:
    filter: Filter
    update: Update
    upsert: bool = False
    sort: SortSpec | None = None
    array_filters: ArrayFilters | None = None
    hint: str | SortSpec | None = None
    comment: Any | None = None
    let: dict[str, Any] | None = None
    collation: Any | None = None


@dataclass(frozen=True, slots=True)
class UpdateMany:
    filter: Filter
    update: Update
    upsert: bool = False
    array_filters: ArrayFilters | None = None
    hint: str | SortSpec | None = None
    comment: Any | None = None
    let: dict[str, Any] | None = None
    collation: Any | None = None


@dataclass(frozen=True, slots=True)
class ReplaceOne:
    filter: Filter
    replacement: Document
    upsert: bool = False
    sort: SortSpec | None = None
    hint: str | SortSpec | None = None
    comment: Any | None = None
    let: dict[str, Any] | None = None
    collation: Any | None = None


@dataclass(frozen=True, slots=True)
class DeleteOne:
    filter: Filter
    hint: str | SortSpec | None = None
    comment: Any | None = None
    let: dict[str, Any] | None = None
    collation: Any | None = None


@dataclass(frozen=True, slots=True)
class DeleteMany:
    filter: Filter
    hint: str | SortSpec | None = None
    comment: Any | None = None
    let: dict[str, Any] | None = None
    collation: Any | None = None


type WriteModel = (
    InsertOne | UpdateOne | UpdateMany | ReplaceOne | DeleteOne | DeleteMany
)


@dataclass(frozen=True, slots=True)
class InsertOneResult[T]:
    inserted_id: T
    acknowledged: bool = True


@dataclass(frozen=True, slots=True)
class InsertManyResult[T]:
    inserted_ids: list[T]
    acknowledged: bool = True


class _WriteResult:
    __slots__ = ()
    acknowledged: bool

    def __getattribute__(self, name: str):
        if name in _REPLY_FIELDS and not object.__getattribute__(self, "acknowledged"):
            message = f"A value for {name} is unavailable for an unacknowledged write"
            raise InvalidOperation(message)
        return object.__getattribute__(self, name)

    def __eq__(self, other):
        if type(self) is not type(other):
            return NotImplemented
        if not self.acknowledged or not other.acknowledged:
            return self is other
        return self._comparison_fields() == other._comparison_fields()

    def _comparison_fields(self):
        return tuple(getattr(self, f.name) for f in fields(self))

    def __hash__(self):
        if not self.acknowledged:
            return object.__hash__(self)
        return hash(self._comparison_fields())

    def __copy__(self):
        values = {f.name: object.__getattribute__(self, f.name) for f in fields(self)}
        return type(self)(**values)

    def __repr__(self):
        if self.acknowledged:
            values = ", ".join(
                f"{f.name}={getattr(self, f.name)!r}" for f in fields(self)
            )
        else:
            values = "acknowledged=False"
        return f"{type(self).__name__}({values})"


_REPLY_FIELDS = frozenset(
    {
        "inserted_count",
        "matched_count",
        "modified_count",
        "upserted_id",
        "did_upsert",
        "deleted_count",
        "upserted_count",
        "upserted_ids",
    }
)


@dataclass(frozen=True, slots=True, repr=False, eq=False)
class UpdateResult[T](_WriteResult):
    matched_count: int
    modified_count: int
    upserted_id: T | None = None
    acknowledged: bool = True
    did_upsert: bool = field(default=False, kw_only=True)

    def __post_init__(self) -> None:
        # Older SPI v2 engines express an upsert by its non-null ID alone.
        # A null ID needs the explicit flag while preserving those constructors.
        if self.acknowledged and self.upserted_id is not None:
            object.__setattr__(self, "did_upsert", True)


@dataclass(frozen=True, slots=True, repr=False, eq=False)
class DeleteResult(_WriteResult):
    deleted_count: int
    acknowledged: bool = True


@dataclass(frozen=True, slots=True, repr=False, eq=False)
class BulkWriteResult[T](_WriteResult):
    inserted_count: int
    matched_count: int
    modified_count: int
    deleted_count: int
    upserted_count: int
    upserted_ids: dict[int, T]
    acknowledged: bool = True

    @property
    def bulk_api_result(self) -> dict[str, object]:
        if not self.acknowledged:
            return {}
        return BulkWriteErrorDetails(
            write_errors=[],
            inserted_count=self.inserted_count,
            matched_count=self.matched_count,
            modified_count=self.modified_count,
            removed_count=self.deleted_count,
            upserted=[
                UpsertedWriteEntry(index=index, document_id=value)
                for index, value in self.upserted_ids.items()
            ],
        ).to_document()
