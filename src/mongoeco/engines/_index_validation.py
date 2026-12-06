"""Count logical keys per record while reading a collection for validate."""

from __future__ import annotations

from mongoeco.core.collation import index_value_equality_key, normalize_collation
from mongoeco.core.filtering import QueryEngine
from mongoeco.engines._shared_ttl import coerce_ttl_datetime
from mongoeco.engines.virtual_indexes import (
    document_in_virtual_index,
    unique_index_values,
)
from mongoeco.types import (
    CollectionValidationSnapshot,
    Document,
    EngineIndexRecord,
    IndexDocument,
    normalize_index_keys,
)


def validation_index(descriptor: IndexDocument) -> EngineIndexRecord:
    keys = normalize_index_keys(descriptor.get("key", descriptor.get("fields")))
    partial = descriptor.get("partialFilterExpression")
    collation = descriptor.get("collation")
    ttl = descriptor.get("expireAfterSeconds")
    return EngineIndexRecord(
        name=str(descriptor["name"]),
        fields=[field for field, _ in keys],
        key=keys,
        unique=bool(descriptor.get("unique")),
        sparse=bool(descriptor.get("sparse")),
        partial_filter_expression=partial if isinstance(partial, dict) else None,
        collation=collation if isinstance(collation, dict) else None,
        expire_after_seconds=ttl if type(ttl) is int else None,
    )


class IndexValidation:
    def __init__(self, indexes: list[EngineIndexRecord]) -> None:
        self.indexes = indexes
        self.records = 0
        self.counts: dict[str, int] = {}
        self.unsupported: list[str] = []
        self.counted = []
        self.ttl_fields = {}
        self.invalid_dates: dict[str, int] = {}
        for index in indexes:
            if index.expire_after_seconds is not None and len(index.fields) == 1:
                self.ttl_fields[index.name] = index.fields[0]
            if any(
                direction in ("text", "2dsphere", "2d") or "$**" in field.split(".")
                for field, direction in index.key
            ):
                self.unsupported.append(index.name)
                continue
            self.counts[index.name] = 0
            self.counted.append((index, normalize_collation(index.collation)))

    def add_document(self, document: Document) -> None:
        self.records += 1
        for index, collation in self.counted:
            if index.name == "_id_":
                self.counts[index.name] += 1
            elif document_in_virtual_index(document, index):
                keys = {
                    tuple(
                        index_value_equality_key(value, collation) for value in values
                    )
                    for values in unique_index_values(document, index.fields)
                }
                self.counts[index.name] += len(keys)
        for name, field in self.ttl_fields.items():
            values = QueryEngine.extract_values(document, field)
            if values and not any(
                coerce_ttl_datetime(value) is not None for value in values
            ):
                self.invalid_dates[name] = self.invalid_dates.get(name, 0) + 1

    def snapshot(
        self, database: str, collection: str, errors: list[str]
    ) -> CollectionValidationSnapshot:
        warnings: list[object] = [
            f"TTL index '{name}' on '{collection}.{field}' has "
            f"{self.invalid_dates[name]} document(s) with no date values; "
            "those documents will not expire under local TTL semantics"
            for name, field in self.ttl_fields.items()
            if name in self.invalid_dates
        ]
        warnings.extend(
            f"Physical key counts are unavailable for local special index '{name}'"
            for name in self.unsupported
        )
        return CollectionValidationSnapshot(
            namespace=f"{database}.{collection}",
            record_count=self.records,
            index_count=len(self.indexes),
            keys_per_index=self.counts,
            valid=not errors,
            warnings=warnings,
            errors=errors,
        )
