"""Snapshot-owned lookup from BSON root identity to physical Memory records."""

from __future__ import annotations

from copy import deepcopy
from typing import TYPE_CHECKING, Any, Self

from rpds import HashTrieMap

from mongoeco.core.collation import index_value_equality_key, normalize_collation
from mongoeco.core.identity import is_valid_root_document_id
from mongoeco.core.query_plan import AndCondition, EqualsCondition, InCondition
from mongoeco.engines._memory_collection import MemoryCollection


if TYPE_CHECKING:
    from mongoeco.types import Document


class StoredDocument:
    __slots__ = ("decoded_public", "decoded_wrapped", "identity", "payload")

    def __init__(
        self, payload: object, document: Document | None, collation=None
    ) -> None:
        self.payload = payload
        self.identity: tuple[Any, ...] = ()
        if document is not None and "_id" in document:
            value = document["_id"]
            self.identity = (index_value_equality_key(value, None),)
            spec = normalize_collation(collation)
            if spec is not None and spec.locale != "simple":
                self.identity += (("collated", index_value_equality_key(value, spec)),)
        self.decoded_wrapped: Document | None = None
        self.decoded_public: Document | None = None


class MemoryDocuments(MemoryCollection[Any, Any]):
    def __init__(self, collation=None) -> None:
        super().__init__()
        self.collation = normalize_collation(collation)
        self._locators: HashTrieMap[Any, tuple[Any, ...]] = HashTrieMap()
        self._unindexed = 0

    @property
    def identity_complete(self) -> bool:
        return self._unindexed == 0

    def candidates_for_plan(self, plan, collation):
        if self._unindexed:
            return None
        clauses = plan.clauses if isinstance(plan, AndCondition) else (plan,)
        for node in clauses:
            if (
                not isinstance(node, (EqualsCondition, InCondition))
                or node.field != "_id"
            ):
                continue
            values = node.values if isinstance(node, InCondition) else (node.value,)
            if any(
                not is_valid_root_document_id(value)
                or (node.null_matches_undefined and value is None)
                for value in values
            ):
                continue
            candidates = set()
            for value in values:
                matches = self.lookup(value, collation)
                if matches is None:
                    return None
                candidates.update(matches)
            return self.ordered_keys(candidates)
        return None

    def lookup(self, value, collation=None):
        """Return physical candidates, or None when a semantic scan is necessary."""
        if self._unindexed:
            return None
        requested = normalize_collation(collation)
        collated = requested is not None and requested.locale != "simple"
        if collated and requested != self.collation:
            return None
        key = index_value_equality_key(value, requested)
        if collated:
            key = ("collated", key)
        return self._locators.get(key, ())

    def _index_keys(self, record):
        if not isinstance(record, StoredDocument):
            return ()
        if (
            self.collation is not None
            and self.collation.locale != "simple"
            and len(record.identity) != 2  # noqa: PLR2004 - binary and collated keys
        ):
            return ()
        return record.identity

    def _index(self, locator, keys):
        if not keys:
            self._unindexed += 1
        for key in keys:
            bucket = self._locators.get(key, ())
            self._locators = self._locators.insert(key, (*bucket, locator))

    def _unindex(self, locator, keys):
        if not keys:
            self._unindexed -= 1
        for key in keys:
            bucket = tuple(item for item in self._locators[key] if item != locator)
            self._locators = (
                self._locators.insert(key, bucket)
                if bucket
                else self._locators.remove(key)
            )

    def __setitem__(self, locator, record):
        keys = self._index_keys(record)
        if locator in self:
            old_keys = self._index_keys(self[locator])
            if old_keys == keys:
                super().__setitem__(locator, record)
                return
            self._unindex(locator, old_keys)
        super().__setitem__(locator, record)
        self._index(locator, keys)

    def __delitem__(self, locator):
        keys = self._index_keys(self[locator])
        super().__delitem__(locator)
        self._unindex(locator, keys)

    def replace_key(self, key, replacement):
        if key == replacement:
            return
        keys = self._index_keys(self[key])
        super().replace_key(key, replacement)
        self._unindex(key, keys)
        self._index(replacement, keys)

    def clear(self):
        super().clear()
        self._locators = HashTrieMap()
        self._unindexed = 0

    def _snapshot_state(self):
        return (
            super()._snapshot_state(),
            self._locators,
            self._unindexed,
            self.collation,
        )

    def _restore_state(self, state):
        collection, self._locators, self._unindexed, self.collation = state
        super()._restore_state(collection)

    def __deepcopy__(self, memo: dict[int, object]) -> Self:
        result = type(self)(self.collation)
        memo[id(self)] = result
        for key, value in self.items():
            result[deepcopy(key, memo)] = deepcopy(value, memo)
        return result
