import re
import unicodedata

from dataclasses import dataclass
from functools import lru_cache
from typing import Any


try:
    import icu as _icu
except Exception:  # pragma: no cover - optional dependency
    _icu = None
try:
    import pyuca as _pyuca
except Exception:  # pragma: no cover - optional dependency
    _pyuca = None

from mongoeco.compat import MONGODB_DIALECT_70, MongoDialect
from mongoeco.core.bson_ordering import bson_equality_key, compare_bson_documents
from mongoeco.core.bson_values import document_mapping
from mongoeco.core.server_errors import server_error
from mongoeco.types import CollationDocument


@dataclass(frozen=True, slots=True)
class CollationSpec:
    locale: str = "simple"
    strength: int = 3
    case_level: bool = False
    numeric_ordering: bool = False
    backwards: bool = False
    alternate: str = "non-ignorable"
    max_variable: str = "punct"
    normalization: bool = False

    def to_document(self) -> CollationDocument:
        document: CollationDocument = {
            "locale": self.locale,
            "strength": self.strength,
            "caseLevel": self.case_level,
            "numericOrdering": self.numeric_ordering,
        }
        if self.backwards:
            document["backwards"] = True
        if self.alternate != "non-ignorable":
            document["alternate"] = self.alternate
        if self.max_variable != "punct":
            document["maxVariable"] = self.max_variable
        if self.normalization:
            document["normalization"] = True
        return document


@dataclass(frozen=True, slots=True)
class CollationBackendInfo:
    selected_backend: str
    available_backends: tuple[str, ...]
    unicode_available: bool
    advanced_options_available: bool

    def to_document(self) -> dict[str, object]:
        return {
            "selectedBackend": self.selected_backend,
            "availableBackends": list(self.available_backends),
            "unicodeAvailable": self.unicode_available,
            "advancedOptionsAvailable": self.advanced_options_available,
        }


@dataclass(frozen=True, slots=True)
class CollationCapabilitiesInfo:
    supported_locales: tuple[str, ...]
    supported_strengths: tuple[int, ...]
    supports_case_level: bool
    supports_numeric_ordering: bool
    optional_icu_backend: bool
    fallback_backend: str | None
    advanced_options_require_icu: tuple[str, ...]

    def to_document(self) -> dict[str, object]:
        return {
            "supportedLocales": list(self.supported_locales),
            "supportedStrengths": list(self.supported_strengths),
            "supportsCaseLevel": self.supports_case_level,
            "supportsNumericOrdering": self.supports_numeric_ordering,
            "optionalIcuBackend": self.optional_icu_backend,
            "fallbackBackend": self.fallback_backend,
            "advancedOptionsRequireIcu": list(self.advanced_options_require_icu),
        }


def _require_collation_locale(collation):
    known = {"locale", "strength", "caseLevel", "numericOrdering", "backwards",
             "alternate", "maxVariable", "normalization", "caseFirst"}
    unknown = next((key for key in collation if key not in known), None)
    if unknown is not None:
        message = f"BSON field 'collation.{unknown}' is an unknown field."
        raise server_error(message, code=40415)
    if "locale" not in collation:
        message = "BSON field 'collation.locale' is missing but a required field"
        raise server_error(message, code=40414)
    if "caseFirst" in collation:
        message = "collation caseFirst is outside the supported local subset"
        raise ValueError(message)
    return collation["locale"]


def normalize_collation(collation: object | None) -> CollationSpec | None:
    if collation is None:
        return None
    if isinstance(collation, CollationSpec):
        return collation
    if not isinstance(collation, dict):
        raise TypeError("collation must be a document")
    if not collation:
        return None
    locale = _require_collation_locale(collation)
    if not isinstance(locale, str) or not locale:
        raise TypeError("collation locale must be a non-empty string")
    if locale not in {"simple", "en"}:
        raise ValueError("only 'simple' and 'en' collations are supported")
    strength = collation.get("strength", 3)
    if not isinstance(strength, int) or isinstance(strength, bool) or strength not in (1, 2, 3):
        raise ValueError("collation strength must be 1, 2 or 3")
    case_level = collation.get("caseLevel", False)
    if not isinstance(case_level, bool):
        raise TypeError("collation caseLevel must be a boolean")
    numeric_ordering = collation.get("numericOrdering", False)
    if not isinstance(numeric_ordering, bool):
        raise TypeError("collation numericOrdering must be a boolean")
    backwards = collation.get("backwards", False)
    if not isinstance(backwards, bool):
        raise TypeError("collation backwards must be a boolean")
    alternate = collation.get("alternate", "non-ignorable")
    if alternate not in {"non-ignorable", "shifted"}:
        raise ValueError("collation alternate must be 'non-ignorable' or 'shifted'")
    max_variable = collation.get("maxVariable", "punct")
    if max_variable not in {"punct", "space"}:
        raise ValueError("collation maxVariable must be 'punct' or 'space'")
    normalization = collation.get("normalization", False)
    if not isinstance(normalization, bool):
        raise TypeError("collation normalization must be a boolean")
    if locale == "simple":
        if case_level:
            raise ValueError("simple collation does not support caseLevel")
        if numeric_ordering:
            raise ValueError("simple collation does not support numericOrdering")
        if backwards:
            raise ValueError("simple collation does not support backwards")
        if alternate != "non-ignorable":
            raise ValueError("simple collation does not support alternate")
        if max_variable != "punct":
            raise ValueError("simple collation does not support maxVariable")
        if normalization:
            raise ValueError("simple collation does not support normalization")
    spec = CollationSpec(
        locale=locale,
        strength=strength,
        case_level=case_level,
        numeric_ordering=numeric_ordering,
        backwards=backwards,
        alternate=alternate,
        max_variable=max_variable,
        normalization=normalization,
    )
    if _requires_icu_backend(spec) and _icu is None:
        raise ValueError("requested collation options require a PyICU backend")
    return spec


def compare_with_collation(
    left: Any,
    right: Any,
    *,
    dialect: MongoDialect = MONGODB_DIALECT_70,
    collation: CollationSpec | None = None,
) -> int:
    if collation is not None:
        left_document = document_mapping(left)
        right_document = document_mapping(right)
        if left_document is not None and right_document is not None:
            return _compare_collated_documents(
                left_document, right_document, dialect, collation
            )
    if collation is not None and isinstance(left, list) and isinstance(right, list):
        return _compare_collated_arrays(left, right, dialect, collation)
    if collation is None or type(left) is not str or type(right) is not str:
        return dialect.policy.compare_values(left, right)
    if _requires_icu_backend(collation) and not _can_use_icu_collation(collation):
        message = "requested collation options require an ICU backend"
        raise ValueError(message)
    if _can_use_icu_collation(collation):
        return _compare_with_icu(left, right, collation)
    if _can_use_pyuca_collation(collation):
        return _compare_with_pyuca(left, right, collation)

    primary_left = _collation_primary_key(left, collation)
    primary_right = _collation_primary_key(right, collation)
    if primary_left < primary_right:
        return -1
    if primary_left > primary_right:
        return 1

    if collation.case_level or collation.strength >= 3:
        if left < right:
            return -1
        if left > right:
            return 1
    return 0


def _compare_collated_documents(left, right, dialect, collation):
    return compare_bson_documents(
        left, right,
        type_order=dialect.bson_type_order,
        compare_values=lambda left, right: compare_with_collation(
            left, right, dialect=dialect, collation=collation
        ),
    )


def _compare_collated_arrays(left, right, dialect, collation):
    for left_value, right_value in zip(left, right, strict=False):
        comparison = compare_with_collation(
            left_value, right_value, dialect=dialect, collation=collation
        )
        if comparison:
            return comparison
    return (len(left) > len(right)) - (len(left) < len(right))


def string_equality_key(value: str, collation: CollationSpec | None) -> object:
    """Use the comparison backend's key for grouping, including spill."""
    if collation is None or collation.locale == "simple":
        return value
    if _requires_icu_backend(collation) and not _can_use_icu_collation(collation):
        message = "requested collation options require an ICU backend"
        raise ValueError(message)
    if _can_use_icu_collation(collation):
        return bytes(
            _get_icu_collator(
                collation.locale,
                collation.strength,
                collation.case_level,
                collation.numeric_ordering,
                collation.backwards,
                collation.alternate,
                collation.max_variable,
                collation.normalization,
            ).getSortKey(value)
        )
    if _can_use_pyuca_collation(collation):
        return _pyuca_collation_key(value, collation)
    primary = _collation_primary_key(value, collation)
    tertiary_strength = 3
    return (
        (primary, value)
        if collation.case_level or collation.strength >= tertiary_strength
        else primary
    )


def index_value_equality_key(value: Any, collation: CollationSpec | None) -> Any:
    if collation is None or collation.locale == "simple":
        return bson_equality_key(value)
    if type(value) is str:
        return ("str", string_equality_key(value, collation))
    document = document_mapping(value)
    if document is not None:
        return (
            "dict",
            tuple(
                (field, index_value_equality_key(item, collation))
                for field, item in document.items()
            ),
        )
    if isinstance(value, list):
        items = tuple(index_value_equality_key(item, collation) for item in value)
        return ("list", items)
    return bson_equality_key(value)


def index_collation_key(value: str, collation: CollationSpec) -> bytes:
    """Render MongoDB's ICU 57 comparison key without changing storage ordering."""
    # Avoid loading the diagnostic codec during optional-dependency imports.
    from mongoeco.core.collation_diagnostics import comparison_key  # noqa: PLC0415
    return comparison_key(value, collation)


def index_collation_document(collation: CollationSpec) -> dict[str, object]:
    """Describe the versioned MongoDB diagnostic representation."""
    return {
        "locale": collation.locale,
        "caseLevel": collation.case_level,
        "caseFirst": "off",
        "strength": collation.strength,
        "numericOrdering": collation.numeric_ordering,
        "alternate": collation.alternate,
        "maxVariable": collation.max_variable,
        "normalization": collation.normalization,
        "backwards": collation.backwards,
        "version": "57.1",
    }


def values_equal_with_collation(
    left: Any,
    right: Any,
    *,
    dialect: MongoDialect = MONGODB_DIALECT_70,
    collation: CollationSpec | None = None,
) -> bool:
    if collation is None:
        return dialect.policy.values_equal(left, right)
    return compare_with_collation(left, right, dialect=dialect, collation=collation) == 0


def icu_collation_available() -> bool:
    return _icu is not None


def unicode_collation_available() -> bool:
    return _icu is not None or _pyuca is not None


@lru_cache(maxsize=1)
def collation_key_version() -> tuple[str, ...]:
    """Identity of the string comparison keys persisted by an index."""
    if _icu is not None:
        return ("icu", _icu.ICU_VERSION, _icu.VERSION)
    if _pyuca is not None:
        from importlib.metadata import version  # noqa: PLC0415 - optional backend only

        return ("pyuca", version("pyuca"), unicodedata.unidata_version)
    return ("python", unicodedata.unidata_version)


def collation_backend_info() -> CollationBackendInfo:
    available: list[str] = []
    if _icu is not None:
        available.append("icu")
    if _pyuca is not None:
        available.append("pyuca")
    if _icu is not None:
        selected = "icu"
    elif _pyuca is not None:
        selected = "pyuca"
    else:
        selected = "none"
    return CollationBackendInfo(
        selected_backend=selected,
        available_backends=tuple(available),
        unicode_available=bool(available),
        advanced_options_available=_icu is not None,
    )


def collation_capabilities_info() -> CollationCapabilitiesInfo:
    return CollationCapabilitiesInfo(
        supported_locales=("simple", "en"),
        supported_strengths=(1, 2, 3),
        supports_case_level=True,
        supports_numeric_ordering=True,
        optional_icu_backend=True,
        fallback_backend="pyuca" if _pyuca is not None else None,
        advanced_options_require_icu=("backwards", "alternate", "maxVariable", "normalization"),
    )


_NUMERIC_SEGMENT_RE = re.compile(r"\d+|\D+")


def _collation_primary_key(value: str, collation: CollationSpec) -> tuple[object, ...]:
    normalized = value
    if collation.locale != "simple":
        if collation.strength == 1:
            normalized = _strip_accents(normalized)
            normalized = normalized.casefold()
        elif collation.strength == 2:
            normalized = normalized.casefold()
    if not collation.numeric_ordering:
        return (normalized,)
    parts: list[object] = []
    for segment in _NUMERIC_SEGMENT_RE.findall(normalized):
        if segment.isdigit():
            parts.append((0, int(segment)))
        else:
            parts.append((1, segment))
    return tuple(parts)


def _can_use_icu_collation(collation: CollationSpec) -> bool:
    return _icu is not None and collation.locale != "simple"


def _can_use_pyuca_collation(collation: CollationSpec) -> bool:
    return _pyuca is not None and collation.locale != "simple"


def _requires_icu_backend(collation: CollationSpec) -> bool:
    return (
        collation.backwards
        or collation.alternate != "non-ignorable"
        or collation.max_variable != "punct"
        or collation.normalization
    )


@lru_cache(maxsize=32)
def _get_icu_collator(
    locale: str,
    strength: int,
    case_level: bool,
    numeric_ordering: bool,
    backwards: bool,
    alternate: str,
    max_variable: str,
    normalization: bool,
):
    if _icu is None:  # pragma: no cover - guarded by caller
        raise RuntimeError("ICU collation backend is unavailable")
    collator = _icu.Collator.createInstance(_icu.Locale(locale))
    strength_map = {
        1: _icu.Collator.PRIMARY,
        2: _icu.Collator.SECONDARY,
        3: _icu.Collator.TERTIARY,
    }
    collator.setStrength(strength_map[strength])
    if hasattr(_icu, "UCollAttribute") and hasattr(_icu, "UCollAttributeValue"):
        collator.setAttribute(
            _icu.UCollAttribute.NORMALIZATION_MODE,
            _icu.UCollAttributeValue.ON if normalization else _icu.UCollAttributeValue.OFF,
        )
        collator.setAttribute(
            _icu.UCollAttribute.CASE_LEVEL,
            _icu.UCollAttributeValue.ON if case_level else _icu.UCollAttributeValue.OFF,
        )
        collator.setAttribute(
            _icu.UCollAttribute.NUMERIC_COLLATION,
            _icu.UCollAttributeValue.ON if numeric_ordering else _icu.UCollAttributeValue.OFF,
        )
        if hasattr(_icu.UCollAttribute, "FRENCH_COLLATION"):
            collator.setAttribute(
                _icu.UCollAttribute.FRENCH_COLLATION,
                _icu.UCollAttributeValue.ON if backwards else _icu.UCollAttributeValue.OFF,
            )
        if hasattr(_icu.UCollAttribute, "ALTERNATE_HANDLING"):
            collator.setAttribute(
                _icu.UCollAttribute.ALTERNATE_HANDLING,
                (
                    _icu.UCollAttributeValue.SHIFTED
                    if alternate == "shifted"
                    else _icu.UCollAttributeValue.NON_IGNORABLE
                ),
            )
        if alternate == "shifted" and hasattr(_icu.UCollAttribute, "MAX_VARIABLE"):
            max_variable_value = getattr(
                _icu.UCollAttributeValue,
                "SPACE" if max_variable == "space" else "PUNCT",
                None,
            )
            if max_variable_value is not None:
                collator.setAttribute(_icu.UCollAttribute.MAX_VARIABLE, max_variable_value)
    return collator


def _compare_with_icu(left: str, right: str, collation: CollationSpec) -> int:
    collator = _get_icu_collator(
        collation.locale,
        collation.strength,
        collation.case_level,
        collation.numeric_ordering,
        collation.backwards,
        collation.alternate,
        collation.max_variable,
        collation.normalization,
    )
    comparison = collator.compare(left, right)
    if comparison < 0:
        return -1
    if comparison > 0:
        return 1
    return 0


@lru_cache(maxsize=1)
def _get_pyuca_collator():
    if _pyuca is None:  # pragma: no cover - guarded by caller
        raise RuntimeError('pyuca collation backend is unavailable')
    return _pyuca.Collator()


def _compare_with_pyuca(left: str, right: str, collation: CollationSpec) -> int:
    left_key = _pyuca_collation_key(left, collation)
    right_key = _pyuca_collation_key(right, collation)
    if left_key < right_key:
        return -1
    if left_key > right_key:
        return 1
    return 0


def _pyuca_collation_key(value: str, collation: CollationSpec) -> tuple[object, ...]:
    if not collation.numeric_ordering:
        return _pyuca_text_key(value, collation)
    levels: list[list[object]] = [
        [] for _ in range(collation.strength + int(collation.case_level))
    ]
    for segment in _NUMERIC_SEGMENT_RE.findall(value):
        if segment.isdecimal():
            levels[0].append((0, int(segment)))
        else:
            for index, weights in enumerate(_pyuca_text_key(segment, collation)):
                if index == 0:
                    levels[0].extend((1, weight) for weight in weights)
                else:
                    levels[index].extend(weights)
    return tuple(tuple(level) for level in levels)


def _pyuca_text_key(value: str, collation: CollationSpec) -> tuple[object, ...]:
    collator = _get_pyuca_collator()
    levels = list(_truncate_uca_key(collator.sort_key(value), collation))
    if collation.case_level:
        # Case is independent of accents and other tertiary distinctions. Expand
        # case over primary elements so ligatures and their spelling align.
        cases = tuple(
            int(char.isupper())
            for char in unicodedata.normalize("NFD", value)
            for primary, _secondary, _tertiary in collator.collation_elements(char)
            if primary
        )
        levels.insert(min(collation.strength, 2), cases)
    return tuple(levels)


def _truncate_uca_key(key: tuple[int, ...], collation: CollationSpec) -> tuple[object, ...]:
    levels = _split_uca_levels(key)
    truncated: list[object] = []
    if levels:
        truncated.append(levels[0])
    if collation.strength >= 2 and len(levels) >= 2:
        truncated.append(levels[1])
    if collation.strength >= 3 and len(levels) >= 3:
        truncated.append(levels[2])
    return tuple(truncated)


def _split_uca_levels(key: tuple[int, ...]) -> tuple[tuple[int, ...], ...]:
    levels: list[tuple[int, ...]] = []
    current: list[int] = []
    for value in key:
        if value == 0:
            levels.append(tuple(current))
            current = []
            continue
        current.append(value)
    if current:
        levels.append(tuple(current))
    return tuple(levels)


def _strip_accents(value: str) -> str:
    normalized = unicodedata.normalize("NFD", value)
    return "".join(char for char in normalized if unicodedata.category(char) != "Mn")
