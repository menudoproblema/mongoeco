import calendar
import datetime
import decimal
import math

from collections.abc import Iterable
from copy import deepcopy
from functools import cmp_to_key
from itertools import pairwise
from typing import Any

from mongoeco.compat import MONGODB_DIALECT_70, MongoDialect
from mongoeco.core.aggregation.accumulators import (
    _AccumulatorBucket,
    _apply_accumulators,
    _create_accumulator_state,
    _finalize_accumulators,
    _prepare_accumulator_specs,
    _require_range_bound,
    _require_window_output_spec,
    _reset_accumulator_bucket,
    _resolve_range_value,
    _resolve_window_index,
    _validate_empty_group_fields,
    _window_sort_key_values,
    _window_sort_keys_equal,
)
from mongoeco.core.aggregation.date_expressions import _require_date_unit
from mongoeco.core.aggregation.evaluation_environment import aggregation_environment
from mongoeco.core.aggregation.expression_values import null_if_missing
from mongoeco.core.aggregation.granularity import (
    round_boundary,
    validate_boundary,
    validate_granularity,
)
from mongoeco.core.aggregation.numeric_accumulation import RemovableNumericSum
from mongoeco.core.aggregation.numeric_expressions import _require_integral_numeric
from mongoeco.core.aggregation.planning import _require_group_spec, _require_sort
from mongoeco.core.aggregation.runtime import (
    _MISSING,
    _append_unique_values,
    _evaluate_expression_with_missing,
    _resolve_aggregation_field_path,
    aggregation_equality_key,
    evaluate_expression,
)
from mongoeco.core.bson_scalars import (
    bson_datetime_milliseconds,
    unwrap_bson_numeric,
    wrap_bson_numeric,
)
from mongoeco.core.codec import DocumentCodec
from mongoeco.core.collation import CollationSpec, compare_with_collation
from mongoeco.core.paths import get_document_value, set_document_value
from mongoeco.core.server_errors import server_error
from mongoeco.core.sorting import sort_documents
from mongoeco.core.work_control import DeadlineCheckpoint, iter_with_deadline
from mongoeco.errors import OperationFailure
from mongoeco.types import Decimal128, Document


_UNEVALUATED_GROUP_ID = object()
_WINDOW_RANGE_BOUND_COUNT = 2
_DATE_WINDOW_UNIT_MILLISECONDS = {
    "millisecond": 1,
    "second": 1000,
    "minute": 60000,
    "hour": 3600000,
    "day": 86400000,
    "week": 604800000,
}
_DAYS_BEFORE_MONTH = (0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334)
_BSON_EPOCH_ORDINAL = datetime.date(1970, 1, 1).toordinal()
_MAX_DATE_ADD_YEARS = ((2**64 - 1) // 86400000 + 1) // 365 + 1
_FEBRUARY = 2


def _copy_if_mutable(value: Any) -> Any:
    if isinstance(value, (dict, list, set)):
        return deepcopy(value)
    return value


def _apply_locf_fill(
    values: list[Any],
    *,
    deadline: float | None = None,
) -> list[Any]:
    filled: list[Any] = []
    previous: Any = None
    has_previous = False
    for value in iter_with_deadline(values, deadline):
        if value is not None:
            filled.append(_copy_if_mutable(value))
            previous = value
            has_previous = True
            continue
        if has_previous:
            filled.append(_copy_if_mutable(previous))
        else:
            filled.append(None)
    return filled


def _apply_linear_fill(
    values: list[Any],
    *,
    deadline: float | None = None,
) -> list[Any]:
    filled = [_copy_if_mutable(value) for value in iter_with_deadline(values, deadline)]
    known_points = [
        (index, value)
        for index, value in enumerate(iter_with_deadline(values, deadline))
        if value is not None
    ]
    checkpoint = DeadlineCheckpoint(deadline)
    for point_index, (left_index, left_input) in enumerate(known_points[:-1]):
        checkpoint()
        left_value = unwrap_bson_numeric(left_input)
        right_index, right_value = known_points[point_index + 1]
        gap = right_index - left_index
        if gap <= 1:
            continue
        if isinstance(left_value, datetime.datetime) and isinstance(
            right_value, datetime.datetime
        ):
            total = (right_value - left_value).total_seconds()
            for offset in range(1, gap):
                checkpoint()
                filled[left_index + offset] = left_value + datetime.timedelta(
                    seconds=(total * offset) / gap
                )
            continue
        right_value = unwrap_bson_numeric(right_value)
        if not isinstance(left_value, (int, float)) or isinstance(left_value, bool):
            raise OperationFailure(
                "$linearFill currently supports only numeric or date values"
            )
        if not isinstance(right_value, (int, float)) or isinstance(right_value, bool):
            raise OperationFailure(
                "$linearFill currently supports only numeric or date values"
            )
        step = (right_value - left_value) / gap
        for offset in range(1, gap):
            checkpoint()
            filled[left_index + offset] = left_value + (step * offset)
    return filled


def _exp_moving_avg_alpha(expression: object) -> float:
    if not isinstance(expression, dict) or "input" not in expression:
        raise OperationFailure("$expMovingAvg requires input plus N or alpha")
    has_n = "N" in expression
    has_alpha = "alpha" in expression
    if has_n == has_alpha:
        raise OperationFailure("$expMovingAvg requires exactly one of N or alpha")
    unsupported_keys = set(expression) - {"input", "N", "alpha"}
    if unsupported_keys:
        raise OperationFailure("$expMovingAvg supports only input plus N or alpha")
    if has_n:
        n = expression["N"]
        if not isinstance(n, int) or isinstance(n, bool) or n <= 0:
            raise OperationFailure("$expMovingAvg N must be a positive integer")
        return 2.0 / (n + 1)
    alpha = expression["alpha"]
    if not isinstance(alpha, (int, float)) or isinstance(alpha, bool):
        raise OperationFailure("$expMovingAvg alpha must be numeric")
    alpha_value = float(alpha)
    if not (0.0 < alpha_value <= 1.0):
        raise OperationFailure("$expMovingAvg alpha must be in (0, 1]")
    return alpha_value


def _apply_exp_moving_avg(
    documents: list[Document],
    expression: object,
    variables: dict[str, Any] | None,
    *,
    dialect: MongoDialect = MONGODB_DIALECT_70,
    deadline: float | None = None,
) -> list[Any]:
    alpha = _exp_moving_avg_alpha(expression)
    input_expression = expression["input"] if isinstance(expression, dict) else None
    results: list[Any] = []
    current_average: float | None = None
    for document in iter_with_deadline(documents, deadline):
        value = evaluate_expression(
            document, input_expression, variables, dialect=dialect
        )
        value = unwrap_bson_numeric(value)
        if value is None:
            results.append(current_average)
            continue
        if not isinstance(value, (int, float)) or isinstance(value, bool):
            raise OperationFailure(
                "$expMovingAvg currently supports only numeric inputs"
            )
        numeric_value = float(value)
        if current_average is None:
            current_average = numeric_value
        else:
            current_average = (alpha * numeric_value) + (
                (1.0 - alpha) * current_average
            )
        results.append(current_average)
    return results


_WINDOW_RATE_UNIT_MILLISECONDS: dict[str, float] = {
    "millisecond": 1.0,
    "second": 1_000.0,
    "minute": 60_000.0,
    "hour": 3_600_000.0,
    "day": 86_400_000.0,
    "week": 604_800_000.0,
}


def _parse_window_rate_expression(
    operator: str, expression: object
) -> tuple[object, str | None]:
    if not isinstance(expression, dict) or "input" not in expression:
        raise OperationFailure(f"{operator} requires input")
    unsupported_keys = set(expression) - {"input", "unit"}
    if unsupported_keys:
        raise OperationFailure(f"{operator} supports only input and unit")
    unit = expression.get("unit")
    if unit is not None and not isinstance(unit, str):
        raise OperationFailure(f"{operator} unit must be a string")
    return expression["input"], unit


def _datetime_to_epoch_milliseconds(value: datetime.datetime) -> int:
    return bson_datetime_milliseconds(value)


def _extract_window_rate_points(
    window_documents: list[Document],
    sort_field: str,
    input_expression: object,
    variables: dict[str, Any] | None,
    *,
    operator: str,
    dialect: MongoDialect = MONGODB_DIALECT_70,
    deadline: float | None = None,
) -> tuple[list[tuple[float, float]], str | None]:
    points: list[tuple[float, float]] = []
    axis_kind: str | None = None
    for candidate_document in iter_with_deadline(window_documents, deadline):
        found_sort, sort_value = get_document_value(candidate_document, sort_field)
        if not found_sort:
            raise OperationFailure(
                f"{operator} requires sortBy values for all window documents"
            )
        sort_value = unwrap_bson_numeric(sort_value)
        if isinstance(sort_value, datetime.datetime):
            next_axis_kind = "datetime"
            axis_value = _datetime_to_epoch_milliseconds(sort_value)
        elif (
            isinstance(sort_value, (int, float))
            and not isinstance(sort_value, bool)
            and math.isfinite(float(sort_value))
        ):
            next_axis_kind = "numeric"
            axis_value = float(sort_value)
        else:
            raise OperationFailure(
                f"{operator} sortBy values must be numeric or datetime"
            )
        if axis_kind is None:
            axis_kind = next_axis_kind
        elif axis_kind != next_axis_kind:
            raise OperationFailure(
                f"{operator} sortBy values must use a consistent type"
            )
        input_value = evaluate_expression(
            candidate_document, input_expression, variables, dialect=dialect
        )
        input_value = unwrap_bson_numeric(input_value)
        if input_value is None:
            code = 5423900 if operator == "$integral" else 5624903
            raise server_error(f"{operator} requires numeric input", code=code)
        if (
            not isinstance(input_value, (int, float))
            or isinstance(input_value, bool)
            or not math.isfinite(float(input_value))
        ):
            code = 5423900 if operator == "$integral" else 14
            message = f"{operator} input must evaluate to finite numeric values"
            raise server_error(message, code=code)
        points.append((axis_value, float(input_value)))
    return points, axis_kind


def _window_rate_axis_scale(
    operator: str, axis_kind: str | None, unit: str | None
) -> float:
    if unit is None:
        return 1.0
    if axis_kind != "datetime":
        raise OperationFailure(
            f"{operator} unit is supported only when sortBy values are datetimes"
        )
    scale = _WINDOW_RATE_UNIT_MILLISECONDS.get(unit)
    if scale is None:
        raise OperationFailure(f"{operator} unit is invalid")
    return scale


def _build_accumulator_runtime(
    *,
    dialect: MongoDialect = MONGODB_DIALECT_70,
    collation: CollationSpec | None = None,
) -> dict[str, Any]:
    def _evaluate(
        current_document: Document,
        current_expression: object,
        current_variables: dict[str, Any] | None = None,
    ) -> Any:
        return evaluate_expression(
            current_document,
            current_expression,
            current_variables,
            dialect=dialect,
            collation=collation,
        )

    def _evaluate_with_missing(
        current_document: Document,
        current_expression: object,
        current_variables: dict[str, Any] | None = None,
    ) -> Any:
        return _evaluate_expression_with_missing(
            current_document,
            current_expression,
            current_variables or {},
            dialect=dialect,
        )

    def _append_unique(target: list[Any], values: list[Any]) -> None:
        _append_unique_values(target, values, dialect=dialect, collation=collation)

    return {
        "evaluate_expression": _evaluate,
        "evaluate_expression_with_missing": _evaluate_with_missing,
        "append_unique_values": _append_unique,
        "require_sort": _require_sort,
        "resolve_aggregation_field_path": _resolve_aggregation_field_path,
        "missing_sentinel": _MISSING,
    }


def _resolve_set_window_documents(
    ordered: list[Document],
    document: Document,
    current_index: int,
    last_index: int,
    window: dict[str, object] | None,
    sort_spec: list[tuple[str, int]] | None,
    *,
    deadline: float | None = None,
    dialect: MongoDialect = MONGODB_DIALECT_70,
) -> list[Document]:
    if window is None:
        return ordered
    has_documents = "documents" in window
    has_range = "range" in window
    if has_documents == has_range:
        raise OperationFailure(
            "$setWindowFields window must contain exactly one of documents or range"
        )
    if has_documents:
        documents_window = window.get("documents")
        if not isinstance(documents_window, list) or len(documents_window) != 2:
            raise OperationFailure(
                "$setWindowFields requires a two-item documents window"
            )
        start = max(
            0,
            _resolve_window_index(
                documents_window[0], current_index, last_index, lower=True
            ),
        )
        end = min(
            last_index,
            _resolve_window_index(
                documents_window[1], current_index, last_index, lower=False
            ),
        )
        return ordered[start : end + 1] if start <= end else []

    if sort_spec is None or len(sort_spec) != 1:
        raise OperationFailure(
            "$setWindowFields range windows require exactly one sort field"
        )
    range_window = window.get("range")
    if not isinstance(range_window, list) or len(range_window) != 2:
        raise OperationFailure("$setWindowFields requires a two-item range window")
    sort_field = sort_spec[0][0]
    if "unit" in window and dialect.behavior_flag(
        "supports_date_range_windows", default=False
    ):
        return _date_window_documents(ordered, document, sort_field, window, deadline)
    lower_bound = _require_range_bound(range_window[0])
    upper_bound = _require_range_bound(range_window[1])
    found_current, current_value = get_document_value(document, sort_field)
    current_value = unwrap_bson_numeric(current_value)
    if (
        not found_current
        or not isinstance(current_value, (int, float))
        or isinstance(current_value, bool)
        or not math.isfinite(float(current_value))
    ):
        raise OperationFailure(
            "$setWindowFields numeric range windows require numeric sort values"
        )
    lower_value = _resolve_range_value(current_value, lower_bound, lower=True)
    upper_value = _resolve_range_value(current_value, upper_bound, lower=False)
    window_documents: list[Document] = []
    for candidate in iter_with_deadline(ordered, deadline):
        found_candidate, candidate_value = get_document_value(candidate, sort_field)
        candidate_value = unwrap_bson_numeric(candidate_value)
        if (
            not found_candidate
            or not isinstance(candidate_value, (int, float))
            or isinstance(candidate_value, bool)
            or not math.isfinite(float(candidate_value))
        ):
            raise OperationFailure(
                "$setWindowFields numeric range windows require numeric sort values"
            )
        numeric_candidate = float(candidate_value)
        if lower_value <= numeric_candidate <= upper_value:
            window_documents.append(candidate)
    return window_documents


def validate_window_fill_sort(spec: object) -> None:
    """Check nullable-window sort requirements before an empty input can hide them."""
    if not isinstance(spec, dict) or not isinstance(spec.get("output"), dict):
        return
    sort = spec.get("sortBy")
    for output in spec["output"].values():
        if not isinstance(output, dict):
            continue
        if "$shift" in output and not sort:
            message = "'$shift' requires a sortBy"
            raise server_error(message, code=9)
        if "$linearFill" in output and (
            sort is None or (isinstance(sort, dict) and len(sort) != 1)
        ):
            message = (
                "$linearFill must be specified with a top level sortBy expression "
                "with exactly one element"
            )
            raise server_error(message, code=605001)


def validate_date_range_window(window: object) -> None:
    if not isinstance(window, dict) or "unit" not in window:
        return
    _require_date_unit("$setWindowFields", window["unit"])
    bounds = window.get("range")
    if (
        not isinstance(bounds, list)
        or len(bounds) != _WINDOW_RANGE_BOUND_COUNT
        or "documents" in window
    ):
        message = "$setWindowFields date windows require a two-item range"
        raise OperationFailure(message)
    for bound in bounds:
        _date_window_bound(bound)


def _date_window_bound(bound):
    if bound in ("unbounded", "current"):
        return bound
    value = unwrap_bson_numeric(DocumentCodec.to_internal(bound))
    if isinstance(value, Decimal128):
        value = value.to_decimal()
    if isinstance(value, decimal.Decimal) and value.is_finite() and int(value) == value:
        value = int(value)
    try:
        value = _require_integral_numeric("$setWindowFields", value)
        if not -(2**31) <= value < 2**31:
            message = "date range bound exceeds Int32"
            raise OperationFailure(message)
        return value
    except OperationFailure:
        message = "With 'unit', range-based bounds must be an integer"
        raise OperationFailure(
            message, code=9, details={"codeName": "FailedToParse"}
        ) from None


def _date_window_milliseconds(value, *, year=None, month=None):
    """UTC comparison coordinate, including calendar bounds outside datetime."""
    year = value.year if year is None else year
    month = value.month if month is None else month
    day = min(value.day, calendar.monthrange(year, month)[1])
    previous_year = year - 1
    ordinal = (
        previous_year * 365
        + previous_year // 4
        - previous_year // 100
        + previous_year // 400
        + _DAYS_BEFORE_MONTH[month - 1]
        + day
        + int(month > _FEBRUARY and calendar.isleap(year))
    )
    milliseconds = (
        (ordinal - _BSON_EPOCH_ORDINAL) * 86400000
        + value.hour * 3600000
        + value.minute * 60000
        + value.second * 1000
        + value.microsecond // 1000
    )
    offset = value.utcoffset()
    if offset is not None:
        milliseconds -= offset // datetime.timedelta(milliseconds=1)
    return milliseconds


def _date_window_limit(current, unit, bound, *, lower):
    if bound == "unbounded":
        return -math.inf if lower else math.inf
    coordinate = _date_window_milliseconds(current)
    if bound == "current":
        return coordinate
    if unit in _DATE_WINDOW_UNIT_MILLISECONDS:
        return coordinate + bound * _DATE_WINDOW_UNIT_MILLISECONDS[unit]
    # Only calendar units can exceed the server's Date_t with an Int32 offset.
    # The guards follow dateAdd, independently of Python's much smaller range.
    if unit == "year" and not -_MAX_DATE_ADD_YEARS < bound < _MAX_DATE_ADD_YEARS:
        message = f"invalid dateAdd 'amount' parameter value: {bound} {unit}"
        raise OperationFailure(
            message,
            code=5976500,
            details={"codeName": "Location5976500"},
        )
    month_index = (
        current.year * 12
        + current.month
        - 1
        + bound
        * {
            "month": 1,
            "quarter": 3,
            "year": 12,
        }[unit]
    )
    year, month = divmod(month_index, 12)
    result = _date_window_milliseconds(current, year=year, month=month + 1)
    if not -(2**63) <= result < 2**63:
        message = "dateAdd overflowed"
        raise OperationFailure(
            message,
            code=5166406,
            details={"codeName": "Location5166406"},
        )
    return result


def _date_window_documents(ordered, document, sort_field, window, deadline):
    validate_date_range_window(window)
    found, current = get_document_value(document, sort_field)
    if not found or not isinstance(current, datetime.datetime):
        message = "$setWindowFields date range windows require date sort values"
        raise OperationFailure(message)
    lower, upper = (_date_window_bound(bound) for bound in window["range"])
    lower_value = _date_window_limit(current, window["unit"], lower, lower=True)
    upper_value = _date_window_limit(current, window["unit"], upper, lower=False)
    result = []
    for candidate in iter_with_deadline(ordered, deadline):
        found, value = get_document_value(candidate, sort_field)
        if not found or not isinstance(value, datetime.datetime):
            message = "$setWindowFields date range windows require date sort values"
            raise OperationFailure(message)
        if lower_value <= _date_window_milliseconds(value) <= upper_value:
            result.append(candidate)
    return result


def _find_bucket_index(
    value: Any,
    boundaries: list[Any],
    *,
    dialect: MongoDialect = MONGODB_DIALECT_70,
    collation: CollationSpec | None = None,
) -> int | None:
    if (
        compare_with_collation(
            value, boundaries[0], dialect=dialect, collation=collation
        )
        < 0
    ):
        return None
    if (
        compare_with_collation(
            value, boundaries[-1], dialect=dialect, collation=collation
        )
        >= 0
    ):
        return None
    low = 0
    high = len(boundaries) - 1
    while low < high - 1:
        mid = (low + high) // 2
        if (
            compare_with_collation(
                value, boundaries[mid], dialect=dialect, collation=collation
            )
            < 0
        ):
            high = mid
        else:
            low = mid
    return low


def _precompute_window_ranks(
    window_sort_keys: list[list[Any]],
    *,
    dialect: MongoDialect = MONGODB_DIALECT_70,
    collation: CollationSpec | None = None,
    deadline: float | None = None,
) -> tuple[list[int], list[int]]:
    if not window_sort_keys:
        return [], []
    ranks = [1]
    dense_ranks = [1]
    previous_key = window_sort_keys[0]
    rank = 1
    dense_rank = 1
    for index, candidate_key in enumerate(
        iter_with_deadline(window_sort_keys[1:], deadline),
        start=1,
    ):
        if not _window_sort_keys_equal(
            candidate_key, previous_key, dialect=dialect, collation=collation
        ):
            dense_rank += 1
            rank = index + 1
            previous_key = candidate_key
        ranks.append(rank)
        dense_ranks.append(dense_rank)
    return ranks, dense_ranks


def _apply_group(  # noqa: PLR0913
    documents: Iterable[Document],
    spec: object,
    variables: dict[str, Any] | None = None,
    *,
    dialect: MongoDialect = MONGODB_DIALECT_70,
    collation: CollationSpec | None = None,
    deadline: float | None = None,
    group_uses_slot_semantics: bool = False,
) -> list[Document]:
    spec = _require_group_spec(spec)

    _validate_empty_group_fields(spec, dialect=dialect)

    accumulator = _IncrementalGroup(
        spec,
        variables,
        dialect=dialect,
        collation=collation,
        deadline=deadline,
        group_uses_slot_semantics=group_uses_slot_semantics,
    )
    accumulator.consume(documents)
    return accumulator.finish()


class _IncrementalGroup:
    """Own group accumulator state without retaining its input documents."""

    def __init__(  # noqa: PLR0913 - prepared numeric finalization and execution context
        self,
        spec: object,
        variables: dict[str, Any] | None = None,
        *,
        dialect: MongoDialect = MONGODB_DIALECT_70,
        collation: CollationSpec | None = None,
        deadline: float | None = None,
        group_uses_slot_semantics: bool = False,
    ) -> None:
        spec = _require_group_spec(spec)
        self._id_expression = spec["_id"]
        self._single_id_field = None
        if isinstance(self._id_expression, dict) and len(self._id_expression) == 1:
            field, expression = next(iter(self._id_expression.items()))
            if isinstance(field, str) and not field.startswith("$"):
                self._single_id_field = field
                self._id_expression = expression
        _validate_empty_group_fields(spec, dialect=dialect)
        self._variables = aggregation_environment(variables, collation)
        self._group_uses_slot_semantics = group_uses_slot_semantics
        self._dialect = dialect
        self._collation = collation
        self._deadline = deadline
        accumulator_specs = {key: value for key, value in spec.items() if key != "_id"}
        self._runtime = _build_accumulator_runtime(
            dialect=dialect,
            collation=collation,
        )
        self._prepared = _prepare_accumulator_specs(
            accumulator_specs,
            dialect=dialect,
            support_checker=dialect.supports_group_accumulator,
            unsupported_message="Unsupported $group accumulator",
        )
        self._groups: dict[Any, _AccumulatorBucket] = {}
        self._first_positions: dict[Any, int] = {}
        self._next_position = 0

    @property
    def group_count(self) -> int:
        return len(self._groups)

    def group_id(self, document: Document) -> Any:
        value = null_if_missing(
            evaluate_expression(
                document, self._id_expression, self._variables, dialect=self._dialect
            )
        )
        if self._single_id_field is not None:
            return {self._single_id_field: value}
        return value

    def group_key(self, group_id: Any) -> Any:
        return aggregation_equality_key(group_id, self._collation)

    def consume(self, documents: Iterable[Document]) -> None:
        for document in iter_with_deadline(documents, self._deadline):
            self.consume_document(document)

    def consume_document(
        self,
        document: Document,
        *,
        group_id: Any = _UNEVALUATED_GROUP_ID,
        position: int | None = None,
    ) -> Any:
        if position is None:
            position = self._next_position
        self._next_position = max(self._next_position, position + 1)
        if group_id is _UNEVALUATED_GROUP_ID:
            group_id = self.group_id(document)
        group_key = self.group_key(group_id)
        if group_key not in self._groups:
            self._groups[group_key] = _AccumulatorBucket(
                bucket_id=_copy_if_mutable(group_id),
                group_uses_slot_semantics=self._group_uses_slot_semantics,
                values=_create_accumulator_state(
                    self._prepared,
                    unsupported_message="Unsupported $group accumulator",
                ),
            )
            self._first_positions[group_key] = position
        _apply_accumulators(
            self._groups[group_key],
            self._prepared,
            document,
            self._variables,
            dialect=self._dialect,
            collation=self._collation,
            **self._runtime,
        )
        return group_key

    def release_buckets(self) -> list[tuple[Any, _AccumulatorBucket, int]]:
        buckets = [
            (group_key, bucket, self._first_positions[group_key])
            for group_key, bucket in self._groups.items()
        ]
        self._groups = {}
        self._first_positions = {}
        return buckets

    def adopt_bucket(
        self,
        group_key: Any,
        bucket: _AccumulatorBucket,
        *,
        first_position: int,
    ) -> None:
        if group_key in self._groups:
            message = "partition contains duplicate initial group state"
            raise RuntimeError(message)
        self._groups[group_key] = bucket
        self._first_positions[group_key] = first_position
        self._next_position = max(self._next_position, first_position + 1)

    def finish_positioned_items(self) -> list[tuple[int, Any, Document]]:
        return [
            (
                self._first_positions[group_key],
                group_key,
                _finalize_accumulators(bucket),
            )
            for group_key, bucket in iter_with_deadline(
                self._groups.items(),
                self._deadline,
            )
        ]

    def finish_items(self) -> list[tuple[Any, Document]]:
        return [
            (group_key, document)
            for _position, group_key, document in self.finish_positioned_items()
        ]

    def finish(self) -> list[Document]:
        return [document for _group_key, document in self.finish_items()]


def _apply_bucket(  # noqa: PLR0913
    documents: list[Document],
    spec: object,
    variables: dict[str, Any] | None = None,
    *,
    dialect: MongoDialect = MONGODB_DIALECT_70,
    collation: CollationSpec | None = None,
    deadline: float | None = None,
) -> list[Document]:
    if not isinstance(spec, dict) or "groupBy" not in spec or "boundaries" not in spec:
        raise OperationFailure("$bucket requires groupBy and boundaries")
    boundaries = spec["boundaries"]
    if not isinstance(boundaries, list) or len(boundaries) < 2:
        raise OperationFailure(
            "$bucket boundaries must be a list with at least two values"
        )
    for index in iter_with_deadline(range(len(boundaries) - 1), deadline):
        if (
            compare_with_collation(
                boundaries[index],
                boundaries[index + 1],
                dialect=dialect,
                collation=collation,
            )
            >= 0
        ):
            raise OperationFailure("$bucket boundaries must be strictly increasing")

    output = spec.get("output")
    if output is not None and not isinstance(output, dict):
        raise OperationFailure("$bucket output must be a document")
    prepared_output = _prepare_accumulator_specs(
        output,
        default_sum=output is None,
        dialect=dialect,
        unsupported_message="Unsupported accumulator",
    )

    default_bucket = spec.get("default")
    accumulator_runtime = _build_accumulator_runtime(
        dialect=dialect, collation=collation
    )
    buckets: list[_AccumulatorBucket | None] = [None for _ in boundaries[:-1]]
    default_state: _AccumulatorBucket | None = None

    for document in iter_with_deadline(documents, deadline):
        value = evaluate_expression(
            document, spec["groupBy"], variables, dialect=dialect
        )
        bucket_index = _find_bucket_index(
            value, boundaries, dialect=dialect, collation=collation
        )
        if bucket_index is not None:
            bucket = buckets[bucket_index]
            if bucket is None:
                bucket = _AccumulatorBucket(
                    bucket_id=_copy_if_mutable(boundaries[bucket_index]),
                    values=_create_accumulator_state(prepared_output),
                )
                buckets[bucket_index] = bucket
            _apply_accumulators(
                bucket,
                prepared_output,
                document,
                variables,
                dialect=dialect,
                collation=collation,
                **accumulator_runtime,
            )
            continue
        if "default" in spec:
            if default_state is None:
                default_state = _AccumulatorBucket(
                    bucket_id=_copy_if_mutable(default_bucket),
                    values=_create_accumulator_state(prepared_output),
                )
            _apply_accumulators(
                default_state,
                prepared_output,
                document,
                variables,
                dialect=dialect,
                collation=collation,
                **accumulator_runtime,
            )
            continue
        raise OperationFailure(
            "$bucket found a document outside of the specified boundaries"
        )

    result = [
        _finalize_accumulators(bucket)
        for bucket in iter_with_deadline(buckets, deadline)
        if bucket is not None
    ]
    if default_state is not None:
        result.append(_finalize_accumulators(default_state))
    return result


def _apply_bucket_auto(  # noqa: PLR0912, PLR0913 - preserve the existing path without granularity
    documents: list[Document],
    spec: object,
    variables: dict[str, Any] | None = None,
    *,
    dialect: MongoDialect = MONGODB_DIALECT_70,
    collation: CollationSpec | None = None,
    deadline: float | None = None,
) -> list[Document]:
    if not isinstance(spec, dict) or "groupBy" not in spec or "buckets" not in spec:
        raise OperationFailure("$bucketAuto requires groupBy and buckets")
    buckets = spec["buckets"]
    if not isinstance(buckets, int) or isinstance(buckets, bool) or buckets <= 0:
        raise OperationFailure("$bucketAuto buckets must be a positive integer")
    granularity = (
        validate_granularity(spec["granularity"]) if "granularity" in spec else None
    )

    output = spec.get("output")
    accumulator_runtime = _build_accumulator_runtime(
        dialect=dialect, collation=collation
    )
    if output is not None and not isinstance(output, dict):
        raise OperationFailure("$bucketAuto output must be a document")
    prepared_output = _prepare_accumulator_specs(
        output,
        default_sum=output is None,
        dialect=dialect,
        unsupported_message="Unsupported accumulator",
    )

    evaluated = [
        (
            evaluate_expression(document, spec["groupBy"], variables, dialect=dialect),
            document,
        )
        for document in iter_with_deadline(documents, deadline)
    ]
    if granularity is not None:
        for value, _ in evaluated:
            validate_boundary(value)
    if not evaluated:
        return []

    comparison_checkpoint = DeadlineCheckpoint(deadline)

    def _compare_bucket_values(left: object, right: object) -> int:
        if deadline is not None:
            comparison_checkpoint()
        return compare_with_collation(
            left,
            right,
            dialect=dialect,
            collation=collation,
        )

    compare_key = cmp_to_key(_compare_bucket_values)
    evaluated.sort(key=lambda item: compare_key(item[0]))
    bucket_count = min(buckets, len(evaluated))
    target_size = max(1, int(len(evaluated) / bucket_count + 0.5))

    result: list[Document] = []
    start = 0
    previous_boundary = None
    while start < len(evaluated) and len(result) < bucket_count:
        end = (
            len(evaluated)
            if len(result) == bucket_count - 1
            else min(start + target_size, len(evaluated))
        )
        while (
            end < len(evaluated)
            and _compare_bucket_values(evaluated[end - 1][0], evaluated[end][0]) == 0
        ):
            end += 1
        if granularity is not None:
            rounded_upper = round_boundary(
                evaluated[end - 1][0], granularity, upward=True,
                checkpoint=comparison_checkpoint
            )
            if (
                float(unwrap_bson_numeric(wrap_bson_numeric(rounded_upper))) == 0
                and end < len(evaluated)
            ):
                rounded_upper = round_boundary(
                    evaluated[end][0], granularity, upward=False,
                    checkpoint=comparison_checkpoint
                )
            while end < len(evaluated) and _compare_bucket_values(
                evaluated[end][0], rounded_upper
            ) < 0:
                end += 1
        chunk = evaluated[start:end]
        start = end
        lower = _copy_if_mutable(chunk[0][0])
        upper = (
            _copy_if_mutable(evaluated[start][0])
            if start < len(evaluated)
            else _copy_if_mutable(chunk[-1][0])
        )
        if granularity is not None:
            lower = (
                round_boundary(
                    lower, granularity, upward=False, checkpoint=comparison_checkpoint
                )
                if previous_boundary is None else previous_boundary
            )
            upper = rounded_upper
            previous_boundary = upper
        bucket = _AccumulatorBucket(
            bucket_id={"min": lower, "max": upper},
            values=_create_accumulator_state(prepared_output),
        )
        for _, document in iter_with_deadline(chunk, deadline):
            _apply_accumulators(
                bucket,
                prepared_output,
                document,
                variables,
                dialect=dialect,
                collation=collation,
                **accumulator_runtime,
            )
        result.append(_finalize_accumulators(bucket))
    return result


def _apply_set_window_fields(  # noqa: PLR0913
    documents: list[Document],
    spec: object,
    variables: dict[str, Any] | None = None,
    *,
    dialect: MongoDialect = MONGODB_DIALECT_70,
    collation: CollationSpec | None = None,
    deadline: float | None = None,
) -> list[Document]:
    variables = aggregation_environment(variables, collation)
    if not isinstance(spec, dict) or "output" not in spec:
        raise OperationFailure("$setWindowFields requires output")
    output = spec["output"]
    if not isinstance(output, dict):
        raise OperationFailure("$setWindowFields output must be a document")

    validate_window_fill_sort(spec)
    sort_spec = _require_sort(spec["sortBy"]) if "sortBy" in spec else None
    accumulator_runtime = _build_accumulator_runtime(
        dialect=dialect, collation=collation
    )
    prepared_window_outputs: dict[
        str,
        tuple[
            str, object, dict[str, object] | None, tuple[tuple[str, str, object], ...]
        ],
    ] = {}
    reusable_window_states: dict[str, _AccumulatorBucket] = {}
    checkpoint = DeadlineCheckpoint(deadline)
    for field, field_spec in output.items():
        checkpoint()
        if not isinstance(field, str):
            raise OperationFailure(
                "$setWindowFields output field names must be strings"
            )
        operator, expression, window = _require_window_output_spec(field_spec)
        if not dialect.supports_window_accumulator(operator):
            raise OperationFailure(
                f"Unsupported $setWindowFields accumulator: {operator}"
            )
        if operator in {
            "$rank",
            "$denseRank",
            "$documentNumber",
            "$shift",
            "$locf",
            "$linearFill",
            "$expMovingAvg",
            "$derivative",
            "$integral",
        }:
            prepared_window_outputs[field] = (operator, expression, window, ())
            continue
        prepared_specs = _prepare_accumulator_specs(
            {field: {operator: expression}},
            allow_array_operand=True,
            dialect=dialect,
            support_checker=dialect.supports_window_accumulator,
            unsupported_message="Unsupported $setWindowFields accumulator",
        )
        prepared_window_outputs[field] = (operator, expression, window, prepared_specs)
        reusable_window_states[field] = _AccumulatorBucket(
            bucket_id=None,
            values=_create_accumulator_state(
                prepared_specs,
                unsupported_message="Unsupported $setWindowFields accumulator",
            ),
            include_bucket_id=False,
        )
    partitions: dict[Any, list[Document]] = {}
    for document in iter_with_deadline(documents, deadline):
        partition_key = (
            evaluate_expression(
                document, spec["partitionBy"], variables, dialect=dialect
            )
            if "partitionBy" in spec
            else None
        )
        partitions.setdefault(
            aggregation_equality_key(partition_key, collation), []
        ).append(document)

    result: list[Document] = []
    for partition_documents in iter_with_deadline(partitions.values(), deadline):
        ordered = (
            sort_documents(
                partition_documents,
                sort_spec,
                dialect=dialect,
                collation=collation,
                deadline=deadline,
            )
            if sort_spec is not None
            else partition_documents
        )
        window_sort_keys = (
            [
                _window_sort_key_values(document, sort_spec)
                for document in iter_with_deadline(ordered, deadline)
            ]
            if sort_spec is not None
            else []
        )
        if any(item[0] == "$linearFill" for item in prepared_window_outputs.values()):
            for left, right in pairwise(window_sort_keys):
                checkpoint()
                if _window_sort_keys_equal(
                    left, right, dialect=dialect, collation=collation
                ):
                    message = (
                        "There can be no repeated values in the sort field "
                        "in the same partition"
                    )
                    raise server_error(message, code=6050106)
        ranks, dense_ranks = _precompute_window_ranks(
            window_sort_keys,
            dialect=dialect,
            collation=collation,
            deadline=deadline,
        )
        removable_sums: dict[str, tuple[RemovableNumericSum, list[Document]]] = {}
        last_index = len(ordered) - 1
        for current_index, document in enumerate(
            iter_with_deadline(ordered, deadline),
        ):
            enriched = deepcopy(document)
            for field, (
                operator,
                expression,
                window,
                prepared_specs,
            ) in prepared_window_outputs.items():
                checkpoint()
                if operator in {"$rank", "$denseRank", "$documentNumber"}:
                    if sort_spec is None:
                        raise OperationFailure(f"{operator} requires sortBy")
                    if expression != {}:
                        raise OperationFailure(f"{operator} requires an empty document")
                    if window is not None:
                        raise OperationFailure(
                            f"{operator} does not support an explicit window"
                        )
                    if operator == "$documentNumber":
                        set_document_value(enriched, field, current_index + 1)
                        continue
                    set_document_value(
                        enriched,
                        field,
                        ranks[current_index]
                        if operator == "$rank"
                        else dense_ranks[current_index],
                    )
                    continue
                if operator == "$shift":
                    if window is not None:
                        raise OperationFailure(
                            "$shift does not support an explicit window"
                        )
                    if not isinstance(expression, dict) or "output" not in expression:
                        raise OperationFailure("$shift requires output")
                    unsupported_keys = set(expression) - {"output", "by", "default"}
                    if unsupported_keys:
                        raise OperationFailure(
                            "$shift supports only output, by and default"
                        )
                    by = expression.get("by", 0)
                    if not isinstance(by, int) or isinstance(by, bool):
                        raise OperationFailure("$shift by must be an integer")
                    target_index = current_index + by
                    if 0 <= target_index <= last_index:
                        shifted_value = evaluate_expression(
                            ordered[target_index],
                            expression["output"],
                            variables,
                            dialect=dialect,
                        )
                    else:
                        shifted_value = _MISSING
                    if shifted_value is _MISSING:
                        shifted_value = deepcopy(expression.get("default"))
                    set_document_value(enriched, field, null_if_missing(shifted_value))
                    continue
                if operator in {"$locf", "$linearFill"}:
                    if sort_spec is None:
                        raise OperationFailure(f"{operator} requires sortBy")
                    if window is not None:
                        raise OperationFailure(
                            f"{operator} does not support an explicit window"
                        )
                    partition_values = [
                        null_if_missing(
                            evaluate_expression(
                                candidate_document,
                                expression,
                                variables,
                                dialect=dialect,
                            )
                        )
                        for candidate_document in iter_with_deadline(
                            ordered,
                            deadline,
                        )
                    ]
                    filled_values = (
                        _apply_locf_fill(partition_values, deadline=deadline)
                        if operator == "$locf"
                        else _apply_linear_fill(partition_values, deadline=deadline)
                    )
                    set_document_value(enriched, field, filled_values[current_index])
                    continue
                if operator == "$expMovingAvg":
                    if sort_spec is None:
                        raise OperationFailure("$expMovingAvg requires sortBy")
                    if window is not None:
                        raise OperationFailure(
                            "$expMovingAvg does not support an explicit window"
                        )
                    values = _apply_exp_moving_avg(
                        ordered,
                        expression,
                        variables,
                        dialect=dialect,
                        deadline=deadline,
                    )
                    set_document_value(enriched, field, values[current_index])
                    continue
                window_documents = _resolve_set_window_documents(
                    ordered,
                    document,
                    current_index,
                    last_index,
                    window,
                    sort_spec,
                    deadline=deadline,
                    dialect=dialect,
                )
                bounds = (
                    None if window is None
                    else window.get("documents", window.get("range"))
                )
                if (
                    operator in {"$sum", "$avg"}
                    and bounds is not None
                    and bounds[0] != "unbounded"
                ):
                    numeric_state, previous_documents = removable_sums.setdefault(
                        field, (RemovableNumericSum(), [])
                    )
                    previous_ids = {id(item) for item in previous_documents}
                    current_ids = {id(item) for item in window_documents}
                    for candidate in window_documents:
                        checkpoint()
                        if id(candidate) not in previous_ids:
                            numeric_state.update(
                                evaluate_expression(
                                    candidate, expression, variables, dialect=dialect
                                ), 1,
                            )
                    for candidate in previous_documents:
                        checkpoint()
                        if id(candidate) not in current_ids:
                            numeric_state.update(
                                evaluate_expression(
                                    candidate, expression, variables, dialect=dialect
                                ), -1,
                            )
                    removable_sums[field] = (numeric_state, window_documents)
                    set_document_value(
                        enriched, field,
                        numeric_state.sum() if operator == "$sum"
                        else numeric_state.average(),
                    )
                    continue
                if operator in {"$derivative", "$integral"}:
                    if sort_spec is None:
                        raise OperationFailure(f"{operator} requires sortBy")
                    if len(sort_spec) != 1:
                        raise OperationFailure(
                            f"{operator} requires exactly one sortBy field"
                        )
                    input_expression, unit = _parse_window_rate_expression(
                        operator, expression
                    )
                    sort_field = sort_spec[0][0]
                    points, axis_kind = _extract_window_rate_points(
                        window_documents,
                        sort_field,
                        input_expression,
                        variables,
                        operator=operator,
                        dialect=dialect,
                        deadline=deadline,
                    )
                    if len(points) < 2:
                        set_document_value(
                            enriched, field,
                            0.0 if operator == "$integral" and points else None,
                        )
                        continue
                    axis_scale = _window_rate_axis_scale(operator, axis_kind, unit)
                    if operator == "$derivative":
                        first_axis, first_value = points[0]
                        last_axis, last_value = points[-1]
                        delta_axis = last_axis - first_axis
                        if delta_axis == 0:
                            set_document_value(enriched, field, None)
                        else:
                            set_document_value(
                                enriched, field,
                                ((last_value - first_value) / delta_axis) * axis_scale,
                            )
                        continue
                    integral_total = 0.0
                    for point_index in range(1, len(points)):
                        checkpoint()
                        left_axis, left_value = points[point_index - 1]
                        right_axis, right_value = points[point_index]
                        delta_axis = (right_axis - left_axis) / axis_scale
                        integral_total += (
                            (left_value + right_value) / 2.0
                        ) * delta_axis
                    set_document_value(enriched, field, integral_total)
                    continue
                state = reusable_window_states[field]
                _reset_accumulator_bucket(
                    state,
                    prepared_specs,
                    unsupported_message="Unsupported $setWindowFields accumulator",
                )
                for window_document in iter_with_deadline(
                    window_documents,
                    deadline,
                ):
                    _apply_accumulators(
                        state,
                        prepared_specs,
                        window_document,
                        variables,
                        dialect=dialect,
                        collation=collation,
                        **accumulator_runtime,
                    )
                set_document_value(
                    enriched, field, _finalize_accumulators(state)[field]
                )
            result.append(enriched)
    return result


def _apply_count(documents: list[Document], spec: object) -> list[Document]:
    if not isinstance(spec, str) or not spec or spec.startswith("$") or "." in spec:
        raise OperationFailure("$count requires a non-empty field name")
    return [{spec: len(documents)}] if documents else []


def _apply_sort_by_count(  # noqa: PLR0913 - shared execution context
    documents: list[Document],
    spec: object,
    variables: dict[str, Any] | None = None,
    *,
    dialect: MongoDialect = MONGODB_DIALECT_70,
    collation: CollationSpec | None = None,
    deadline: float | None = None,
) -> list[Document]:
    grouped = _apply_group(
        documents,
        {"_id": spec, "count": {"$sum": 1}},
        variables,
        dialect=dialect,
        collation=collation,
        deadline=deadline,
    )
    return sort_documents(
        grouped,
        [("count", -1), ("_id", 1)],
        dialect=dialect,
        collation=collation,
        deadline=deadline,
    )
