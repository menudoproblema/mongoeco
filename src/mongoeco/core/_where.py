"""Bounded local $where predicates over scalar document fields."""

from __future__ import annotations

import ast
import operator

from decimal import Decimal

from mongoeco.core.bson_scalars import bounded_numeric_scalar


_COMPARISONS = {
    ast.Eq: operator.eq,
    ast.NotEq: operator.ne,
    ast.Lt: operator.lt,
    ast.LtE: operator.le,
    ast.Gt: operator.gt,
    ast.GtE: operator.ge,
}
_MAX_LENGTH = 4096
_MAX_NODES = 128
_SCALARS = (str, int, float, bool, type(None))
_OPERANDS = (*_SCALARS, Decimal)
_ABSENT = object()
_UNSUPPORTED = "$where only supports a safe local expression subset"


def parse_where(expression: str) -> ast.expr:
    if len(expression) > _MAX_LENGTH:
        raise ValueError(_UNSUPPORTED)
    try:
        tree = ast.parse(expression.strip(), mode="eval")
    except (SyntaxError, RecursionError, ValueError) as error:
        raise ValueError(_UNSUPPORTED) from error
    for index, node in enumerate(ast.walk(tree)):
        if index >= _MAX_NODES:
            raise ValueError(_UNSUPPORTED)
        _validate_node(node)
    return tree.body


def _validate_node(node: ast.AST) -> None:
    match node:
        case ast.Expression() | ast.Load() | ast.Attribute():
            pass
        case ast.Name(id=name):
            if name not in ("this", "doc"):
                message = "$where only supports names this and doc"
                raise ValueError(message)
        case ast.Subscript(slice=ast.Constant(value=key)) if type(key) in (str, int):
            pass
        case ast.Constant(value=value) if type(value) in _SCALARS:
            pass
        case (
            ast.BoolOp() | ast.And() | ast.Or() | ast.UnaryOp(op=ast.Not()) | ast.Not()
        ):
            pass
        case ast.UnaryOp(
            op=ast.UAdd() | ast.USub(), operand=ast.Constant(value=value)
        ) if type(value) in (int, float):
            pass
        case ast.UAdd() | ast.USub():
            pass
        case ast.Compare(ops=[op]) if type(op) in _COMPARISONS:
            pass
        case ast.cmpop() if type(node) in _COMPARISONS:
            pass
        case _:
            raise ValueError(_UNSUPPORTED)


def _scalar(value: object) -> object:
    value = bounded_numeric_scalar(value)
    if value is not _ABSENT and type(value) not in _OPERANDS:
        message = "$where requires a scalar operand"
        raise ValueError(message)
    return value


def _item(source: object, key: str | int) -> object:
    if type(source) is dict and type(key) is str:
        return source.get(key, _ABSENT)
    if type(source) is list and type(key) is int:
        return source[key] if 0 <= key < len(source) else _ABSENT
    if source is _ABSENT or source is None or type(key) is str:
        return _ABSENT
    message = "$where path does not address a document field or array element"
    raise ValueError(message)


def _boolean_operand(nodes, document, *, stop_on_true):
    for child in nodes:
        result = _scalar(_value(child, document))
        if (result is not _ABSENT and bool(result)) == stop_on_true:
            break
    return result


def _value(node: ast.expr, document: dict) -> object:  # noqa: PLR0911 - expression grammar
    match node:
        case ast.Name():
            return document
        case ast.Attribute(value=source, attr=key):
            return _item(_value(source, document), key)
        case ast.Subscript(value=source, slice=ast.Constant(value=key)):
            return _item(_value(source, document), key)
        case ast.Constant(value=value):
            return value
        case ast.UnaryOp(op=ast.USub(), operand=ast.Constant(value=value)):
            return -value
        case ast.UnaryOp(op=ast.UAdd(), operand=ast.Constant(value=value)):
            return value
        case ast.BoolOp(op=op, values=values):
            return _boolean_operand(
                values, document, stop_on_true=isinstance(op, ast.Or)
            )
        case ast.UnaryOp(op=ast.Not(), operand=child):
            return not matches_where(child, document)
        case ast.Compare(left=left, ops=[op], comparators=[right]):
            lhs = _scalar(_value(left, document))
            rhs = _scalar(_value(right, document))
            if lhs is _ABSENT or rhs is _ABSENT:
                return False
            return _COMPARISONS[type(op)](lhs, rhs)
        case _:
            raise ValueError(_UNSUPPORTED)


def matches_where(node: ast.expr, document: dict) -> bool:
    value = _scalar(_value(node, document))
    return value is not _ABSENT and bool(value)
