"""Projected wildcard leaf paths shared by the local index implementations."""

from collections.abc import Iterator

from mongoeco.core.bson_scalars import bounded_numeric_scalar
from mongoeco.core.server_errors import server_error


def _projection_paths(projection, parent=""):
    for name, value in projection.items():
        path = f"{parent}.{name}" if parent else name
        if isinstance(value, dict):
            yield from _projection_paths(value, path)
        else:
            yield path, bool(bounded_numeric_scalar(value))


def validate_projection(keys, projection):
    if projection is None:
        return
    if not projection or (("$**", 1) not in keys and ("$**", -1) not in keys):
        msg = "wildcardProjection requires a nonempty projection on $**"
        raise server_error(msg, code=9)
    paths = {}
    for path, value in _projection_paths(projection):
        if path in paths:
            msg = "Path collision in wildcardProjection"
            raise server_error(msg, code=31250)
        paths[path] = value
    modes = [value for path, value in paths.items() if path != "_id"]
    if len(set(modes)) > 1:
        msg = "Cannot mix inclusion and exclusion in wildcardProjection"
        raise server_error(msg, code=31254 if modes[0] else 31253)
    _validate_paths(keys, paths)

    if modes and not modes[0]:
        _validate_compound_exclusions(keys, paths)


def _validate_paths(keys, paths):
    for path, include in paths.items():
        parts = path.split(".")
        if any(not part or part.startswith("$") for part in parts):
            msg = "Invalid wildcardProjection field path"
            raise server_error(msg, code=67)
        if any(".".join(parts[:end]) in paths for end in range(1, len(parts))):
            msg = "Path collision in wildcardProjection"
            raise server_error(msg, code=31250)
        for key, _ in keys:
            if (
                key != "$**"
                and include
                and (
                    key == path
                    or key.startswith(path + ".")
                    or path.startswith(key + ".")
                )
            ):
                msg = "Index key overlaps wildcardProjection path"
                raise server_error(msg, code=7246208)


def _validate_compound_exclusions(keys, paths):
    for key, _ in keys:
        if key != "$**" and not any(
            not value and (key == path or key.startswith(path + "."))
            for path, value in paths.items()
        ):
            msg = "Compound index fields must be excluded from wildcardProjection"
            raise server_error(msg, code=7246210)


def covers_path(projection, path: str) -> bool:
    if projection is None:
        return False
    return _covers_flat_path(dict(_projection_paths(projection)), path)


def _covers_flat_path(projection, path):
    if path == "_id" or path.startswith("_id."):
        return any(
            include and (path == key or path.startswith(key + "."))
            for key, include in projection.items()
        )
    for prefix, include in projection.items():
        if path == prefix or path.startswith(prefix + "."):
            return bool(include)
    return not any(value for key, value in projection.items() if key != "_id") and (
        len(projection) > 1 or not projection.get("_id")
    )


def projected_leaves(document, projection) -> Iterator[tuple[str, object]]:
    paths = dict(_projection_paths(projection))

    def walk(path, value):
        if isinstance(value, dict):
            for name, child in value.items():
                # Literal dots in BSON keys do not denote nested query paths.
                if "." not in name:
                    yield from walk(f"{path}.{name}" if path else name, child)
        elif isinstance(value, list):
            for child in value:
                yield from walk(path, child)
        elif _covers_flat_path(paths, path):
            yield path, value

    yield from walk("", document)
