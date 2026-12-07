"""Encode public client requests without changing the internal runtime codec."""

from collections.abc import Mapping
from datetime import datetime
from uuid import UUID

from mongoeco.core import codec
from mongoeco.core.bson_raw import decode_bson_document
from mongoeco.core.bson_scalars import INT64_MAX, INT64_MIN
from mongoeco.core.bson_size import (
    BSON_OBJECT_TOO_LARGE, MAX_DOCUMENT_BYTES, MAX_INTERNAL_DOCUMENT_BYTES,
    bson_document_size, bson_element_size, oversized_sequence_message,
)
from mongoeco.core.server_errors import ErrorScope, server_error
from mongoeco.core.bson_values import regex_parts
from mongoeco.core.codec import DocumentCodec
from mongoeco.types import (
    Binary,
    CodecOptions,
    DBRef,
    Decimal128,
    ObjectId,
    Regex,
    Timestamp,
    UuidRepresentation,
)


try:
    from bson import BSON
    from bson.codec_options import CodecOptions as DriverCodecOptions
    from bson.errors import InvalidDocument, InvalidStringData
    from bson.raw_bson import RawBSONDocument
    from pymongo.errors import DocumentTooLarge
except ImportError:  # pragma: no cover - optional SDK profile
    BSON = None

    class InvalidDocument(Exception):  # noqa: N818 - BSON exception spelling
        """Portable counterpart of the driver's client BSON error."""

    class InvalidStringData(Exception):  # noqa: N818 - BSON exception spelling
        """Portable counterpart of invalid UTF-8 in a BSON cstring."""


if BSON is None:  # pragma: no cover - optional SDK profile

    class DocumentTooLarge(InvalidDocument):
        """Portable counterpart of an operation exceeding its message frame."""


if BSON is not None:
    _DRIVER_CODEC_OPTIONS = {
        mode: DriverCodecOptions(uuid_representation=mode.value)
        for mode in UuidRepresentation
    }


def _invalid(value):
    message = f"cannot encode object: {value!r}, of type: {type(value)!r}"
    return InvalidDocument(message)


def _driver_value(value):  # noqa: PLR0911 - public BSON adaptation
    # Adapt only the library's public BSON types. Runtime numeric wrappers are
    # not public input, even though to_pymongo can materialize them as output.
    if isinstance(value, DocumentCodec._BSON_WRAPPER_TYPES):
        raise _invalid(value)
    if isinstance(value, RawBSONDocument):
        # The SDK copies its encoded bytes, preserving undefined and field order.
        return value
    if isinstance(value, Mapping):
        return {key: _driver_value(item) for key, item in value.items()}
    if isinstance(value, list | tuple):
        return [_driver_value(item) for item in value]
    if codec.BsonCode is not None and isinstance(value, codec.BsonCode):
        return codec.BsonCode(
            str.__str__(value),
            None if value.scope is None else _driver_value(value.scope),
        )
    if isinstance(value, DBRef):
        return _driver_value(value.as_document())
    if codec.BsonDBRef is not None and isinstance(value, codec.BsonDBRef):
        return _driver_value(value.as_doc())
    if isinstance(value, Binary | Decimal128 | ObjectId | Regex | Timestamp):
        return DocumentCodec.to_pymongo(value)
    # In particular, do not coerce Decimal, bytearray, set or arbitrary objects.
    # The driver owns rejection and the precise exception class.
    return value


def _portable_value(value, options):  # noqa: PLR0911, PLR0912 - closed BSON input dispatch
    if isinstance(value, Mapping):
        result = {}
        for key, item in value.items():
            if not isinstance(key, str):
                raise _invalid(key)
            if "\x00" in key:
                message = "BSON keys must not contain a NUL character"
                raise InvalidDocument(message)
            str.encode(key, "utf-8")
            result[key] = _portable_value(item, options)
        return result
    if isinstance(value, list | tuple):
        return [_portable_value(item, options) for item in value]
    if value is None or isinstance(value, bool | float | bytes):
        return value
    if isinstance(value, int):
        if not INT64_MIN <= value <= INT64_MAX:
            message = "MongoDB can only handle up to 8-byte ints"
            raise OverflowError(message)
        return value
    if isinstance(value, str):
        str.encode(value, "utf-8")
        return value
    if isinstance(value, UUID):
        mode = options.uuid_representation
        if mode is UuidRepresentation.UNSPECIFIED:
            message = (
                "cannot encode native uuid.UUID with UuidRepresentation.UNSPECIFIED"
            )
            raise ValueError(message)
        if mode is UuidRepresentation.STANDARD:
            return value
        payload = value.bytes
        if mode is UuidRepresentation.JAVA_LEGACY:
            payload = payload[:8][::-1] + payload[8:][::-1]
        elif mode is UuidRepresentation.CSHARP_LEGACY:
            payload = value.bytes_le
        return Binary(payload, 3)
    if isinstance(value, DBRef):
        document = _portable_value(value.as_document(), options)
        return DBRef(
            document["$ref"],
            document["$id"],
            document.get("$db"),
            {
                key: item
                for key, item in document.items()
                if key not in {"$ref", "$id", "$db"}
            },
        )
    regex = regex_parts(value)
    if regex is not None:
        pattern, flags = regex
        if isinstance(pattern, bytes):
            try:
                pattern = pattern.decode("utf-8")
            except UnicodeDecodeError as error:
                raise InvalidStringData(str(error)) from error
        str.encode(pattern, "utf-8")
        if "\x00" in pattern:
            message = "regex patterns must not contain a NUL character"
            raise InvalidDocument(message)
        return Regex(pattern, flags)
    if isinstance(value, datetime | ObjectId | Decimal128 | Timestamp):
        return value
    raise _invalid(value)


def _encode_bson_document(document, *, codec_options: CodecOptions):
    if BSON is None:
        value = _portable_value(document, codec_options)
        return value, None
    options = _DRIVER_CODEC_OPTIONS[codec_options.uuid_representation]
    raw = BSON.encode(_driver_value(document), codec_options=options)
    # SDK document decoding would canonicalize DBRef-shaped literals. The raw
    # reader retains field order and defers that interpretation to its owner.
    return decode_bson_document(raw), len(raw)


MAX_WRITE_BATCH_COUNT = 100_000
MAX_WRITE_MESSAGE_BYTES = 48_000_000
SESSION_ID_ELEMENT_BYTES = 36
# PyMongo reserves two bytes less than the server's 16 KiB internal allowance.
_COMMAND_LIMIT = MAX_INTERNAL_DOCUMENT_BYTES - 2
_WRITE_SEQUENCES = {"insert": "documents", "update": "updates", "delete": "deletes"}


def encode_bson_request(
    document, *, codec_options: CodecOptions, command_database=None, acknowledged=True
):
    """Admit and normalize one client request at its actual encoding boundary."""
    encoded, length = _encode_bson_document(document, codec_options=codec_options)
    if command_database is not None:
        _check_write_command_size(encoded, length, command_database, acknowledged)
    return encoded


def _check_write_command_size(command, length, database, acknowledged):
    name = next(iter(command), "")
    sequence = _WRITE_SEQUENCES.get(name)
    if sequence is None and name.lower() != "findandmodify":
        return
    size = length or bson_document_size(command)
    size += bson_element_size("$db", database)
    if "$db" in command:
        size -= bson_element_size("$db", command["$db"])
    if acknowledged and "lsid" not in command:
        size += SESSION_ID_ELEMENT_BYTES
    if size <= (_COMMAND_LIMIT if acknowledged else MAX_DOCUMENT_BYTES):
        return
    entries = command.get(sequence)
    if isinstance(entries, list):
        # OP_MSG replaces the embedded BSON array with a document sequence.
        size -= 2 + sum(2 + len(str(i)) for i in range(len(entries)))
        if not acknowledged and any(
            bson_document_size(doc) > MAX_DOCUMENT_BYTES for doc in entries
        ):
            raise _document_too_large(sequence, size)
    if size > _COMMAND_LIMIT:
        if name == "insert":
            message = (
                f"BSON document too large ({size} bytes) - the connected server "
                f"supports BSON document sizes up to {_COMMAND_LIMIT} bytes."
            )
        else:
            message = f"{name} command document too large"
        raise DocumentTooLarge(message)


def _document_too_large(sequence_name, size):
    if sequence_name == "documents":
        message = (
            f"BSON document too large ({size} bytes) - the connected server "
            f"supports BSON document sizes up to {MAX_DOCUMENT_BYTES} bytes."
        )
    else:
        operation = "update" if sequence_name == "updates" else "delete"
        message = f"{operation} command document too large"
    return DocumentTooLarge(message)


def iter_bson_write_frames(  # noqa: PLR0913 - physical frame and negotiated limits
    command,
    operations,
    *,
    codec_options,
    sequence_name,
    max_message_size,
    max_count=MAX_WRITE_BATCH_COUNT,
    acknowledged=True,
    dialect="7.0",
):
    """Admit a whole physical frame before publishing any of its documents."""
    # For ordered w=0, PyMongo observes each frame until a single operation
    # remains. Only that final singleton uses an unacknowledged message.
    ordered_count = (
        len(operations) if not acknowledged and command.get("ordered") else 0
    )
    sent = 0
    operations = iter(operations)
    overhead = 16 + 4 + 1 + 1 + 4 + len(sequence_name.encode("utf-8")) + 1
    lookahead = None
    exhausted = False
    while not exhausted:
        frame_ack = acknowledged or ordered_count - sent > 1
        frame_command = command if frame_ack else {**command, "writeConcern": {"w": 0}}
        header, length = _encode_bson_document(
            frame_command, codec_options=codec_options
        )
        size = overhead + (length or bson_document_size(header))
        current = []
        server_error_message = None
        while len(current) < max_count:
            if lookahead is None:
                try:
                    operation = next(operations)
                except StopIteration:
                    exhausted = True
                    break
                encoded, length = _encode_bson_document(
                    operation, codec_options=codec_options
                )
                length = length or bson_document_size(encoded)
            else:
                encoded, length = lookahead
                lookahead = None
            if not frame_ack and length > MAX_DOCUMENT_BYTES:
                raise _document_too_large(sequence_name, length)
            if size + length > max_message_size:
                if not current:
                    raise _document_too_large(sequence_name, length)
                lookahead = encoded, length
                break
            if length > MAX_INTERNAL_DOCUMENT_BYTES and server_error_message is None:
                server_error_message = oversized_sequence_message(
                    length, encoded, dialect
                )
            current.append(encoded)
            size += length
        # Invalid BSON elsewhere in the unsent frame wins over server-side size errors.
        if server_error_message is not None:
            if not acknowledged:
                # The driver received a server rejection for an intermediate
                # ordered frame. Signal the end of the entire logical bulk.
                yield header, None
                return
            raise server_error(
                server_error_message,
                code=BSON_OBJECT_TOO_LARGE,
                scope=ErrorScope.COMMAND,
            )
        if current:
            sent += len(current)
            yield header, current


_BSON_ARGUMENTS = frozenset(
    {
        "filter_spec",
        "projection",
        "pipeline",
        "update_spec",
        "replacement",
        "array_filters",
        "let",
        "comment",
        "collation",
        "max_time_ms",
        "skip",
        "limit",
        "batch_size",
        "key",
    }
)


def encode_operation_bson(options, *, codec_options):
    """Encode BSON arguments together; preserve non-BSON API/session arguments."""
    from mongoeco.api.argument_validation import (  # noqa: PLC0415
        normalize_sort_spec,
        projection_document,
        sort_document,
        validate_batch_size,
        validate_max_time_ms,
    )
    from mongoeco.api.operations import (  # noqa: PLC0415
        _normalize_limit,
        _normalize_skip,
    )

    for name, validator in (
        ("max_time_ms", validate_max_time_ms),
        ("batch_size", validate_batch_size),
        ("skip", _normalize_skip),
        ("limit", _normalize_limit),
    ):
        if options.get(name) is not None:
            validator(options[name])

    request = {
        name: value
        for name, value in options.items()
        if name in _BSON_ARGUMENTS and value is not None
    }
    if "projection" in request:
        request["projection"] = projection_document(request["projection"])
    for field in ("sort", "hint"):
        value = options.get(field)
        if value is not None:
            if field == "hint" and isinstance(value, str):
                request[field] = value
            else:
                request[field] = (
                    sort_document(value)
                    if field == "sort"
                    else dict(normalize_sort_spec(value))
                )
    encoded = encode_bson_request(request, codec_options=codec_options)
    for field in ("sort", "hint"):
        if isinstance(encoded.get(field), dict):
            encoded[field] = (
                normalize_sort_spec(encoded[field])
                if field == "sort"
                else list(encoded[field].items())
            )
    return {**options, **encoded}


def encode_write_operation_bson(  # noqa: PLR0913 - command grammar and codec boundary
    options,
    *,
    codec_options,
    database,
    collection,
    change,
    find_modify=False,
    write_concern=None,
):
    """Encode the actual command header and entry, preserving client error order."""
    modifying = change in {"update", "update_many", "replacement"}
    name = "findAndModify" if find_modify else "update" if modifying else "delete"
    header = {
        name: collection,
        **({"writeConcern": write_concern} if write_concern is not None else {}),
    }
    if find_modify:
        header["query"] = options["filter_spec"]
        header["new"] = options.get("return_document", False)
        item = header
        fields = (
            ("let", "let"),
            ("max_time_ms", "maxTimeMS"),
            ("update_spec", "update"),
            ("replacement", "update"),
            ("comment", "comment"),
            ("projection", "fields"),
            ("sort", "sort"),
            ("upsert", "upsert"),
            ("array_filters", "arrayFilters"),
            ("hint", "hint"),
            ("bypass_document_validation", "bypassDocumentValidation"),
            ("collation", "collation"),
        )
        if not modifying:
            header["remove"] = True
    else:
        header["ordered"] = True
        item = {"q": options["filter_spec"]}
        if modifying:
            item["multi"] = change == "update_many"
        else:
            item["limit"] = int(change == "delete_one")
        fields = (
            ("let", "let"),
            ("comment", "comment"),
            ("bypass_document_validation", "bypassDocumentValidation"),
            ("update_spec", "u"),
            ("replacement", "u"),
            ("upsert", "upsert"),
            ("collation", "collation"),
            ("array_filters", "arrayFilters"),
            ("hint", "hint"),
            ("sort", "sort"),
        )
    header_options = {"let", "comment", "bypass_document_validation"}
    for key, wire_key in fields:
        value = options.get(key)
        if value is not None and not (
            key == "bypass_document_validation" and value is False
        ):
            (header if key in header_options else item)[wire_key] = value
    if not find_modify:
        header[_WRITE_SEQUENCES[name]] = [item]
    encoded = encode_bson_request(
        header,
        codec_options=codec_options,
        command_database=database,
        acknowledged=write_concern is None,
    )
    entry = encoded if find_modify else encoded[_WRITE_SEQUENCES[name]][0]
    result = dict(options)
    result["filter_spec"] = entry["query" if find_modify else "q"]
    for key, wire_key in fields:
        owner = encoded if key in header_options else entry
        if key in options and wire_key in owner and options[key] is not None:
            result[key] = owner[wire_key]
    for field in ("sort", "hint"):
        if isinstance(result.get(field), dict):
            result[field] = list(result[field].items())
    return result
