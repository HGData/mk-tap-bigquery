"""Bring record values in line with the JSON types their stream declared.

The S3 writer after this tap checks each record against the stream's schema and
fails the whole pull on the first value whose type the schema does not allow.
The declared types come from the stored schema of the table or view, while the
values come from the query result, so a column can be declared as text and still
arrive as a number. Such a value is written as its text here. A value whose type
the schema already allows is left exactly as it is.
"""

from __future__ import annotations

import json
import math
from decimal import Decimal
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable


def _declared_types(property_schema: dict) -> set[str] | None:
    """Return the JSON types a property schema declares.

    Args:
        property_schema: One entry of the stream schema's properties.

    Returns:
        The declared type names, or None for a schema without a plain type.
    """
    declared = property_schema.get("type")
    if isinstance(declared, str):
        return {declared}
    if isinstance(declared, list):
        return {name for name in declared if isinstance(name, str)}
    return None


def _json_type(value: object) -> str | None:
    """Return the JSON-schema type name of a record value.

    Args:
        value: A record value.

    Returns:
        The type name, or None for a value JSON has no type name for.
    """
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int):
        return "integer"
    if isinstance(value, (float, Decimal)):
        return "number"
    if isinstance(value, str):
        return "string"
    if isinstance(value, dict):
        return "object"
    if isinstance(value, list):
        return "array"
    return None


def _as_text(value: object) -> str | None:
    """Return the text a value is written as when its column is declared as text.

    Booleans and nested values take their JSON spelling, not Python's.

    Args:
        value: A record value whose JSON type the schema does not allow.

    Returns:
        The value's text, or None to leave the value for the writer to judge.
    """
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, float):
        if math.isnan(value) or math.isinf(value):
            return None
        return repr(value)
    if isinstance(value, Decimal):
        return str(value) if value.is_finite() else None
    if isinstance(value, int):
        return str(value)
    if isinstance(value, (dict, list)):
        try:
            return json.dumps(value, separators=(",", ":"), default=_json_default, allow_nan=False)
        except ValueError:
            return None
    return None


def _json_default(value: object) -> str:
    """Return the JSON text for a nested value json cannot write on its own.

    Args:
        value: A date, time, Decimal or other nested value.

    Returns:
        Its ISO text when it has one, else its string form.
    """
    isoformat = getattr(value, "isoformat", None)
    return isoformat() if callable(isoformat) else str(value)


def conform_to_declared_text(
    record: dict,
    properties: dict,
    on_convert: Callable[[str, str], None] | None = None,
) -> dict:
    """Write as text each value declared as text that arrived as another JSON type.

    Only top-level values change, and only toward text. A null, a value whose
    type the schema allows, and a value of a column not declared as text are all
    left as they are, so a mismatch in any other direction still reaches the
    writer and fails as it did before.

    Args:
        record: The record to conform; it is changed in place.
        properties: The "properties" of the stream's schema.
        on_convert: Called with the property name and the value's JSON type for
            each value written as text.

    Returns:
        The same record.
    """
    for name, value in list(record.items()):
        if value is None:
            continue
        property_schema = properties.get(name)
        if not isinstance(property_schema, dict):
            continue
        declared = _declared_types(property_schema)
        value_type = _json_type(value)
        if declared is None or value_type is None or "string" not in declared:
            continue
        if value_type in declared or (value_type == "integer" and "number" in declared):
            continue
        text = _as_text(value)
        if text is None:
            continue
        record[name] = text
        if on_convert is not None:
            on_convert(name, value_type)
    return record
