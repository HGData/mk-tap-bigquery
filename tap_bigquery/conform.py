"""Bring record values in line with the JSON types their stream declared.

The S3 writer after this tap checks each record against the stream's schema and
fails the whole pull on the first value whose type the schema does not allow.
The declared types come from the stored schema of the table or view, while the
values come from the query result, so a column can be declared as text and still
arrive as a number or a boolean. Such a value is written as its text here, so the
record matches what was declared.

Only top-level numbers and booleans under a plain text declaration change. A
column that declares a format, such as date-time, keeps its value, because the
writer would parse a number written there as text into a wrong date. Nested
values keep theirs too, so a BigQuery JSON column, which reflects as text, still
fails at the writer on an object or array cell, as it did before.
"""

from __future__ import annotations

import math
from decimal import Decimal
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable


def text_declared_properties(properties: dict) -> dict[str, frozenset[str]]:
    """Return the properties declared as plain text, with their declared types.

    Computed once per stream, so the per-record step looks only at these.

    Args:
        properties: The "properties" of the stream's schema.

    Returns:
        Each property whose declared types include "string" and that declares no
        format, mapped to its declared type names.
    """
    text_declared = {}
    for name, property_schema in properties.items():
        if not isinstance(property_schema, dict) or "format" in property_schema:
            continue
        declared = property_schema.get("type")
        if isinstance(declared, str):
            declared = [declared]
        if not isinstance(declared, list) or "string" not in declared:
            continue
        text_declared[name] = frozenset(t for t in declared if isinstance(t, str))
    return text_declared


def _as_text(value: object, declared: frozenset[str]) -> tuple[str, str] | None:
    """Return the JSON type and the text of a value its declaration does not allow.

    Args:
        value: A top-level record value.
        declared: The JSON types its column declares, "string" among them.

    Returns:
        The value's JSON type name and its text, or None to leave the value as it
        is. Non-finite numbers are never converted: this stream drops infinite
        floats before this step, and the SDK writes NaN as null after it.
    """
    if isinstance(value, bool):
        return None if "boolean" in declared else ("boolean", "true" if value else "false")
    if isinstance(value, int):
        return None if declared & {"integer", "number"} else ("integer", str(value))
    if isinstance(value, float):
        if "number" in declared or not math.isfinite(value):
            return None
        if "integer" in declared and value.is_integer():
            return None
        return ("number", repr(value))
    if isinstance(value, Decimal):
        if "number" in declared or not value.is_finite():
            return None
        if "integer" in declared and value == value.to_integral_value():
            return None
        return ("number", format(value, "f"))
    return None


def conform_to_declared_text(
    record: dict,
    text_declared: dict[str, frozenset[str]],
    on_convert: Callable[[str, str], None] | None = None,
) -> dict:
    """Write as text each number or boolean whose column is declared as plain text.

    Args:
        record: The record to conform; it is changed in place.
        text_declared: The stream's plain-text properties, from
            text_declared_properties.
        on_convert: Called with the property name and the value's JSON type for
            each value written as text.

    Returns:
        The same record.
    """
    for name, declared in text_declared.items():
        value = record.get(name)
        if value is None:
            continue
        converted = _as_text(value, declared)
        if converted is None:
            continue
        value_type, record[name] = converted
        if on_convert is not None:
            on_convert(name, value_type)
    return record
