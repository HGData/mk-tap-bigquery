"""Tests for writing numbers and booleans as text where the stream declares text."""

import math
import unittest
from decimal import Decimal

from tap_bigquery.conform import conform_to_declared_text, text_declared_properties

TEXT = {"type": ["string", "null"]}
NUMBER = {"type": ["number", "null"]}
INTEGER = {"type": ["integer", "null"]}
BOOLEAN = {"type": ["boolean", "null"]}
DATE_TIME = {"type": ["string", "null"], "format": "date-time"}
INTEGER_OR_TEXT = {"type": ["integer", "string", "null"]}


def conform(record, properties, on_convert=None):
    return conform_to_declared_text(record, text_declared_properties(properties), on_convert)


class TestTextDeclaredProperties(unittest.TestCase):
    """Only plain text declarations are candidates for conversion."""

    def test_only_plain_text_declarations_qualify(self):
        properties = {
            "t": TEXT,
            "s": {"type": "string"},
            "it": INTEGER_OR_TEXT,
            "n": NUMBER,
            "d": DATE_TIME,
            "u": {"anyOf": [{"type": "string"}]},
        }
        self.assertEqual(text_declared_properties(properties), {
            "t": frozenset({"string", "null"}),
            "s": frozenset({"string"}),
            "it": frozenset({"integer", "string", "null"}),
        })


class TestConformToDeclaredText(unittest.TestCase):
    """A value changes only when its column is declared as plain text and it is a number or boolean."""

    def test_float_declared_as_text_is_written_as_its_text(self):
        # The value and column that failed a production pull.
        record = {"account_active_project_percent_change_30days": -50.0}
        conform(record, {"account_active_project_percent_change_30days": TEXT})
        self.assertEqual(record, {"account_active_project_percent_change_30days": "-50.0"})

    def test_other_scalars_declared_as_text_take_their_json_spelling(self):
        record = {"i": 42, "t": True, "f": False, "d": Decimal("-50.5"), "small": Decimal("1E-7")}
        conform(record, dict.fromkeys(record, TEXT))
        self.assertEqual(record, {"i": "42", "t": "true", "f": "false", "d": "-50.5", "small": "0.0000001"})

    def test_values_whose_type_is_declared_are_left_alone(self):
        record = {"a": -66.67, "b": 3, "c": 4, "d": "x", "e": True, "f": None}
        conform(record, {"a": NUMBER, "b": INTEGER, "c": NUMBER, "d": TEXT, "e": BOOLEAN, "f": TEXT})
        self.assertEqual(record, {"a": -66.67, "b": 3, "c": 4, "d": "x", "e": True, "f": None})
        self.assertIsInstance(record["a"], float)
        self.assertIs(record["e"], True)

    def test_a_column_with_a_format_is_left_for_the_writer(self):
        # Written as text under date-time, -50.0 would be parsed into a wrong date.
        record = {"updated_at": -50.0}
        conform(record, {"updated_at": DATE_TIME})
        self.assertEqual(record, {"updated_at": -50.0})

    def test_integral_numbers_are_allowed_where_integer_is_declared(self):
        record = {"f": 5.0, "d": Decimal("5"), "frac": 5.5}
        conform(record, dict.fromkeys(record, INTEGER_OR_TEXT))
        self.assertEqual(record, {"f": 5.0, "d": Decimal("5"), "frac": "5.5"})

    def test_nested_values_are_left_for_the_writer(self):
        record = {"o": {"k": 1}, "l": [1, "a"]}
        conform(record, dict.fromkeys(record, TEXT))
        self.assertEqual(record, {"o": {"k": 1}, "l": [1, "a"]})

    def test_text_under_a_numeric_declaration_is_left_for_the_writer(self):
        record = {"n": "abc"}
        conform(record, {"n": NUMBER})
        self.assertEqual(record, {"n": "abc"})

    def test_undeclared_properties_are_left_alone(self):
        record = {"missing": 1.5}
        conform(record, {})
        self.assertEqual(record, {"missing": 1.5})

    def test_non_finite_numbers_are_not_converted(self):
        # Infinite floats are dropped before this step, and the SDK writes NaN as null after it.
        record = {"nan": float("nan"), "inf": float("inf"), "dnan": Decimal("NaN"), "dinf": Decimal("Infinity")}
        conform(record, dict.fromkeys(record, TEXT))
        self.assertTrue(math.isnan(record["nan"]))
        self.assertEqual(record["inf"], float("inf"))
        self.assertTrue(record["dnan"].is_nan())
        self.assertEqual(record["dinf"], Decimal("Infinity"))

    def test_each_value_written_as_text_is_reported_with_its_type(self):
        seen = []
        record = {"a": 1.5, "b": "ok", "c": 2, "t": True}
        conform(record, dict.fromkeys(record, TEXT), lambda name, kind: seen.append((name, kind)))
        self.assertEqual(seen, [("a", "number"), ("c", "integer"), ("t", "boolean")])
