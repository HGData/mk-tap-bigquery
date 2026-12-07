"""Tests for writing values as text where the stream declares text."""

import datetime
import math
import unittest
from decimal import Decimal

from tap_bigquery.conform import conform_to_declared_text

TEXT = {"type": ["string", "null"]}
NUMBER = {"type": ["number", "null"]}
INTEGER = {"type": ["integer", "null"]}
BOOLEAN = {"type": ["boolean", "null"]}


class TestConformToDeclaredText(unittest.TestCase):
    """A value changes only when its column is declared as text and it is not text."""

    def test_float_declared_as_text_is_written_as_its_text(self):
        # The value and column that failed a production pull.
        record = {"account_active_project_percent_change_30days": -50.0}
        conform_to_declared_text(record, {"account_active_project_percent_change_30days": TEXT})
        self.assertEqual(record, {"account_active_project_percent_change_30days": "-50.0"})

    def test_values_whose_type_is_declared_are_left_alone(self):
        record = {"a": -66.67, "b": 3, "c": 4, "d": "x", "e": True, "f": None}
        properties = {"a": NUMBER, "b": INTEGER, "c": NUMBER, "d": TEXT, "e": BOOLEAN, "f": TEXT}
        conform_to_declared_text(record, properties)
        self.assertEqual(record, {"a": -66.67, "b": 3, "c": 4, "d": "x", "e": True, "f": None})
        self.assertIsInstance(record["a"], float)
        self.assertIsInstance(record["b"], int)
        self.assertIs(record["e"], True)

    def test_other_scalars_declared_as_text_take_their_json_spelling(self):
        record = {"i": 42, "t": True, "f": False, "d": Decimal("-50.5")}
        conform_to_declared_text(record, dict.fromkeys(record, TEXT))
        self.assertEqual(record, {"i": "42", "t": "true", "f": "false", "d": "-50.5"})

    def test_nested_values_declared_as_text_become_json_text(self):
        record = {"o": {"k": 1}, "l": [1, "a"]}
        conform_to_declared_text(record, dict.fromkeys(record, TEXT))
        self.assertEqual(record, {"o": '{"k":1}', "l": '[1,"a"]'})

    def test_text_under_a_numeric_declaration_is_left_for_the_writer(self):
        record = {"n": "abc"}
        conform_to_declared_text(record, {"n": NUMBER})
        self.assertEqual(record, {"n": "abc"})

    def test_undeclared_and_untyped_properties_are_left_alone(self):
        record = {"missing": 1.5, "anyof": 2.5}
        conform_to_declared_text(record, {"anyof": {"anyOf": [{"type": "string"}]}})
        self.assertEqual(record, {"missing": 1.5, "anyof": 2.5})

    def test_non_finite_floats_are_left_alone(self):
        record = {"nan": float("nan"), "inf": float("inf")}
        conform_to_declared_text(record, dict.fromkeys(record, TEXT))
        self.assertTrue(math.isnan(record["nan"]))
        self.assertEqual(record["inf"], float("inf"))

    def test_each_value_written_as_text_is_reported(self):
        seen = []
        record = {"a": 1.0, "b": "ok", "c": 2}
        conform_to_declared_text(record, dict.fromkeys(record, TEXT), lambda name, kind: seen.append((name, kind)))
        self.assertEqual(seen, [("a", "number"), ("c", "integer")])

    def test_non_finite_decimals_are_left_alone(self):
        record = {"nan": Decimal("NaN"), "inf": Decimal("Infinity")}
        conform_to_declared_text(record, dict.fromkeys(record, TEXT))
        self.assertTrue(record["nan"].is_nan())
        self.assertEqual(record["inf"], Decimal("Infinity"))

    def test_nested_values_that_cannot_be_valid_json_are_left_alone(self):
        record = {"o": {"n": float("nan")}}
        conform_to_declared_text(record, {"o": TEXT})
        self.assertTrue(math.isnan(record["o"]["n"]))

    def test_nested_dates_and_decimals_take_their_text(self):
        record = {"o": {"at": datetime.datetime(2026, 12, 7, 8, 51, 25), "d": Decimal("1.5")}}
        conform_to_declared_text(record, {"o": TEXT})
        self.assertEqual(record, {"o": '{"at":"2026-12-07T08:51:25","d":"1.5"}'})
