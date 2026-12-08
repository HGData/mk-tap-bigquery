"""Tests the client BigQueryStream."""

import unittest
from unittest import mock
from tests.utils.mockinspector import MockInspector

from sqlalchemy import create_mock_engine, engine
from sqlalchemy.types import String, Double, Float
from sqlalchemy_bigquery import ARRAY, FLOAT64

from singer_sdk._singerlib import Catalog, CatalogEntry
from tap_bigquery.tap import TapBigQuery
from tap_bigquery.client import BigQueryConnector

from tests.test_core import SAMPLE_CONFIG

def dump(sql, *multiparams, **params):
    print(sql.compile(dialect=engine.dialect))


class TestClient(unittest.TestCase):
    """Test class for client tests."""

    mock_records = []

    def setUp(self):
        self.mock_config = SAMPLE_CONFIG
        # default catalog setup discovers streams
        self.mock_catalog = None
        TestClient.mock_records = []
        # Building a real bigquery.Client would need real credentials, so stub it
        # out. Auth selection itself is covered by tests/test_connector_auth.py.
        patcher = mock.patch.object(
            BigQueryConnector,
            "_create_bigquery_client",
            return_value=mock.MagicMock(),
        )
        self.addCleanup(patcher.stop)
        patcher.start()

    @mock.patch("sqlalchemy.create_engine", return_value=create_mock_engine('bigquery://mockprojectid', dump))
    @mock.patch("sqlalchemy.inspect", return_value=MockInspector(
            ['mock-schema'], 
            ['mock_table'],
            {
                'mock-schema.mock_table': [
                    { 'name': 'double_field', 'type': Double },
                    { 'name': 'double_infinity', 'type': Double },
                    { 'name': 'float_field', 'type': Float },
                    { 'name': 'float_infinity', 'type': Float },
                    { 'name': 'array_field', 'type': ARRAY(FLOAT64) },
                    { 'name': 'text_field', 'type': String },
                ],
            },
        )
    )
    def test_record_serialisable_post_processing(self, mock_engine, mock_inspector):
        # given a mock DB schema
        # given a mock DB table
        # given a tap instance with empty catalog
        tap = TapBigQuery(
            config=self.mock_config,
            catalog=self.mock_catalog,
        )
        # given an sqlachemy result set contains floats with infinity values
        self.mock_records.append({
            "double_field": 1.0,
            "double_infinity": float('inf'),
            "float_field": 1.0,
            "float_infinity": float('inf'),
            "array_field": [1.0, float('inf')],
            "array_struct_field": [{"value": 1.0}, {"value": float('inf')}],
            "array_struct_struct_field": [{"value": {"value": 1.0}}],
            "text_field": 2.5,
        })
        # when post_process, twice with a number in the column declared as text
        self.assertEqual(len(tap.streams), 1)
        stream = tap.streams['mock-schema-mock_table']
        with self.assertLogs(stream.logger, level="WARNING") as logs:
            record = stream.post_process(self.mock_records[0])
            stream.post_process({"text_field": 7.0})

        # expect invalid fields removed, so the result can be serialised by simplejson,
        # and the number written as its text
        json_output = BigQueryConnector().serialize_json(record)
        self.assertEqual(json_output, '{"double_field":1.0,"float_field":1.0,"array_field":[1.0]'
                         + ',"array_struct_field":[{"value":1.0},{}]'
                         + ',"array_struct_struct_field":[{"value":{"value":1.0}}]'
                         + ',"text_field":"2.5"'
                         + '}')
        # and the conversion reported once for the column, beside the infinities dropped
        conversions = [r.getMessage() for r in logs.records if "'text_field'" in r.getMessage()]
        self.assertEqual(conversions, [
            "Writing number values of 'text_field' as text: the stream's schema declares it as text",
        ])


    @mock.patch("sqlalchemy.create_engine", return_value=create_mock_engine('bigquery://mockprojectid', dump))
    @mock.patch("sqlalchemy.inspect", return_value=MockInspector(
            ['mock-schema'], 
            ['mock_table'],
            {
                'mock-schema.mock_table': [
                    { 'name': 'string_field', 'type': String(50) },
                    { 'name': 'float_field', 'type': Float },
                    { 'name': 'float_none', 'type': Float },
                ],
            },
        )
    )
    def test_record_serialisable(self, _mock_inspect, _mock_create_engine):
        # given a mock DB schema
        # given a mock DB table
        # given a tap instance with catalog discovered from sqlalchemy
        tap = TapBigQuery(
            config=self.mock_config,
            catalog=self.mock_catalog,
        )
        # given an sqlachemy result set contains floats with None values
        result_set = [{
            "string_field": "jam",
            "float_field": 0.0,
            "float_none": None,
        }]
        # when get_records
        self.assertEqual(len(tap.streams), 1)
        with mock.patch("singer_sdk.SQLStream.get_records", return_value=result_set):
            records = list(tap.streams['mock-schema-mock_table'].get_records(partition = None))

        # expect the one record back, serialisable by simplejson
        self.assertEqual(len(records), 1)
        for record in records:
            json_output = BigQueryConnector().serialize_json(record)
            self.assertEqual(json_output, '{"string_field":"jam","float_field":0.0,"float_none":null}')


    @mock.patch("sqlalchemy.create_engine", return_value=create_mock_engine('bigquery://mockprojectid', dump))
    @mock.patch("sqlalchemy.inspect", return_value=MockInspector())
    def test_catalog_supplied(self, _mock_inspect, _mock_create_engine):
        # given a mock DB schema
        # given a mock DB table
        # given a tap instance with catalog defining one dataset
        catalog_dict = {
            "streams": 
                CatalogEntry.from_dict(
                    {
                        "tap_stream_id": "mock_table",
                        "table_name": "mock-schema.mock_table",
                        "replication_method": "",
                        "key_properties": [],
                        "schema": {
                            "properties":{
                                "string_field":{
                                    "type":[
                                        "string",
                                        "null",
                                    ]
                                },
                                "float_field":{
                                    "type":[
                                        "float_value",
                                        "null",
                                    ]
                                },
                            },
                        },
                    }
                )
        }
        self.mock_catalog = Catalog(catalog_dict)
        tap = TapBigQuery(
            config=self.mock_config,
            catalog=self.mock_catalog,
        )
        # given an sqlachemy result set contains floats with None values
        result_set = [{
            "string_field": "jam",
            "float_field": 0.0,
        }]
        # when get_records
        self.assertEqual(len(tap.streams), 1)
        with mock.patch("singer_sdk.SQLStream.get_records", return_value=result_set):
            records = list(tap.streams['mock_table'].get_records(partition = None))

        # expect the one record back, serialisable by simplejson
        self.assertEqual(len(records), 1)
        for record in records:
            json_output = BigQueryConnector().serialize_json(record)
            self.assertEqual(json_output, '{"string_field":"jam","float_field":0.0}')


    @mock.patch("sqlalchemy.create_engine", return_value=create_mock_engine('bigquery://mockprojectid', dump))
    @mock.patch("sqlalchemy.inspect", return_value=MockInspector(
            ['mock-schema'], 
            ['mock_table'],
            {
                'mock-schema.mock_table': [
                    { 'name': 'string_field', 'type': String(50) },
                ],
            },
        )
    )
    def test_catalog_discovery(self, _mock_inspect, _mock_create_engine):
        # given a mock DB schema
        # given a mock DB table
        # given a tap instance with catalog discovered from sqlalchemy
        tap = TapBigQuery(
            config=self.mock_config,
            catalog=self.mock_catalog,
        )
        # given an sqlachemy result set holding one string
        result_set = [{
            "string_field": "jam",
        }]
        # when get_records
        self.assertEqual(len(tap.streams), 1)
        with mock.patch("singer_sdk.SQLStream.get_records", return_value=result_set):
            records = list(tap.streams['mock-schema-mock_table'].get_records(partition = None))

        # expect the one record back, serialisable by simplejson
        self.assertEqual(len(records), 1)
        for record in records:
            json_output = BigQueryConnector().serialize_json(record)
            self.assertEqual(json_output, '{"string_field":"jam"}')
