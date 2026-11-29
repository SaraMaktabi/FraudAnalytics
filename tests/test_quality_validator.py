"""Tests unitaires du moteur Great Expectations de FraudAnalytics."""

from __future__ import annotations

import unittest

from pyspark.sql import Row, SparkSession
from pyspark.sql.types import StringType, StructField, StructType

from quality.great_expectations.expectations.mcc import mcc_expectations
from quality.validator import DataQualityError, DataQualityValidator


class QualityValidatorTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .appName("FraudAnalytics-Quality-Validator-Tests")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def make_df(self, rows):
        return self.spark.createDataFrame(
            [Row(mcc=mcc, description=description) for mcc, description in rows],
            schema=StructType(
                [
                    StructField("mcc", StringType(), True),
                    StructField("description", StringType(), True),
                ]
            ),
        )

    def make_validator(self):
        validator = DataQualityValidator()
        validator.register("mcc", mcc_expectations())
        return validator

    def test_mcc_suite_contains_seven_expectations(self):
        expectations = mcc_expectations()
        self.assertEqual(len(expectations), 7)
        self.assertEqual(
            {expectation.expectation_type for expectation in expectations},
            {
                "expect_table_columns_to_match_set",
                "expect_table_row_count_to_be_between",
                "expect_column_values_to_not_be_null",
                "expect_column_values_to_be_unique",
                "expect_column_values_to_match_regex",
            },
        )

    def test_conforming_mcc_dataframe_passes(self):
        result = self.make_validator().validate(
            self.make_df([("0001", "Description A"), ("0002", "Description B")]),
            "mcc",
        )
        self.assertTrue(result.success)
        self.assertEqual(result.statistics["evaluated_expectations"], 7)

    def test_null_mcc_raises_data_quality_error(self):
        with self.assertRaises(DataQualityError):
            self.make_validator().validate(self.make_df([(None, "Description")]), "mcc")

    def test_duplicate_mcc_raises_data_quality_error(self):
        with self.assertRaises(DataQualityError):
            self.make_validator().validate(
                self.make_df([("0001", "A"), ("0001", "B")]),
                "mcc",
            )

    def test_invalid_mcc_format_raises_data_quality_error(self):
        with self.assertRaises(DataQualityError):
            self.make_validator().validate(self.make_df([("ABC", "Description")]), "mcc")

    def test_null_or_empty_description_raises_data_quality_error(self):
        with self.assertRaises(DataQualityError):
            self.make_validator().validate(self.make_df([("0001", None)]), "mcc")
        with self.assertRaises(DataQualityError):
            self.make_validator().validate(self.make_df([("0001", "")]), "mcc")

    def test_incomplete_schema_raises_data_quality_error(self):
        validator = self.make_validator()
        frame = self.spark.createDataFrame([Row(mcc="0001")])
        with self.assertRaises(DataQualityError):
            validator.validate(frame, "mcc")

    def test_empty_table_raises_data_quality_error(self):
        frame = self.spark.createDataFrame([], "mcc string, description string")
        with self.assertRaises(DataQualityError):
            self.make_validator().validate(frame, "mcc")

    def test_fail_on_error_false_returns_failed_result(self):
        result = self.make_validator().validate(
            self.make_df([("ABC", "Description")]),
            "mcc",
            fail_on_error=False,
        )
        self.assertFalse(result.success)

    def test_registered_validation_can_be_reused(self):
        validator = self.make_validator()
        first = validator.validate(self.make_df([("0001", "A")]), "mcc")
        second = validator.validate(self.make_df([("0002", "B")]), "mcc")
        self.assertTrue(first.success)
        self.assertTrue(second.success)

    def test_real_bronze_mcc_validation(self):
        frame = self.spark.read.format("delta").load("s3a://bronze/mcc")
        self.assertEqual(frame.count(), 109)

        result = self.make_validator().validate(frame, "mcc")

        self.assertTrue(result.success)
        self.assertEqual(result.statistics["evaluated_expectations"], 7)
        self.assertEqual(result.statistics["successful_expectations"], 7)


if __name__ == "__main__":
    unittest.main()
