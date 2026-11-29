"""Tests de persistance des résultats Great Expectations."""

from __future__ import annotations

import shutil
import tempfile
import unittest

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from quality.great_expectations.expectations.mcc import mcc_expectations
from quality.validator import DataQualityError, DataQualityValidator


class QualityReportingTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .master("local[2]")
            .appName("FraudAnalytics-Quality-Reporting-Tests")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("WARN")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def setUp(self):
        self.path = tempfile.mkdtemp(prefix="fraudanalytics-quality-")

    def tearDown(self):
        shutil.rmtree(self.path, ignore_errors=True)

    def mcc(self, valid=True):
        description = "Grocery stores" if valid else None
        return self.spark.createDataFrame(
            [("5411", description)],
            "mcc string, description string",
        )

    def validator(self, name="mcc"):
        validator = DataQualityValidator(
            persist_results=True,
            quality_path=self.path,
        )
        validator.register(name, mcc_expectations())
        return validator

    def test_successful_validation_is_persisted(self):
        result = self.validator().validate(self.mcc(), "mcc")
        self.assertTrue(result.success)
        report = self.spark.read.format("delta").load(self.path)
        self.assertEqual(report.count(), 1)
        self.assertTrue(report.first()["success"])

    def test_failed_validation_is_persisted_before_error(self):
        validator = self.validator()
        with self.assertRaises(DataQualityError):
            validator.validate(self.mcc(valid=False), "mcc")

        report = self.spark.read.format("delta").load(self.path)
        self.assertEqual(report.count(), 1)
        self.assertFalse(report.first()["success"])

    def test_history_is_appended_and_schema_contains_no_business_data(self):
        validator = self.validator("first")
        validator.validate(self.mcc(), "first")

        second = DataQualityValidator(
            persist_results=True,
            quality_path=self.path,
        )
        second.register("second", mcc_expectations())
        second.validate(self.mcc(), "second")

        report = self.spark.read.format("delta").load(self.path)
        self.assertEqual(report.count(), 2)
        self.assertEqual(
            report.schema.simpleString(),
            "struct<validation_id:string,validation_name:string,validated_at:timestamp,"
            "evaluated_expectations:int,successful_expectations:int,"
            "unsuccessful_expectations:int,success_percent:double,success:boolean,"
            "failed_rules:array<string>,duration_seconds:double>",
        )
        for forbidden in ("transaction_id", "card_id", "amount", "merchant_id"):
            self.assertNotIn(forbidden, report.columns)
        self.assertEqual(report.filter(F.col("validation_name").isNull()).count(), 0)


if __name__ == "__main__":
    unittest.main()
