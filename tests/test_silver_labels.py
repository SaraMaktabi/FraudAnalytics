"""Tests des contrôles Silver appliqués aux labels de fraude."""

from __future__ import annotations

import unittest

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from quality.great_expectations.expectations.labels import labels_expectations
from quality.validator import DataQualityError, DataQualityValidator


class SilverLabelsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .master("local[2]")
            .appName("FraudAnalytics-Silver-Labels-Tests")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("WARN")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def labels(self, rows):
        return self.spark.createDataFrame(
            rows,
            "transaction_id string, is_fraud int",
        )

    def validate(self, frame, name):
        validator = DataQualityValidator()
        validator.register(name, labels_expectations())
        return validator.validate(frame, name)

    def test_valid_labels_pass(self):
        result = self.validate(
            self.labels([("t1", 0), ("t2", 1)]),
            "valid_labels",
        )
        self.assertTrue(result.success)
        self.assertEqual(result.statistics["evaluated_expectations"], 7)
        self.assertEqual(result.statistics["successful_expectations"], 7)

    def test_invalid_and_null_labels_are_rejected(self):
        invalid = self.labels([("t1", 2)])
        null_label = self.labels([("t2", None)])

        with self.assertRaises(DataQualityError):
            self.validate(invalid, "invalid_label")
        with self.assertRaises(DataQualityError):
            self.validate(null_label, "null_label")

    def test_duplicate_labels_are_rejected(self):
        duplicate = self.labels([("t1", 0), ("t1", 1)])
        with self.assertRaises(DataQualityError):
            self.validate(duplicate, "duplicate_labels")

    def test_labels_without_transactions_are_detectable(self):
        labels = self.labels([("t1", 0), ("missing", 1)])
        transactions = self.spark.createDataFrame(
            [("t1",), ("t2",)],
            "id string",
        )
        orphan_count = (
            labels
            .join(
                transactions,
                labels.transaction_id == transactions.id,
                "left_anti",
            )
            .count()
        )
        self.assertEqual(orphan_count, 1)

        valid_only = labels.join(
            transactions,
            labels.transaction_id == transactions.id,
            "left_semi",
        ).select("transaction_id", "is_fraud")
        self.assertEqual(valid_only.filter(F.col("is_fraud").isin(0, 1)).count(), 1)


if __name__ == "__main__":
    unittest.main()
