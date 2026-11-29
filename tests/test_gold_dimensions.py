"""Tests unitaires des dimensions Gold."""

from __future__ import annotations

import sys
import unittest

from pyspark.sql import SparkSession

sys.path.insert(0, "/opt/project")

from processing.gold.build_dimensions import build_dim_date, validate_dimension


class GoldDimensionsTest(unittest.TestCase):
    """Vérifie les invariants indépendants des données massives."""

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .master("local[2]")
            .appName("FraudAnalytics-Gold-Dimensions-Tests")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_complete_calendar_and_date_keys(self):
        dates = build_dim_date(self.spark)

        self.assertEqual(dates.count(), 1826)
        self.assertEqual(
            dates.selectExpr("min(full_date)").first()[0].isoformat(),
            "2015-01-01",
        )
        self.assertEqual(
            dates.selectExpr("max(full_date)").first()[0].isoformat(),
            "2019-12-31",
        )
        self.assertEqual(
            dates.filter("full_date = DATE '2016-02-29'").count(), 1
        )
        self.assertEqual(
            dates.filter("date_key != CAST(date_format(full_date, 'yyyyMMdd') AS INT)").count(),
            0,
        )
        self.assertEqual(
            dates.filter("full_date = DATE '2016-02-29'").select("day_of_week").first()[0],
            1,
        )
        self.assertEqual(
            dates.filter("full_date = DATE '2016-02-28'").select("day_of_week").first()[0],
            7,
        )

    def test_weekends_and_key_integrity(self):
        dates = build_dim_date(self.spark)

        self.assertEqual(dates.filter("is_weekend").count(), 522)
        self.assertEqual(dates.filter("NOT is_weekend").count(), 1304)
        self.assertEqual(dates.filter("date_key IS NULL").count(), 0)
        self.assertEqual(dates.select("date_key").distinct().count(), 1826)

    def test_duplicate_dimension_is_rejected(self):
        duplicate = self.spark.createDataFrame(
            [("a",), ("a",)],
            "client_id string",
        )

        with self.assertRaises(Exception):
            validate_dimension(duplicate, "dim_customer_test", "client_id")


if __name__ == "__main__":
    unittest.main()
