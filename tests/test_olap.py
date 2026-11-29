"""Tests synthétiques du cube analytique Gold."""

from __future__ import annotations

import sys
import unittest
from datetime import datetime
from decimal import Decimal

from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, "/opt/project")

from processing.gold.build_cube import build_cube, validate_cube


class OlapCubeTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .master("local[2]")
            .appName("FraudAnalytics-OLAP-Tests")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def fact(self):
        rows = [
            (2017, datetime(2017, 1, 10), "CHIP", "111", Decimal("10.25"), 1, None),
            (2017, datetime(2017, 2, 10), "ONLINE", "222", Decimal("-4.00"), 0, None),
            (2018, datetime(2018, 1, 10), "SWIPE", "111", Decimal("0.00"), None, None),
            (2018, datetime(2018, 2, 10), "ONLINE", "333", Decimal("5.50"), None, "declined"),
        ]
        return self.spark.createDataFrame(
            rows,
            "year int, transaction_date timestamp, use_chip string, mcc string, "
            "amount decimal(18,2), is_fraud int, errors string",
        )

    def test_sixteen_grouping_sets_and_grouping_ids(self):
        cube = build_cube(self.spark, self.fact())
        ids = {row[0] for row in cube.select("grouping_id").distinct().collect()}

        self.assertEqual(len(ids), 16)
        self.assertIn(31, ids)
        self.assertIn(15, ids)
        self.assertIn(3, ids)
        self.assertEqual(cube.filter("grouping_id = 31").count(), 1)

    def test_additive_metrics_unlabelled_rows_and_rate(self):
        cube = build_cube(self.spark, self.fact())
        global_row = cube.filter("grouping_id = 31").first().asDict()

        self.assertEqual(global_row["total_transactions"], 4)
        self.assertEqual(global_row["labeled_transactions"], 2)
        self.assertEqual(global_row["fraud_count"], 1)
        self.assertEqual(global_row["non_fraud_count"], 1)
        self.assertEqual(global_row["unknown_count"], 2)
        self.assertEqual(global_row["total_amount"], Decimal("11.75"))
        self.assertAlmostEqual(global_row["fraud_rate_pct"], 50.0, places=6)

        no_label = cube.filter(
            (F.col("grouping_id") == 15) & (F.col("year") == 2018)
        ).first()
        self.assertIsNone(no_label["fraud_rate_pct"])

    def test_inconsistent_aggregate_is_rejected(self):
        fact = self.fact()
        cube = build_cube(self.spark, fact).withColumn(
            "total_transactions",
            F.when(
                F.col("grouping_id") == 31,
                F.col("total_transactions") + 1,
            ).otherwise(F.col("total_transactions")),
        )

        with self.assertRaises(Exception):
            validate_cube(cube, fact)


if __name__ == "__main__":
    unittest.main()
