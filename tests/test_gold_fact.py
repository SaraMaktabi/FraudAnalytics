"""Tests unitaires du fait Gold sur des données synthétiques."""

from __future__ import annotations

import sys
import unittest
from datetime import date
from decimal import Decimal
from unittest.mock import patch

from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, "/opt/project")

from processing.gold.build_fact import (
    build_branch,
    reconcile_branches,
    validate_dimensions,
    validate_fact,
)


class GoldFactTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .master("local[2]")
            .appName("FraudAnalytics-Gold-Fact-Tests")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def transactions(self, rows):
        normalized = [
            (
                *row[:1],
                date.fromisoformat(row[1]),
                *row[2:5],
                Decimal(str(row[5])),
                *row[6:],
            )
            for row in rows
        ]
        return self.spark.createDataFrame(
            normalized,
            """
            id string, date date, client_id string, card_id string,
            mcc string, amount decimal(18,2), use_chip string,
            merchant_id string, merchant_city string, merchant_state string,
            zip string, errors string, year int, _ingestion_type string,
            _processed_at timestamp
            """,
        )

    def labels(self, rows):
        return self.spark.createDataFrame(rows, "transaction_id string, is_fraud int")

    def test_branch_keeps_unlabelled_and_associates_zero_one(self):
        tx = self.transactions(
            [
                ("t1", "2018-01-01", "c1", "k1", "111", 10.25, "CHIP", "m1", "x", None, "1", None, 2018, "batch", None),
                ("t2", "2019-01-01", "c2", "k2", "222", -3.00, "SWIPE", "m2", "y", None, "2", None, 2019, "streaming", None),
                ("t3", "2019-01-02", "c3", "k3", "333", 0.00, "ONLINE", "m3", "z", None, "3", None, 2019, "streaming", None),
            ]
        )
        branch = build_branch(tx, self.labels([("t1", 0), ("t2", 1)]))
        result = {
            row.transaction_id: row.is_fraud
            for row in branch.select("transaction_id", "is_fraud").collect()
        }

        self.assertEqual(result, {"t1": 0, "t2": 1, "t3": None})
        self.assertEqual(branch.filter("date_key = 20180101").count(), 1)

    def test_reconciliation_preserves_both_branches(self):
        tx = self.transactions(
            [("t1", "2018-01-01", "c1", "k1", "111", 1.00, "CHIP", "m1", "x", None, "1", None, 2018, "batch", None)]
        )
        branch = build_branch(tx, self.labels([]))
        reconciled = reconcile_branches(branch, branch.withColumn("year", F.lit(2019)))

        self.assertEqual(reconciled.count(), 2)
        self.assertIn("_gold_processed_at", reconciled.columns)

    def test_duplicate_and_invalid_labels_are_rejected(self):
        tx = self.transactions(
            [("t1", "2018-01-01", "c1", "k1", "111", 1.00, "CHIP", "m1", "x", None, "1", None, 2018, "batch", None)]
        )
        duplicate = build_branch(tx.unionByName(tx), self.labels([]))
        with self.assertRaises(Exception):
            validate_fact(duplicate)

        invalid = build_branch(tx, self.labels([("t1", 2)]))
        with self.assertRaises(Exception):
            validate_fact(invalid)

    def test_missing_dimension_reference_is_rejected(self):
        tx = self.transactions(
            [("t1", "2018-01-01", "missing-client", "k1", "111", 1.00, "CHIP", "m1", "x", None, "1", None, 2018, "batch", None)]
        )
        fact = build_branch(tx, self.labels([]))
        dimensions = {
            "dim_date": self.spark.createDataFrame([(20180101,)], "date_key int"),
            "dim_customer": self.spark.createDataFrame([("c1",)], "client_id string"),
            "dim_card": self.spark.createDataFrame([("k1", "c1")], "card_id string, client_id string"),
            "dim_mcc": self.spark.createDataFrame([("111",)], "mcc string"),
        }

        def fake_read_delta(_, path):
            return next(value for name, value in dimensions.items() if path.endswith(name))

        with patch("processing.gold.build_fact.read_delta", side_effect=fake_read_delta):
            with self.assertRaises(Exception):
                validate_dimensions(fact, self.spark)


if __name__ == "__main__":
    unittest.main()
