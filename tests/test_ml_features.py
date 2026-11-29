"""Tests du feature engineering sur données synthétiques uniquement."""

from __future__ import annotations

import sys
import unittest
from datetime import datetime
from decimal import Decimal

from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, "/opt/project")

from machine_learning.features.build_features import FEATURE_COLUMNS, build_features


class MLFeaturesTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.master("local[2]").appName("FraudAnalytics-ML-Features-Tests").getOrCreate()
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def fact(self, fraud_values=(None, None, None, None, None)):
        rows = [
            ("t1", datetime(2019, 1, 4, 5, 0), "c1", "k1", "m1", "1111", Decimal("10.00"), 2019, None, fraud_values[0]),
            ("t2", datetime(2019, 1, 4, 5, 0), "c1", "k1", "m1", "1111", Decimal("-2.50"), 2019, "declined", fraud_values[1]),
            ("t3", datetime(2019, 1, 4, 6, 0), "c1", "k1", "m1", "1111", Decimal("4.00"), 2019, None, fraud_values[2]),
            ("t4", datetime(2019, 1, 5, 12, 0), "c1", "k1", "m2", "2222", Decimal("7.00"), 2019, None, fraud_values[3]),
            ("t5", datetime(2019, 1, 6, 23, 0), "c2", "k2", "m2", "2222", Decimal("1.00"), 2019, None, fraud_values[4]),
        ]
        return self.spark.createDataFrame(rows, """
            transaction_id string, transaction_date timestamp, client_id string,
            card_id string, merchant_id string, mcc string, amount decimal(18,2),
            year int, errors string, is_fraud int
        """)

    def test_sixteen_features_temporal_flags_and_first_transaction(self):
        result = build_features(self.fact())
        feature_set = set(result.columns) - {"transaction_id", "transaction_date", "client_id", "card_id", "year", "is_fraud"}
        self.assertEqual(feature_set, set(FEATURE_COLUMNS))
        values = {row.transaction_id: row.asDict() for row in result.select("transaction_id", *FEATURE_COLUMNS).collect()}
        self.assertEqual(values["t1"]["is_night"], 1)
        self.assertEqual(values["t5"]["is_weekend"], 1)
        self.assertEqual(values["t2"]["amount_abs"], Decimal("2.50"))
        self.assertEqual(values["t1"]["client_txn_count_before"], 0)
        self.assertEqual(values["t2"]["client_txn_count_before"], 0)
        self.assertEqual(values["t3"]["client_txn_count_before"], 2)

    def test_same_timestamp_future_and_card_window(self):
        result = build_features(self.fact())
        values = {r.transaction_id: r for r in result.select("transaction_id", *FEATURE_COLUMNS).collect()}
        self.assertEqual(values["t3"].client_txn_count_24h, 2)
        self.assertEqual(values["t3"].card_txn_count_24h, 2)
        self.assertEqual(values["t4"].client_txn_count_before, 3)
        self.assertEqual(values["t5"].client_txn_count_before, 0)

    def test_unlabelled_history_and_label_independence(self):
        with_labels = build_features(self.fact((1, 0, None, None, None)))
        without_labels = build_features(self.fact((None, None, None, None, None)))
        left = with_labels.select("transaction_id", *[F.col(c).alias(f"a_{c}") for c in FEATURE_COLUMNS])
        right = without_labels.select("transaction_id", *[F.col(c).alias(f"b_{c}") for c in FEATURE_COLUMNS])
        joined = left.join(right, "transaction_id")
        for column in FEATURE_COLUMNS:
            self.assertEqual(joined.select(F.sum(F.when(F.col(f"a_{column}") != F.col(f"b_{column}"), 1).otherwise(0))).first()[0], 0)
        self.assertEqual(with_labels.filter("transaction_id='t3'").select("client_txn_count_before").first()[0], 2)

    def test_no_null_nan_or_infinite_features(self):
        result = build_features(self.fact())
        for column in FEATURE_COLUMNS:
            self.assertEqual(result.filter(F.col(column).isNull()).count(), 0)
            if result.schema[column].dataType.simpleString() in {"double", "float"}:
                self.assertEqual(result.filter(F.isnan(column)).count(), 0)
                self.assertEqual(result.filter(F.abs(F.col(column)) == float("inf")).count(), 0)


if __name__ == "__main__":
    unittest.main()
