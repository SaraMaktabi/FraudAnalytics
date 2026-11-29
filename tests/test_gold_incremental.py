"""Tests des règles de MERGE incrémental Gold sur Delta isolé."""

from __future__ import annotations

import sys
import tempfile
import unittest
from datetime import datetime
from decimal import Decimal

from pyspark.sql import SparkSession

sys.path.insert(0, "/opt/project")

from delta.tables import DeltaTable
from processing.gold.process_stream import merge_transaction_batch
from processing.gold.update_labels import merge_labels
from quality.validator import DataQualityError


class GoldIncrementalTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.master("local[2]").appName(
            "FraudAnalytics-Gold-Incremental-Tests"
        ).getOrCreate()
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def setUp(self):
        self.path = tempfile.mkdtemp(prefix="gold-fact-")
        self.schema = """
            transaction_id string, transaction_date timestamp, date_key int,
            client_id string, card_id string, mcc string, amount decimal(18,2),
            use_chip string, merchant_id string, merchant_city string,
            merchant_state string, zip string, errors string, year int,
            _ingestion_type string, _processed_at timestamp, is_fraud int,
            _gold_processed_at timestamp
        """
        self.target = self.spark.createDataFrame(
            [("t1", datetime(2019, 1, 1), 20190101, "c1", "k1", "1111", Decimal("1.00"),
              "CHIP", "m1", "city", None, None, None, 2019, "streaming",
              datetime(2026, 1, 1), None, datetime(2026, 1, 1))], self.schema
        )
        self.target.write.format("delta").save(self.path)

    def batch(self, rows):
        return self.spark.createDataFrame(rows, self.schema)

    def test_insert_and_replay_preserve_metadata(self):
        batch = self.batch([("t2", datetime(2019, 1, 2), 20190102, "c2", "k2", "2222",
                             Decimal("-2.50"), "ONLINE", "m2", "city", None, None, None,
                             2019, "streaming", datetime(2026, 1, 2), 1, datetime(2026, 1, 2))])
        first = merge_transaction_batch(self.spark, batch, self.path)
        self.assertEqual(first["new_rows"], 1)
        before = DeltaTable.forPath(self.spark, self.path).toDF().filter("transaction_id='t2'").first()
        second = merge_transaction_batch(self.spark, batch, self.path)
        after = DeltaTable.forPath(self.spark, self.path).toDF().filter("transaction_id='t2'").first()
        self.assertEqual(second["new_rows"], 0)
        self.assertEqual(before._gold_processed_at, after._gold_processed_at)

    def test_conflict_is_rejected(self):
        conflicting = self.batch([("t1", datetime(2019, 1, 1), 20190101, "other", "k1", "1111",
                                  Decimal("1.00"), "CHIP", "m1", "city", None, None, None,
                                  2019, "streaming", datetime(2026, 1, 1), None, datetime(2026, 1, 1))])
        with self.assertRaises(DataQualityError):
            merge_transaction_batch(self.spark, conflicting, self.path)

    def test_label_transitions_and_conflicts(self):
        labels = self.spark.createDataFrame([("t1", 1)], "transaction_id string, is_fraud int")
        self.assertEqual(merge_labels(self.spark, labels, self.path), 1)
        self.assertEqual(merge_labels(self.spark, labels, self.path), 0)
        with self.assertRaises(DataQualityError):
            merge_labels(self.spark, self.spark.createDataFrame([("t1", 0)], labels.schema), self.path)

    def test_known_label_is_not_replaced_by_null(self):
        target = DeltaTable.forPath(self.spark, self.path)
        target.update("transaction_id = 't1'", {"is_fraud": "1"})
        labels = self.spark.createDataFrame([("t1", None)], "transaction_id string, is_fraud int")
        self.assertEqual(merge_labels(self.spark, labels, self.path), 0)
        value = DeltaTable.forPath(self.spark, self.path).toDF().select("is_fraud").first()[0]
        self.assertEqual(value, 1)


if __name__ == "__main__":
    unittest.main()
