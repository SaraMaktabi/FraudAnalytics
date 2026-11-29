"""Tests isolés du traitement idempotent Silver Streaming."""

from __future__ import annotations

import shutil
import tempfile
import unittest
import os
from decimal import Decimal
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from processing.common.transformations import clean_money
from processing.silver.process_stream import write_idempotent
from quality.great_expectations.expectations.transactions import (
    transactions_silver_expectations,
)
from quality.validator import DataQualityError, DataQualityValidator


class SilverStreamTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .master("local[2]")
            .appName("FraudAnalytics-Silver-Stream-Tests")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("WARN")
    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def setUp(self):
        self.target = tempfile.mkdtemp(prefix="fraudanalytics-silver-stream-")

    def tearDown(self):
        shutil.rmtree(self.target, ignore_errors=True)

    def frame(self, transaction_id="t1", amount="10.00"):
        return self.spark.createDataFrame([
            (
                transaction_id,
                "2019-01-02 03:04:05",
                "client-pseudonym",
                "card-pseudonym",
                Decimal(amount),
                "CHIP",
                "merchant-1",
                "Paris",
                None,
                None,
                "5411",
                None,
                2019,
                datetime(2026, 1, 1),
            ),
        ],
            "id string, date string, client_id string, card_id string, amount decimal(18,2), "
            "use_chip string, merchant_id string, merchant_city string, merchant_state string, "
            "zip string, mcc string, errors string, year int, _processed_at timestamp",
        )

    def test_initial_creation_and_new_insert(self):
        write_idempotent(self.spark, self.frame(), self.target)
        write_idempotent(self.spark, self.frame("t2", "0.00"), self.target)

        result = self.spark.read.format("delta").load(self.target)
        self.assertEqual(result.count(), 2)
        self.assertEqual(result.select("id").distinct().count(), 2)

    def test_replaying_same_micro_batch_is_idempotent(self):
        write_idempotent(self.spark, self.frame(), self.target)
        write_idempotent(self.spark, self.frame(), self.target)

        result = self.spark.read.format("delta").load(self.target)
        self.assertEqual(result.count(), 1)

    def test_existing_id_with_changed_business_value_is_rejected(self):
        write_idempotent(self.spark, self.frame(), self.target)

        with self.assertRaises(DataQualityError):
            write_idempotent(self.spark, self.frame(amount="99.99"), self.target)

        result = self.spark.read.format("delta").load(self.target)
        self.assertEqual(result.count(), 1)
        self.assertEqual(result.first()["amount"], 10.00)

    def test_quality_failure_blocks_write(self):
        invalid = self.frame().withColumn("use_chip", F.lit("INVALID"))
        validator = DataQualityValidator()
        validator.register(
            "stream_quality_failure",
            transactions_silver_expectations([2019]),
        )

        with self.assertRaises(DataQualityError):
            validator.validate(invalid, "stream_quality_failure")

        self.assertFalse(os.path.exists(f"{self.target}/_delta_log"))

    def test_real_stream_output(self):
        """Valide la sortie Silver Streaming réelle et son checkpoint."""
        bronze = self.spark.read.format("delta").load(
            "s3a://bronze/transactions_stream"
        )
        silver = self.spark.read.format("delta").load(
            "s3a://silver/transactions_stream"
        )
        batch = self.spark.read.format("delta").load(
            "s3a://silver/transactions_batch"
        )
        users = self.spark.read.format("delta").load("s3a://silver/users")
        cards = self.spark.read.format("delta").load("s3a://silver/cards")
        mcc = self.spark.read.format("delta").load("s3a://silver/mcc")

        self.assertEqual(bronze.count(), 1159966)
        self.assertEqual(silver.count(), 1159966)
        self.assertEqual(silver.select("id").distinct().count(), 1159966)
        self.assertEqual(
            bronze.select("id").distinct().join(silver.select("id"), "id", "left_anti").count(),
            0,
        )
        self.assertEqual(
            silver.select("id").join(bronze.select("id"), "id", "left_anti").count(),
            0,
        )
        self.assertEqual(
            silver.join(batch.select("id"), "id", "left_semi").count(),
            0,
        )

        self.assertEqual(
            {row["year"] for row in silver.groupBy("year").count().collect()},
            {2019},
        )
        self.assertEqual(silver.filter(F.col("date").isNull()).count(), 0)
        self.assertEqual(silver.filter(F.col("amount").isNull()).count(), 0)
        self.assertEqual(
            silver.filter(~F.col("use_chip").isin("CHIP", "SWIPE", "ONLINE")).count(),
            0,
        )

        bronze_amounts = bronze.select(
            clean_money(F.col("amount")).alias("amount")
        ).agg(
            F.count("amount").alias("non_null"),
            F.sum("amount").alias("total"),
            F.count(F.when(F.col("amount") < 0, 1)).alias("negative"),
            F.count(F.when(F.col("amount") == 0, 1)).alias("zero"),
        ).first()
        silver_amounts = silver.agg(
            F.count("amount").alias("non_null"),
            F.sum("amount").alias("total"),
            F.count(F.when(F.col("amount") < 0, 1)).alias("negative"),
            F.count(F.when(F.col("amount") == 0, 1)).alias("zero"),
        ).first()
        self.assertEqual(bronze_amounts.asDict(), silver_amounts.asDict())

        self.assertEqual(
            silver.filter(~F.col("client_id").rlike(r"^[a-f0-9]{64}$")).count(),
            0,
        )
        self.assertEqual(
            silver.filter(~F.col("card_id").rlike(r"^[a-f0-9]{64}$")).count(),
            0,
        )
        self.assertEqual(
            silver.join(users.select(F.col("id").alias("client_id")), "client_id", "left_anti").count(),
            0,
        )
        self.assertEqual(
            silver.join(cards.select(F.col("id").alias("card_id")), "card_id", "left_anti").count(),
            0,
        )
        self.assertEqual(
            silver.join(mcc.select("mcc"), "mcc", "left_anti").count(),
            0,
        )
        card_owners = cards.select(
            F.col("id").alias("card_id"),
            F.col("client_id").alias("card_owner"),
        )
        self.assertEqual(
            silver.join(card_owners, "card_id")
            .filter(~F.col("client_id").eqNullSafe(F.col("card_owner")))
            .count(),
            0,
        )

        metadata = [
            "_kafka_topic", "_kafka_partition", "_kafka_offset",
            "_kafka_timestamp", "_cdc_op", "_cdc_ts_ms",
            "_ingested_at", "_ingestion_type", "_processed_at",
        ]
        for column in metadata:
            self.assertIn(column, silver.columns)
        self.assertEqual(silver.filter(F.col("_cdc_op") != "c").count(), 0)
        self.assertEqual(silver.filter(F.col("_ingestion_type") != "streaming").count(), 0)
        self.assertEqual(
            silver.groupBy("_kafka_topic", "_kafka_partition", "_kafka_offset")
            .count().filter(F.col("count") > 1).count(),
            0,
        )

        expected_types = {
            "id": "string", "date": "timestamp", "client_id": "string",
            "card_id": "string", "amount": "decimal(18,2)",
            "use_chip": "string", "merchant_id": "string",
            "merchant_city": "string", "merchant_state": "string",
            "zip": "string", "mcc": "string", "errors": "string",
            "year": "int", "_processed_at": "timestamp",
        }
        actual_types = dict(silver.dtypes)
        for column, expected in expected_types.items():
            self.assertEqual(actual_types[column], expected)

        parquet_files = (
            self.spark.read.format("binaryFile")
            .load("s3a://silver/transactions_stream")
            .filter(F.col("path").endswith(".parquet"))
        )
        self.assertGreater(parquet_files.count(), 0)
        self.assertGreater(
            parquet_files.filter(F.col("path").contains("year=2019")).count(),
            0,
        )
        self.assertGreater(
            self.spark.read.format("binaryFile")
            .load("s3a://silver/transactions_stream/_delta_log")
            .count(),
            0,
        )
        self.assertGreater(
            self.spark.read.format("binaryFile")
            .load("s3a://silver/_checkpoints/transactions_stream")
            .count(),
            0,
        )


if __name__ == "__main__":
    unittest.main()
