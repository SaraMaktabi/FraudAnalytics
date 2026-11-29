"""Tests unitaires des transformations de transactions vers Silver."""

from __future__ import annotations

import os
import unittest

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from processing.common.pseudonymization import build_mapping
from processing.common.transformations import clean_money
from processing.silver.process_batch import YEARS
from processing.silver.transaction_transformations import (
    transform_transactions,
    validate_transaction_relationships,
)
from quality.great_expectations.expectations.transactions import (
    transactions_silver_expectations,
)
from quality.validator import DataQualityError, DataQualityValidator


TEST_KEY = "11" * 32


class SilverTransactionsTest(unittest.TestCase):
    """Vérifie les transformations et contrôles sur un petit jeu synthétique."""

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .appName("FraudAnalytics-Silver-Transactions-Tests")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("WARN")
        cls.previous_key = os.environ.get("PSEUDONYMIZATION_KEY")
        os.environ["PSEUDONYMIZATION_KEY"] = TEST_KEY

        cls.users = cls.spark.createDataFrame(
            [("u1",), ("u2",)],
            "id string",
        )
        cls.cards = cls.spark.createDataFrame(
            [("c1", "u1"), ("c2", "u2")],
            "id string, client_id string",
        )
        cls.mcc = cls.spark.createDataFrame(
            [("5411",)],
            "mcc string",
        )
        cls.transactions = cls.spark.createDataFrame([
            (
                "t1", "2015-01-02 03:04:05", "u1", "c1", "$-10.25",
                "Chip Transaction", "m1", "Paris", None, None, "5411", None, 2015,
            ),
            (
                "t2", "2018-02-03 04:05:06", "u2", "c2", "$0.00",
                "Online Transaction", "m2", "Lyon", "FR", "00123.0", "5411", "  ", 2018,
            ),
        ],
            "id string, date string, client_id string, card_id string, amount string, "
            "use_chip string, merchant_id string, merchant_city string, merchant_state string, "
            "zip string, mcc string, errors string, year int",
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        if cls.previous_key is None:
            os.environ.pop("PSEUDONYMIZATION_KEY", None)
        else:
            os.environ["PSEUDONYMIZATION_KEY"] = cls.previous_key

    def _transformed(self):
        client_mapping = build_mapping(self.users, "id", "client")
        card_mapping = build_mapping(self.cards, "id", "card")
        return transform_transactions(
            self.transactions,
            client_mapping,
            card_mapping,
        )

    def test_signed_zero_dates_modalities_missing_values_and_pseudonymization(self):
        result = self._transformed()
        rows = {
            row.id: row
            for row in result.select(
                "id", "date", "amount", "use_chip", "merchant_state",
                "zip", "errors", "client_id", "card_id", "_processed_at",
            ).collect()
        }

        self.assertEqual(str(rows["t1"].amount), "-10.25")
        self.assertEqual(str(rows["t2"].amount), "0.00")
        self.assertEqual(str(rows["t1"].date), "2015-01-02 03:04:05")
        self.assertEqual(str(rows["t2"].date), "2018-02-03 04:05:06")
        self.assertEqual(rows["t1"].use_chip, "CHIP")
        self.assertEqual(rows["t2"].use_chip, "ONLINE")
        self.assertIsNone(rows["t1"].merchant_state)
        self.assertIsNone(rows["t1"].errors)
        self.assertEqual(rows["t2"].zip, "00123")
        self.assertTrue(rows["t1"].client_id.islower())
        self.assertEqual(len(rows["t1"].client_id), 64)
        self.assertEqual(len(rows["t1"].card_id), 64)
        self.assertIsNotNone(rows["t1"]._processed_at)

    def test_duplicate_ids_are_rejected_by_quality_rules(self):
        duplicate = self._transformed().unionByName(self._transformed().limit(1))
        validator = DataQualityValidator()
        validator.register("duplicate_transactions", transactions_silver_expectations(YEARS))

        with self.assertRaises(DataQualityError):
            validator.validate(duplicate, "duplicate_transactions")

    def test_missing_reference_is_rejected(self):
        result = self._transformed()
        missing_user = result.withColumn(
            "client_id",
            F.when(F.col("id") == "t1", F.lit("f" * 64)).otherwise(F.col("client_id")),
        )
        users = self._transformed().select(
            F.col("client_id").alias("id")
        ).limit(1)
        cards = self._transformed().select(
            F.col("card_id").alias("id"), "client_id"
        ).limit(1)
        mcc = self.mcc

        with self.assertRaises(DataQualityError):
            validate_transaction_relationships(missing_user, users, cards, mcc)

    def test_card_owned_by_wrong_client_is_rejected(self):
        result = self._transformed()
        users = result.select(F.col("client_id").alias("id")).distinct()
        cards = result.select(
            F.col("card_id").alias("id"),
            F.when(F.col("id") == "t1", F.lit("f" * 64)).otherwise(F.col("client_id")).alias("client_id"),
        ).distinct()
        mcc = self.mcc

        with self.assertRaises(DataQualityError):
            validate_transaction_relationships(result, users, cards, mcc)

    def test_unknown_mcc_and_inconsistent_year_are_rejected(self):
        result = self._transformed()
        users = result.select(F.col("client_id").alias("id")).distinct()
        cards = result.select(F.col("card_id").alias("id"), "client_id").distinct()
        invalid = result.withColumn(
            "mcc",
            F.when(F.col("id") == "t1", F.lit("9999")).otherwise(F.col("mcc")),
        ).withColumn(
            "year",
            F.when(F.col("id") == "t2", F.lit(2017)).otherwise(F.col("year")),
        )

        with self.assertRaises(DataQualityError):
            validate_transaction_relationships(invalid, users, cards, self.mcc)

    def test_real_batch_output(self):
        """Valide la sortie Silver Batch réelle sans collecter les transactions."""
        bronze = self.spark.read.format("delta").load(
            "s3a://bronze/transactions_batch"
        )
        silver = self.spark.read.format("delta").load(
            "s3a://silver/transactions_batch"
        )
        users = self.spark.read.format("delta").load("s3a://silver/users")
        cards = self.spark.read.format("delta").load("s3a://silver/cards")

        self.assertEqual(bronze.count(), 5574282)
        self.assertEqual(silver.count(), 5574282)
        self.assertEqual(silver.select("id").distinct().count(), 5574282)

        self.assertEqual(
            bronze.select("id").distinct().join(silver.select("id"), "id", "left_anti").count(),
            0,
        )
        self.assertEqual(
            silver.select("id").join(bronze.select("id"), "id", "left_anti").count(),
            0,
        )

        bronze_years = {
            row["year"]: row["count"]
            for row in bronze.groupBy("year").count().collect()
        }
        silver_years = {
            row["year"]: row["count"]
            for row in silver.groupBy("year").count().collect()
        }
        self.assertEqual(silver_years, bronze_years)
        self.assertEqual(set(silver_years), {2015, 2016, 2017, 2018})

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
        self.assertEqual(silver.filter(F.col("date").isNull()).count(), 0)
        self.assertEqual(silver.filter(F.col("amount").isNull()).count(), 0)

        self.assertEqual(
            silver.filter(~F.col("use_chip").isin("CHIP", "SWIPE", "ONLINE")).count(),
            0,
        )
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
            silver.join(cards.select(F.col("id").alias("card_id"), "client_id"), "card_id", "left_anti").count(),
            0,
        )

        for column in ("_ingested_at", "_source_file", "_ingestion_type", "_processed_at"):
            self.assertIn(column, silver.columns)
        self.assertEqual(silver.filter(F.col("_processed_at").isNull()).count(), 0)
        self.assertEqual(silver.filter(F.col("_ingestion_type") != "batch").count(), 0)

        self.assertEqual(silver.schema["id"].dataType.simpleString(), "string")
        self.assertEqual(silver.schema["date"].dataType.simpleString(), "timestamp")
        self.assertEqual(silver.schema["amount"].dataType.simpleString(), "decimal(18,2)")
        self.assertEqual(silver.schema["year"].dataType.simpleString(), "int")

        parquet_files = (
            self.spark.read.format("binaryFile")
            .load("s3a://silver/transactions_batch")
            .filter(F.col("path").endswith(".parquet"))
        )
        self.assertGreater(parquet_files.count(), 0)
        for year in (2015, 2016, 2017, 2018):
            self.assertGreater(
                parquet_files.filter(F.col("path").contains(f"year={year}")).count(),
                0,
            )
        self.assertGreater(
            self.spark.read.format("binaryFile")
            .load("s3a://silver/transactions_batch/_delta_log")
            .count(),
            0,
        )


if __name__ == "__main__":
    unittest.main()
