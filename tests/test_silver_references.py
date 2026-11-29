"""Tests ciblés des référentiels Bronze vers Silver."""

from __future__ import annotations

import os
import unittest

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from processing.common.pseudonymization import (
    apply_mapping,
    build_mapping,
)
from processing.silver.process_references import (
    transform_cards,
    transform_mcc,
    transform_users,
    validate_relationships,
    validate_types,
)
from quality.great_expectations.expectations.cards import (
    cards_silver_expectations,
)
from quality.great_expectations.expectations.mcc import mcc_expectations
from quality.great_expectations.expectations.users import (
    users_silver_expectations,
)
from quality.validator import DataQualityValidator


TEST_KEY = "11" * 32


class SilverReferencesTest(unittest.TestCase):
    """Vérifie les contrats Silver sur des référentiels synthétiques minimaux."""

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .appName("FraudAnalytics-Silver-References-Tests")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("WARN")
        cls.previous_key = os.environ.get("PSEUDONYMIZATION_KEY")
        os.environ["PSEUDONYMIZATION_KEY"] = TEST_KEY

        cls.users = cls.spark.createDataFrame([
            ("u1", "30", "65", "1994", "5", "Female", "$10", "$20", "$0", "700", "1"),
            ("u2", "40", "67", "1984", "6", "Male", "$11", "$21", "$1", "710", "2"),
        ], "id string, current_age string, retirement_age string, birth_year string, "
        "birth_month string, gender string, per_capita_income string, "
        "yearly_income string, total_debt string, credit_score string, "
        "num_credit_cards string")

        cls.cards = cls.spark.createDataFrame([
            ("c1", "u1", "Visa", "Debit", "12/2030", "YES", "1", "$1000.00", "01/2020", "2020", "No"),
            ("c2", "u2", "Mastercard", "Debit (Prepaid)", "02/2028", "NO", "1", "$50.00", "02/2021", "2021", "No"),
        ], "id string, client_id string, card_brand string, card_type string, "
        "expires string, has_chip string, num_cards_issued string, "
        "credit_limit string, acct_open_date string, year_pin_last_changed string, "
        "card_on_dark_web string")

        cls.mcc = cls.spark.createDataFrame(
            [("5411", "Grocery stores")],
            "mcc string, description string",
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        if cls.previous_key is None:
            os.environ.pop("PSEUDONYMIZATION_KEY", None)
        else:
            os.environ["PSEUDONYMIZATION_KEY"] = cls.previous_key

    def test_transformations_have_target_types_and_no_sensitive_columns(self):
        client_mapping = build_mapping(self.users, "id", "client")
        card_mapping = build_mapping(self.cards, "id", "card")

        users = transform_users(self.users, client_mapping)
        cards = transform_cards(self.cards, client_mapping, card_mapping)
        mcc = transform_mcc(self.mcc)

        validate_types(users, {
            "id": "string", "gender": "string", "current_age": "int",
            "retirement_age": "int", "birth_year": "int", "birth_month": "int",
            "credit_score": "int", "num_credit_cards": "int",
            "per_capita_income": "decimal(18,2)",
            "yearly_income": "decimal(18,2)",
            "total_debt": "decimal(18,2)",
        })
        validate_types(cards, {
            "id": "string", "client_id": "string", "card_brand": "string",
            "card_type": "string", "expires": "date", "acct_open_date": "date",
            "has_chip": "boolean", "card_on_dark_web": "boolean",
            "num_cards_issued": "int", "year_pin_last_changed": "int",
            "credit_limit": "decimal(18,2)",
        })
        validate_types(mcc, {"mcc": "string", "description": "string"})

        self.assertEqual(users.count(), 2)
        self.assertEqual(cards.count(), 2)
        self.assertEqual(mcc.count(), 1)
        self.assertNotIn("card_number", cards.columns)
        self.assertNotIn("cvv", cards.columns)
        self.assertTrue(all(len(row.id) == 64 for row in users.select("id").collect()))
        self.assertTrue(all(len(row.id) == 64 for row in cards.select("id").collect()))
        self.assertTrue(all(len(row.client_id) == 64 for row in cards.select("client_id").collect()))

    def test_referential_integrity_and_row_counts_are_preserved(self):
        client_mapping = build_mapping(self.users, "id", "client")
        card_mapping = build_mapping(self.cards, "id", "card")
        users = transform_users(self.users, client_mapping)
        cards = transform_cards(self.cards, client_mapping, card_mapping)

        validate_relationships(users, cards)
        self.assertEqual(users.count(), self.users.count())
        self.assertEqual(cards.count(), self.cards.count())
        self.assertEqual(users.select("id").distinct().count(), 2)
        self.assertEqual(cards.select("id").distinct().count(), 2)

    def test_quality_rules_pass_on_valid_silver_references(self):
        client_mapping = build_mapping(self.users, "id", "client")
        card_mapping = build_mapping(self.cards, "id", "card")
        users = transform_users(self.users, client_mapping)
        cards = transform_cards(self.cards, client_mapping, card_mapping)
        mcc = transform_mcc(self.mcc)

        validator = DataQualityValidator()
        validator.register("test_users", users_silver_expectations())
        validator.register("test_cards", cards_silver_expectations())
        validator.register("test_mcc", mcc_expectations())

        for name, frame in (("test_users", users), ("test_cards", cards), ("test_mcc", mcc)):
            result = validator.validate(frame, name)
            self.assertTrue(result.success)
            self.assertEqual(
                result.statistics["evaluated_expectations"],
                result.statistics["successful_expectations"],
            )

    def test_mapping_join_keeps_unmatched_values_detectable(self):
        mapping = build_mapping(self.users, "id", "client")
        extra = self.spark.createDataFrame([("unknown",)], "id string")
        result = apply_mapping(extra, mapping, "id")
        self.assertEqual(result.filter(F.col("id").isNull()).count(), 1)

    def test_real_silver_outputs(self):
        """Valide les trois sorties Silver produites par le job réel."""
        mcc = self.spark.read.format("delta").load("s3a://silver/mcc")
        users = self.spark.read.format("delta").load("s3a://silver/users")
        cards = self.spark.read.format("delta").load("s3a://silver/cards")

        self.assertEqual(mcc.count(), 109)
        self.assertEqual(users.count(), 2000)
        self.assertEqual(cards.count(), 6146)

        for frame, key in ((mcc, "mcc"), (users, "id"), (cards, "id")):
            self.assertEqual(frame.filter(F.col(key).isNull()).count(), 0)
            self.assertEqual(frame.select(key).distinct().count(), frame.count())

        self.assertEqual(users.filter(~F.col("id").rlike(r"^[a-f0-9]{64}$")).count(), 0)
        self.assertEqual(cards.filter(~F.col("id").rlike(r"^[a-f0-9]{64}$")).count(), 0)
        self.assertEqual(cards.filter(~F.col("client_id").rlike(r"^[a-f0-9]{64}$")).count(), 0)
        self.assertEqual(
            cards.join(users.select(F.col("id").alias("client_id")), "client_id", "left_anti").count(),
            0,
        )

        self.assertNotIn("card_number", cards.columns)
        self.assertNotIn("cvv", cards.columns)
        self.assertNotIn("address", users.columns)
        self.assertNotIn("latitude", users.columns)
        self.assertNotIn("longitude", users.columns)

        for table in ("mcc", "users", "cards"):
            parquet_files = (
                self.spark.read.format("binaryFile")
                .load(f"s3a://silver/{table}")
                .filter(F.col("path").endswith(".parquet"))
                .count()
            )
            delta_files = (
                self.spark.read.format("binaryFile")
                .load(f"s3a://silver/{table}/_delta_log")
                .count()
            )
            self.assertGreater(parquet_files, 0)
            self.assertGreater(delta_files, 0)


if __name__ == "__main__":
    unittest.main()
