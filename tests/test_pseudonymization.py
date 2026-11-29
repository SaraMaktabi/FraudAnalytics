"""Tests unitaires de la pseudonymisation des référentiels."""

from __future__ import annotations

import os
import unittest

from pyspark.sql import Row, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from processing.common.pseudonymization import (
    apply_mapping,
    build_mapping,
    load_secret,
    pseudonymize,
)


KEY = bytes.fromhex("11" * 32)
OTHER_KEY = bytes.fromhex("22" * 32)


class PseudonymizationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .appName("FraudAnalytics-Pseudonymization-Tests")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.original_key = os.environ.get("PSEUDONYMIZATION_KEY")
        os.environ["PSEUDONYMIZATION_KEY"] = KEY.hex()

    @classmethod
    def tearDownClass(cls):
        if cls.original_key is None:
            os.environ.pop("PSEUDONYMIZATION_KEY", None)
        else:
            os.environ["PSEUDONYMIZATION_KEY"] = cls.original_key
        cls.spark.stop()

    def reference_df(self, ids):
        return self.spark.createDataFrame(
            [Row(id=value) for value in ids],
            schema=StructType([StructField("id", StringType(), True)]),
        )

    def test_hmac_is_deterministic_and_hex(self):
        value = pseudonymize("client-1", "client", KEY)
        self.assertEqual(value, pseudonymize("client-1", "client", KEY))
        self.assertEqual(len(value), 64)
        self.assertRegex(value, r"^[0-9a-f]{64}$")

    def test_domains_and_keys_are_separated(self):
        self.assertNotEqual(pseudonymize("id-1", "client", KEY), pseudonymize("id-1", "card", KEY))
        self.assertNotEqual(pseudonymize("id-1", "client", KEY), pseudonymize("id-1", "client", OTHER_KEY))

    def test_invalid_identifiers_and_keys_are_rejected(self):
        for identifier in [None, "", "   "]:
            with self.assertRaises(ValueError):
                pseudonymize(identifier, "client", KEY)
        for key in [b"short", "not-bytes", None]:
            with self.assertRaises(ValueError):
                pseudonymize("id-1", "client", key)
        with self.assertRaises(ValueError):
            pseudonymize("id-1", "unknown", KEY)

    def test_load_secret_rejects_invalid_environment_values(self):
        original = os.environ["PSEUDONYMIZATION_KEY"]
        try:
            os.environ["PSEUDONYMIZATION_KEY"] = "not-hex"
            with self.assertRaises(RuntimeError):
                load_secret()
            os.environ["PSEUDONYMIZATION_KEY"] = "00"
            with self.assertRaises(RuntimeError):
                load_secret()
        finally:
            os.environ["PSEUDONYMIZATION_KEY"] = original

    def test_build_mapping_and_broadcast_join(self):
        reference = self.reference_df(["c1", "c2", "c1"])
        mapping = build_mapping(reference, "id", "client")
        self.assertEqual(mapping.count(), 2)
        self.assertEqual(mapping.select("pseudonym").distinct().count(), 2)

        source = self.spark.createDataFrame(
            [Row(id="c1", amount=1), Row(id="c2", amount=2)],
            schema="id string, amount int",
        )
        result = apply_mapping(source, mapping, "id")
        self.assertEqual(result.count(), source.count())
        self.assertEqual(result.select("id").distinct().count(), 2)
        self.assertTrue(all(len(row.id) == 64 for row in result.select("id").collect()))

    def test_missing_mapping_is_detectable(self):
        source = self.reference_df(["c1", "missing"])
        mapping = build_mapping(self.reference_df(["c1"]), "id", "client")
        result = apply_mapping(source, mapping, "id")
        self.assertEqual(result.filter("id IS NULL").count(), 1)

    def test_real_bronze_references_integration(self):
        users = self.spark.read.format("delta").load("s3a://bronze/users")
        cards = self.spark.read.format("delta").load("s3a://bronze/cards")

        user_mapping = build_mapping(users, "id", "client")
        card_mapping = build_mapping(cards, "id", "card")

        self.assertEqual(users.count(), 2000)
        self.assertEqual(user_mapping.count(), 2000)
        self.assertEqual(user_mapping.select("pseudonym").distinct().count(), 2000)
        self.assertEqual(cards.count(), 6146)
        self.assertEqual(card_mapping.count(), 6146)
        self.assertEqual(card_mapping.select("pseudonym").distinct().count(), 6146)

        pseudonymized_users = apply_mapping(users.select("id"), user_mapping, "id")
        pseudonymized_cards = apply_mapping(cards, card_mapping, "id")
        pseudonymized_cards = apply_mapping(
            pseudonymized_cards,
            user_mapping,
            "client_id",
        )

        self.assertEqual(pseudonymized_users.count(), users.count())
        self.assertEqual(pseudonymized_cards.count(), cards.count())
        self.assertEqual(
            pseudonymized_cards.select(F.col("client_id").alias("id"))
            .join(pseudonymized_users.select("id"), "id", "left_anti")
            .count(),
            0,
        )


if __name__ == "__main__":
    unittest.main()
