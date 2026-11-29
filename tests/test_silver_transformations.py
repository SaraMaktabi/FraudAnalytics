"""Tests unitaires des transformations Bronze vers Silver."""

from __future__ import annotations

import unittest
from decimal import Decimal

from pyspark.sql import Row, SparkSession

from processing.common.transformations import (
    clean_money,
    clean_string,
    normalize_card_type,
    normalize_category,
    normalize_transaction_type,
    normalize_zip,
    parse_boolean,
    parse_month_year,
    parse_timestamp,
)


class SilverTransformationsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .appName("FraudAnalytics-Silver-Transformations-Tests")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def evaluate(self, expression, values):
        frame = self.spark.createDataFrame([Row(value=value) for value in values])
        return [row.result for row in frame.select(expression("value").alias("result")).collect()]

    def test_clean_string_and_null_propagation(self):
        self.assertEqual(
            self.evaluate(clean_string, ["  abc  ", "", "   ", None]),
            ["abc", None, None, None],
        )

    def test_clean_money_preserves_sign_and_decimals(self):
        result = self.evaluate(clean_money, ["$1,234.50", "$-12.30", "$0.00", None])
        self.assertEqual(
            result,
            [Decimal("1234.50"), Decimal("-12.30"), Decimal("0.00"), None],
        )

    def test_parse_transaction_timestamp(self):
        result = self.evaluate(parse_timestamp, [" 2019-01-02 03:04:05 ", "invalid", None])
        self.assertEqual(str(result[0]), "2019-01-02 03:04:05")
        self.assertIsNone(result[1])
        self.assertIsNone(result[2])

    def test_parse_month_year_boundaries(self):
        first = self.evaluate(parse_month_year, ["02/2020", "02/2019", None])
        last = self.evaluate(lambda column: parse_month_year(column, end_of_month=True), ["02/2020", "02/2019", None])
        self.assertEqual([str(value) if value else None for value in first], ["2020-02-01", "2019-02-01", None])
        self.assertEqual([str(value) if value else None for value in last], ["2020-02-29", "2019-02-28", None])

    def test_parse_boolean(self):
        self.assertEqual(self.evaluate(parse_boolean, ["YES", " no ", "unknown", None]), [True, False, None, None])

    def test_normalize_categories(self):
        self.assertEqual(self.evaluate(normalize_category, [" bad pin ", "Technical  Glitch", None]), ["BAD_PIN", "TECHNICAL_GLITCH", None])

    def test_normalize_transaction_type(self):
        values = ["CHIP TRANSACTION", " swipe transaction ", "ONLINE TRANSACTION", "OTHER", None]
        self.assertEqual(self.evaluate(normalize_transaction_type, values), ["CHIP", "SWIPE", "ONLINE", None, None])

    def test_normalize_card_type(self):
        values = ["DEBIT", "credit", "Debit (Prepaid)", "other", None]
        self.assertEqual(self.evaluate(normalize_card_type, values), ["DEBIT", "CREDIT", "PREPAID", None, None])

    def test_normalize_zip(self):
        values = ["01234.0", "01234", "12345.00", "  ", None]
        self.assertEqual(self.evaluate(normalize_zip, values), ["01234", "01234", "12345", None, None])


if __name__ == "__main__":
    unittest.main()
