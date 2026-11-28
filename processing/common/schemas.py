"""Explicit Spark schemas shared by EDA and future processing jobs."""

from pyspark.sql.types import (
    StringType,
    IntegerType,
    StructField,
    StructType
)


TRANSACTIONS_SCHEMA = StructType(
    [
        StructField("id", StringType(), nullable=False),
        StructField("date", StringType(), nullable=False),
        StructField("client_id", StringType(), nullable=False),
        StructField("card_id", StringType(), nullable=False),
        StructField("amount", StringType(), nullable=False),
        StructField("use_chip", StringType(), nullable=True),
        StructField("merchant_id", StringType(), nullable=True),
        StructField("merchant_city", StringType(), nullable=True),
        StructField("merchant_state", StringType(), nullable=True),
        StructField("zip", StringType(), nullable=True),
        StructField("mcc", StringType(), nullable=True),
        StructField("errors", StringType(), nullable=True),
    ]
)

CARDS_SCHEMA = StructType(
    [
        StructField("id", StringType(), nullable=False),
        StructField("client_id", StringType(), nullable=False),
        StructField("card_brand", StringType(), nullable=True),
        StructField("card_type", StringType(), nullable=True),
        StructField("card_number", StringType(), nullable=True),
        StructField("expires", StringType(), nullable=True),
        StructField("cvv", StringType(), nullable=True),
        StructField("has_chip", StringType(), nullable=True),
        StructField("num_cards_issued", StringType(), nullable=True),
        StructField("credit_limit", StringType(), nullable=True),
        StructField("acct_open_date", StringType(), nullable=True),
        StructField("year_pin_last_changed", StringType(), nullable=True),
        StructField("card_on_dark_web", StringType(), nullable=True),
    ]
)

USERS_SCHEMA = StructType(
    [
        StructField("id", StringType(), nullable=False),
        StructField("current_age", StringType(), nullable=True),
        StructField("retirement_age", StringType(), nullable=True),
        StructField("birth_year", StringType(), nullable=True),
        StructField("birth_month", StringType(), nullable=True),
        StructField("gender", StringType(), nullable=True),
        StructField("address", StringType(), nullable=True),
        StructField("latitude", StringType(), nullable=True),
        StructField("longitude", StringType(), nullable=True),
        StructField("per_capita_income", StringType(), nullable=True),
        StructField("yearly_income", StringType(), nullable=True),
        StructField("total_debt", StringType(), nullable=True),
        StructField("credit_score", StringType(), nullable=True),
        StructField("num_credit_cards", StringType(), nullable=True),
    ]
)

SENSITIVE_COLUMNS = {
    "cards": ["card_number", "cvv"],
    "users": ["address", "latitude", "longitude"],
}

LABELS_SCHEMA = StructType([
    StructField("transaction_id", StringType(), False),
    StructField("is_fraud", IntegerType(), False)
])