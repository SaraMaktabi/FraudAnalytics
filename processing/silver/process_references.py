"""Transformation des référentiels Bronze vers Silver."""

import sys

sys.path.insert(0, "/opt/project")

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from processing.common.transformations import (
    clean_string,
    clean_money,
    parse_boolean,
    parse_month_year,
    normalize_category,
    normalize_card_type,
)

from processing.common.pseudonymization import (
    build_mapping,
    apply_mapping,
)

from quality.validator import (
    DataQualityValidator,
    DataQualityError,
)

from quality.great_expectations.expectations.mcc import (
    mcc_expectations,
)

from quality.great_expectations.expectations.users import (
    users_bronze_expectations,
    users_silver_expectations,
)

from quality.great_expectations.expectations.cards import (
    cards_bronze_expectations,
    cards_silver_expectations,
)


BRONZE_PATH = "s3a://bronze"
SILVER_PATH = "s3a://silver"


# ==========================================================
# 1. Lecture et écriture Delta
# ==========================================================

def read_bronze(spark, table):

    return (
        spark.read
        .format("delta")
        .load(f"{BRONZE_PATH}/{table}")
    )


def write_silver(df, table):

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .save(f"{SILVER_PATH}/{table}")
    )

    print(f"Table Silver enregistrée : {table}")


# ==========================================================
# 2. Transformation MCC
# ==========================================================

def transform_mcc(df):

    return (
        df
        .withColumn(
            "mcc",
            clean_string(F.col("mcc"))
        )
        .withColumn(
            "description",
            clean_string(F.col("description"))
        )
    )


# ==========================================================
# 3. Transformation Users
# ==========================================================

def transform_users(df, client_mapping):

    integer_columns = [
        "current_age",
        "retirement_age",
        "birth_year",
        "birth_month",
        "credit_score",
        "num_credit_cards",
    ]

    money_columns = [
        "per_capita_income",
        "yearly_income",
        "total_debt",
    ]

    for column in integer_columns:

        df = df.withColumn(
            column,
            clean_string(F.col(column)).cast("int")
        )

    for column in money_columns:

        df = df.withColumn(
            column,
            clean_money(F.col(column))
        )

    df = df.withColumn(
        "gender",
        normalize_category(F.col("gender"))
    )

    df = apply_mapping(
        df,
        client_mapping,
        "id"
    )

    return df


# ==========================================================
# 4. Transformation Cards
# ==========================================================

def transform_cards(df, client_mapping, card_mapping):

    df = (
        df
        .withColumn(
            "card_brand",
            normalize_category(F.col("card_brand"))
        )
        .withColumn(
            "card_type",
            normalize_card_type(F.col("card_type"))
        )
        .withColumn(
            "expires",
            parse_month_year(
                F.col("expires"),
                end_of_month=True
            )
        )
        .withColumn(
            "acct_open_date",
            parse_month_year(
                F.col("acct_open_date")
            )
        )
        .withColumn(
            "has_chip",
            parse_boolean(F.col("has_chip"))
        )
        .withColumn(
            "card_on_dark_web",
            parse_boolean(F.col("card_on_dark_web"))
        )
        .withColumn(
            "credit_limit",
            clean_money(F.col("credit_limit"))
        )
        .withColumn(
            "num_cards_issued",
            F.col("num_cards_issued").cast("int")
        )
        .withColumn(
            "year_pin_last_changed",
            F.col("year_pin_last_changed").cast("int")
        )
    )

    df = apply_mapping(
        df,
        card_mapping,
        "id"
    )

    df = apply_mapping(
        df,
        client_mapping,
        "client_id"
    )

    return df


# ==========================================================
# 5. Contrôles complémentaires
# ==========================================================

def validate_types(df, expected_types):

    actual_types = dict(df.dtypes)

    for column, expected in expected_types.items():

        if actual_types.get(column) != expected:

            raise DataQualityError(
                f"Type incorrect pour {column}"
            )


def validate_relationships(users, cards):

    missing_clients = (
        cards
        .join(
            F.broadcast(
                users.select(
                    F.col("id").alias("client_id")
                )
            ),
            on="client_id",
            how="left_anti"
        )
        .limit(1)
        .count()
    )

    if missing_clients:

        raise DataQualityError(
            "Carte associée à un client inexistant."
        )

    print("Intégrité référentielle Cards/Users : PASS")


# ==========================================================
# 6. Pipeline principal
# ==========================================================

def main():

    spark = (
        SparkSession.builder
        .appName("FraudAnalytics-Silver-References")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        validator = DataQualityValidator(persist_results=True)

        # Enregistrer les validations

        validator.register(
            "mcc_bronze",
            mcc_expectations()
        )

        validator.register(
            "mcc_silver",
            mcc_expectations()
        )

        validator.register(
            "users_bronze",
            users_bronze_expectations()
        )

        validator.register(
            "users_silver",
            users_silver_expectations()
        )

        validator.register(
            "cards_bronze",
            cards_bronze_expectations()
        )

        validator.register(
            "cards_silver",
            cards_silver_expectations()
        )

        # Lecture Bronze

        mcc = read_bronze(spark, "mcc")
        users = read_bronze(spark, "users")
        cards = read_bronze(spark, "cards")

        # Contrôles à l'entrée

        validator.validate(mcc, "mcc_bronze")
        validator.validate(users, "users_bronze")
        validator.validate(cards, "cards_bronze")

        validate_relationships(users, cards)

        # Construction des correspondances HMAC

        client_mapping = build_mapping(
            users, "id", "client"
        )

        card_mapping = build_mapping(
            cards, "id", "card"
        )

        # Transformations

        mcc_silver = transform_mcc(mcc)

        users_silver = transform_users(
            users,
            client_mapping
        )

        cards_silver = transform_cards(
            cards,
            client_mapping,
            card_mapping
        )

        # Contrôles de sortie

        validator.validate(mcc_silver, "mcc_silver")

        validator.validate(
            users_silver,
            "users_silver"
        )

        validator.validate(
            cards_silver,
            "cards_silver"
        )

        # Contrôle des types Spark

        validate_types(users_silver, {
            "id": "string",
            "gender": "string",
            "current_age": "int",
            "retirement_age": "int",
            "birth_year": "int",
            "birth_month": "int",
            "credit_score": "int",
            "num_credit_cards": "int",
            "per_capita_income": "decimal(18,2)",
            "yearly_income": "decimal(18,2)",
            "total_debt": "decimal(18,2)",
        })

        validate_types(cards_silver, {
            "id": "string",
            "client_id": "string",
            "card_brand": "string",
            "card_type": "string",
            "expires": "date",
            "acct_open_date": "date",
            "has_chip": "boolean",
            "card_on_dark_web": "boolean",
            "num_cards_issued": "int",
            "year_pin_last_changed": "int",
            "credit_limit": "decimal(18,2)",
        })

        validate_types(mcc_silver, {
            "mcc": "string",
            "description": "string",
        })

        # Intégrité après pseudonymisation

        validate_relationships(
            users_silver,
            cards_silver
        )

        # Conservation des lignes

        references = [
            ("mcc", mcc, mcc_silver),
            ("users", users, users_silver),
            ("cards", cards, cards_silver),
        ]

        for name, source, target in references:

            if source.count() != target.count():

                raise DataQualityError(
                    f"Perte de lignes : {name}"
                )

        # Écriture après réussite de tous les contrôles

        for name, _, target in references:

            write_silver(target, name)

        print(
            "========== REFERENTIELS SILVER VALIDES =========="
        )

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
