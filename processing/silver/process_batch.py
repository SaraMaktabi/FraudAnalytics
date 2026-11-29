"""Traitement des transactions historiques Bronze vers Silver."""

import sys

sys.path.insert(0, "/opt/project")

from pyspark.sql import SparkSession

from processing.common.pseudonymization import build_mapping

from processing.silver.transaction_transformations import (
    transform_transactions,
    validate_transaction_relationships,
)

from processing.silver.process_references import validate_types

from quality.validator import (
    DataQualityValidator,
    DataQualityError,
)

from quality.great_expectations.expectations.transactions import (
    BUSINESS_COLUMNS,
    transactions_bronze_expectations,
    transactions_silver_expectations,
)


BRONZE_PATH = "s3a://bronze"
SILVER_PATH = "s3a://silver"

YEARS = [2015, 2016, 2017, 2018]


def read_delta(spark, path):

    return (
        spark.read
        .format("delta")
        .load(path)
    )


def main():

    spark = (
        SparkSession.builder
        .appName("FraudAnalytics-Silver-Batch")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        # 1. Configuration du moteur qualité

        validator = DataQualityValidator(persist_results=True)

        validator.register(
            "transactions_bronze",
            transactions_bronze_expectations(YEARS)
        )

        validator.register(
            "transactions_silver",
            transactions_silver_expectations(YEARS)
        )

        # 2. Lecture des données Bronze

        transactions = read_delta(
            spark,
            f"{BRONZE_PATH}/transactions_batch"
        )

        users_bronze = read_delta(
            spark,
            f"{BRONZE_PATH}/users"
        )

        cards_bronze = read_delta(
            spark,
            f"{BRONZE_PATH}/cards"
        )

        # 3. Validation d'entrée

        validator.validate(
            transactions.select(*BUSINESS_COLUMNS),
            "transactions_bronze"
        )

        # 4. Construction des mappings HMAC

        client_mapping = build_mapping(
            users_bronze, "id", "client"
        )

        card_mapping = build_mapping(
            cards_bronze, "id", "card"
        )

        # 5. Transformation des transactions

        silver = transform_transactions(
            transactions,
            client_mapping,
            card_mapping
        )

        # 6. Validation de sortie

        validator.validate(
            silver.select(*BUSINESS_COLUMNS),
            "transactions_silver"
        )

        validate_types(silver, {
            "id": "string",
            "date": "timestamp",
            "client_id": "string",
            "card_id": "string",
            "amount": "decimal(18,2)",
            "use_chip": "string",
            "merchant_id": "string",
            "merchant_city": "string",
            "merchant_state": "string",
            "zip": "string",
            "mcc": "string",
            "errors": "string",
            "year": "int",
            "_processed_at": "timestamp",
        })

        # 7. Lecture des référentiels Silver

        users = read_delta(
            spark,
            f"{SILVER_PATH}/users"
        )

        cards = read_delta(
            spark,
            f"{SILVER_PATH}/cards"
        )

        mcc = read_delta(
            spark,
            f"{SILVER_PATH}/mcc"
        )

        # 8. Intégrité référentielle

        validate_transaction_relationships(
            silver,
            users,
            cards,
            mcc
        )

        # 9. Conservation du nombre de lignes

        source_count = transactions.count()
        target_count = silver.count()

        if source_count != target_count:

            raise DataQualityError(
                "Perte ou duplication de transactions."
            )

        # 10. Écriture Delta

        (
            silver.write
            .format("delta")
            .mode("overwrite")
            .partitionBy("year")
            .save(f"{SILVER_PATH}/transactions_batch")
        )

        print("========== SILVER BATCH VALIDE ==========")
        print(f"Lignes Bronze : {source_count}")
        print(f"Lignes Silver : {target_count}")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
