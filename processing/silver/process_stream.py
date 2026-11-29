"""Traitement incrémental Bronze vers Silver."""

import argparse
import sys
import time

sys.path.insert(0, "/opt/project")

from delta.tables import DeltaTable
from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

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

SOURCE_PATH = f"{BRONZE_PATH}/transactions_stream"
TARGET_PATH = f"{SILVER_PATH}/transactions_stream"

CHECKPOINT_PATH = (
    f"{SILVER_PATH}/_checkpoints/transactions_stream"
)

YEARS = [2019]


EXPECTED_TYPES = {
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
}


# ==========================================================
# 1. Lecture Delta
# ==========================================================

def read_delta(spark, path):

    return spark.read.format("delta").load(path)


# ==========================================================
# 2. Écriture idempotente
# ==========================================================

def write_idempotent(spark, df, target_path=TARGET_PATH):

    # Première exécution : création de la table

    if not DeltaTable.isDeltaTable(spark, target_path):

        (
            df.write
            .format("delta")
            .mode("errorifexists")
            .partitionBy("year")
            .save(target_path)
        )

        return

    target = DeltaTable.forPath(
        spark,
        target_path
    )

    # Vérifier les identifiants déjà présents

    existing = (
        target.toDF().alias("target")
        .join(
            df.alias("source"),
            F.col("target.id") == F.col("source.id"),
            "inner"
        )
    )

    # Détecter les conflits sur les valeurs métier

    conflict = F.lit(False)

    for column in BUSINESS_COLUMNS:

        conflict = conflict | (
            ~F.col(f"target.{column}").eqNullSafe(
                F.col(f"source.{column}")
            )
        )

    if existing.filter(conflict).limit(1).count() > 0:

        raise DataQualityError(
            "Transaction existante avec des valeurs "
            "métier différentes."
        )

    # Insérer uniquement les nouvelles transactions

    (
        target.alias("target")
        .merge(
            df.alias("source"),
            "target.id = source.id"
        )
        .whenNotMatchedInsertAll()
        .execute()
    )


# ==========================================================
# 3. Pipeline principal
# ==========================================================

def main():

    parser = argparse.ArgumentParser(description=__doc__)

    parser.add_argument(
        "--mode",
        choices=["available", "continuous"],
        default="available"
    )

    parser.add_argument(
        "--interval",
        default="30 seconds"
    )

    parser.add_argument(
        "--max-bytes",
        default="128m"
    )

    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("FraudAnalytics-Silver-Streaming")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    query = None

    try:

        # 4. Configuration qualité

        validator = DataQualityValidator(persist_results=True)

        validator.register(
            "transactions_stream_bronze",
            transactions_bronze_expectations(YEARS)
        )

        validator.register(
            "transactions_stream_silver",
            transactions_silver_expectations(YEARS)
        )

        # 5. Référentiels Bronze

        users_bronze = read_delta(
            spark,
            f"{BRONZE_PATH}/users"
        )

        cards_bronze = read_delta(
            spark,
            f"{BRONZE_PATH}/cards"
        )

        client_mapping = build_mapping(
            users_bronze, "id", "client"
        )

        card_mapping = build_mapping(
            cards_bronze, "id", "card"
        )

        # 6. Référentiels Silver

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

        # ==================================================
        # 7. Traitement d'un micro-batch
        # ==================================================

        def process_micro_batch(batch_df, batch_id):

            start = time.monotonic()

            if batch_df.isEmpty():
                return

            print(f"\n========== MICRO-BATCH {batch_id} ==========")

            bronze = batch_df.persist(
                StorageLevel.DISK_ONLY
            )

            silver = None

            try:

                # Validation d'entrée

                source_count = bronze.count()

                validator.validate(
                    bronze.select(*BUSINESS_COLUMNS),
                    "transactions_stream_bronze"
                )

                # Transformation et pseudonymisation

                silver = transform_transactions(
                    bronze,
                    client_mapping,
                    card_mapping
                ).persist(StorageLevel.DISK_ONLY)

                # Validation de sortie

                validator.validate(
                    silver.select(*BUSINESS_COLUMNS),
                    "transactions_stream_silver"
                )

                validate_types(
                    silver,
                    EXPECTED_TYPES
                )

                validate_transaction_relationships(
                    silver,
                    users,
                    cards,
                    mcc
                )

                # Conservation des lignes

                target_count = silver.count()

                if source_count != target_count:

                    raise DataQualityError(
                        "Perte ou duplication de lignes."
                    )

                # Écriture idempotente

                write_idempotent(spark, silver)

                duration = time.monotonic() - start

                print(f"Micro-batch : {batch_id}")
                print(f"Lignes validées : {target_count}")
                print(f"Durée : {duration:.2f} secondes")
                print("Statut : PASS")

            finally:

                if silver is not None:
                    silver.unpersist()

                bronze.unpersist()

        # ==================================================
        # 8. Lecture Streaming depuis Bronze
        # ==================================================

        stream = (
            spark.readStream
            .format("delta")
            .option(
                "maxBytesPerTrigger",
                args.max_bytes
            )
            .load(SOURCE_PATH)
        )

        writer = (
            stream.writeStream
            .queryName("silver_transactions_stream")
            .outputMode("append")
            .foreachBatch(process_micro_batch)
            .option(
                "checkpointLocation",
                CHECKPOINT_PATH
            )
        )

        # 9. Mode d'exécution

        if args.mode == "available":

            writer = writer.trigger(
                availableNow=True
            )

        else:

            writer = writer.trigger(
                processingTime=args.interval
            )

        query = writer.start()

        query.awaitTermination()

        print("========== SILVER STREAMING TERMINE ==========")

    except KeyboardInterrupt:

        print("Arrêt demandé.")

    finally:

        if query is not None and query.isActive:
            query.stop()

        spark.stop()


if __name__ == "__main__":
    main()
