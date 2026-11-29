"""Construction de la table de faits Gold et réconciliation Lambda."""

import sys
import time

sys.path.insert(0, "/opt/project")

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from quality.validator import DataQualityError


SILVER_PATH = "s3a://silver"
GOLD_PATH = "s3a://gold"


def read_delta(spark, path):

    return spark.read.format("delta").load(path)


# ==========================================================
# 1. Construction d'une branche
# ==========================================================

def build_branch(transactions, labels):

    transactions = transactions.select(

        F.col("id").alias("transaction_id"),

        F.col("date").alias("transaction_date"),

        F.date_format(
            "date", "yyyyMMdd"
        ).cast("int").alias("date_key"),

        "client_id",
        "card_id",
        "mcc",
        "amount",
        "use_chip",
        "merchant_id",
        "merchant_city",
        "merchant_state",
        "zip",
        "errors",
        "year",
        "_ingestion_type",
        "_processed_at",
    )

    return transactions.join(

        labels.select(
            "transaction_id",
            "is_fraud"
        ),

        on="transaction_id",

        how="left"
    )


# ==========================================================
# 2. Réconciliation Lambda
# ==========================================================

def reconcile_branches(batch, stream):

    return (
        batch.unionByName(stream)
        .withColumn(
            "_gold_processed_at",
            F.current_timestamp()
        )
    )


# ==========================================================
# 3. Contrôles d'intégrité des dimensions
# ==========================================================

def validate_dimensions(fact, spark):

    dates = read_delta(
        spark,
        f"{GOLD_PATH}/dim_date"
    ).select(
        F.col("date_key").alias("_date_key")
    )

    customers = read_delta(
        spark,
        f"{GOLD_PATH}/dim_customer"
    ).select(
        F.col("client_id").alias("_client_id")
    )

    cards = read_delta(
        spark,
        f"{GOLD_PATH}/dim_card"
    ).select(
        F.col("card_id").alias("_card_id"),
        F.col("client_id").alias("_card_owner")
    )

    mcc = read_delta(
        spark,
        f"{GOLD_PATH}/dim_mcc"
    ).select(
        F.col("mcc").alias("_mcc")
    )

    checked = (
        fact

        .join(
            F.broadcast(dates),
            F.col("date_key") == F.col("_date_key"),
            "left"
        )

        .join(
            F.broadcast(customers),
            F.col("client_id") == F.col("_client_id"),
            "left"
        )

        .join(
            F.broadcast(cards),
            F.col("card_id") == F.col("_card_id"),
            "left"
        )

        .join(
            F.broadcast(mcc),
            F.col("mcc") == F.col("_mcc"),
            "left"
        )
    )

    checks = checked.agg(

        F.count(
            F.when(F.col("_date_key").isNull(), 1)
        ).alias("missing_dates"),

        F.count(
            F.when(F.col("_client_id").isNull(), 1)
        ).alias("missing_customers"),

        F.count(
            F.when(F.col("_card_id").isNull(), 1)
        ).alias("missing_cards"),

        F.count(
            F.when(F.col("_mcc").isNull(), 1)
        ).alias("missing_mcc"),

        F.count(
            F.when(
                ~F.col("client_id").eqNullSafe(
                    F.col("_card_owner")
                ),
                1
            )
        ).alias("invalid_card_owners"),

    ).first().asDict()

    for name, count in checks.items():

        print(f"{name}: {count}")

    if any(value > 0 for value in checks.values()):

        raise DataQualityError(
            "Intégrité dimensionnelle non conforme."
        )


# ==========================================================
# 4. Validation de la table de faits
# ==========================================================

def validate_fact(fact):

    stats = fact.agg(

        F.count("*").alias("total"),

        F.countDistinct(
            "transaction_id"
        ).alias("distinct_ids"),

        F.count(
            F.when(
                F.col("transaction_id").isNull(), 1
            )
        ).alias("null_ids"),

        F.count(
            F.when(F.col("is_fraud") == 1, 1)
        ).alias("frauds"),

        F.count(
            F.when(F.col("is_fraud") == 0, 1)
        ).alias("non_frauds"),

        F.count(
            F.when(F.col("is_fraud").isNull(), 1)
        ).alias("unknown"),

        F.count(
            F.when(
                ~F.col("is_fraud").isin([0, 1]), 1
            )
        ).alias("invalid_labels"),

        F.count(
            F.when(
                F.col("amount").isNull()
                | F.col("transaction_date").isNull(),
                1
            )
        ).alias("invalid_transactions"),

        F.sum("amount").alias("total_amount"),

    ).first().asDict()

    if (
        stats["total"] == 0
        or stats["total"] != stats["distinct_ids"]
        or stats["null_ids"] > 0
        or stats["invalid_labels"] > 0
        or stats["invalid_transactions"] > 0
    ):

        raise DataQualityError(
            "Table de faits non conforme."
        )

    for name, value in stats.items():

        print(f"{name}: {value}")

    return stats


# ==========================================================
# 5. Pipeline principal
# ==========================================================

def main():

    start = time.monotonic()

    spark = (
        SparkSession.builder
        .appName("FraudAnalytics-Gold-Fact")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    fact = None

    try:

        # Lecture Silver

        transactions_batch = read_delta(
            spark,
            f"{SILVER_PATH}/transactions_batch"
        )

        transactions_stream = read_delta(
            spark,
            f"{SILVER_PATH}/transactions_stream"
        )

        labels_batch = read_delta(
            spark,
            f"{SILVER_PATH}/labels_batch"
        )

        labels_stream = read_delta(
            spark,
            f"{SILVER_PATH}/labels_stream"
        )

        # Construction des deux branches

        batch = build_branch(
            transactions_batch,
            labels_batch
        )

        stream = build_branch(
            transactions_stream,
            labels_stream
        )

        # Réconciliation

        fact = reconcile_branches(
            batch,
            stream
        ).persist(StorageLevel.DISK_ONLY)

        # Validation Gold

        stats = validate_fact(fact)

        validate_dimensions(fact, spark)

        # Contrôle de conservation des transactions

        source_count = (
            transactions_batch.count()
            + transactions_stream.count()
        )

        if stats["total"] != source_count:

            raise DataQualityError(
                "Perte ou duplication de transactions."
            )

        # Contrôle de conservation des labels

        source_labels_count = (
            labels_batch.count()
            + labels_stream.count()
        )

        if (
            stats["frauds"] + stats["non_frauds"]
            != source_labels_count
        ):

            raise DataQualityError(
                "Perte ou duplication de labels."
            )

        # Écriture Gold initiale

        (
            fact.write
            .format("delta")
            .mode("errorifexists")
            .partitionBy("year")
            .save(f"{GOLD_PATH}/fact_transactions")
        )

        print("========== GOLD FACT PASS ==========")

        print(
            f"Durée totale : "
            f"{time.monotonic() - start:.2f} s"
        )

    finally:

        if fact is not None:
            fact.unpersist()

        spark.stop()


if __name__ == "__main__":
    main()