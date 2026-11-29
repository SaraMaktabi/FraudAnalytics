"""Alimentation incrémentale de la table de faits Gold depuis Silver Streaming."""

from __future__ import annotations

import argparse
import sys
import time

sys.path.insert(0, "/opt/project")

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, functions as F

from processing.gold.build_fact import (
    GOLD_PATH,
    build_branch,
    read_delta,
    validate_dimensions,
)
from quality.validator import DataQualityError


SILVER_PATH = "s3a://silver"
SOURCE_PATH = f"{SILVER_PATH}/transactions_stream"
TARGET_PATH = f"{GOLD_PATH}/fact_transactions"
CHECKPOINT_PATH = "s3a://gold/_checkpoints/transactions_stream"

# Toutes ces colonnes décrivent la transaction et sont immuables après ingestion.
IMMUTABLE_COLUMNS = (
    "transaction_date",
    "date_key",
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


def _assert_unique(df: DataFrame, column: str, message: str) -> None:
    if df.groupBy(column).count().filter(F.col("count") > 1).limit(1).count():
        raise DataQualityError(message)


def _assert_source_batch(batch: DataFrame) -> None:
    _assert_unique(
        batch,
        "transaction_id",
        "Le micro-batch contient des transaction_id dupliqués.",
    )
    invalid = batch.filter(
        F.col("transaction_id").isNull()
        | F.col("amount").isNull()
        | F.col("transaction_date").isNull()
        | ~F.col("is_fraud").isin([0, 1]) & F.col("is_fraud").isNotNull()
    ).limit(1).count()
    if invalid:
        raise DataQualityError("Le micro-batch contient des valeurs invalides.")


def _conflicts(target: DataFrame, source: DataFrame) -> DataFrame:
    joined = target.alias("target").join(
        source.alias("source"),
        F.col("target.transaction_id") == F.col("source.transaction_id"),
        "inner",
    )
    condition = F.lit(False)
    for column in IMMUTABLE_COLUMNS:
        condition = condition | ~F.col(f"target.{column}").eqNullSafe(
            F.col(f"source.{column}")
        )
    # Un remplacement entre deux labels connus est explicitement interdit.
    condition = condition | (
        F.col("target.is_fraud").isNotNull()
        & F.col("source.is_fraud").isNotNull()
        & ~F.col("target.is_fraud").eqNullSafe(F.col("source.is_fraud"))
    )
    return joined.filter(condition)


def merge_transaction_batch(
    spark: SparkSession,
    batch: DataFrame,
    target_path: str = TARGET_PATH,
) -> dict[str, int]:
    """MERGE idempotent d'un micro-batch Gold, sans remplacement métier."""
    _assert_source_batch(batch)
    target = DeltaTable.forPath(spark, target_path)
    target_df = target.toDF()

    conflict_count = _conflicts(target_df, batch).limit(1).count()
    if conflict_count:
        raise DataQualityError("Conflit de valeurs métier dans le micro-batch Gold.")

    existing = target_df.select("transaction_id").join(
        batch.select("transaction_id"), "transaction_id", "inner"
    ).count()
    new_count = batch.count() - existing
    label_updates = target_df.alias("target").join(
        batch.alias("source"),
        F.col("target.transaction_id") == F.col("source.transaction_id"),
        "inner",
    ).filter(
        F.col("target.is_fraud").isNull()
        & F.col("source.is_fraud").isNotNull()
    ).count()

    (
        target.alias("target")
        .merge(
            batch.alias("source"),
            "target.transaction_id = source.transaction_id",
        )
        .whenMatchedUpdate(
            condition=(
                F.col("target.is_fraud").isNull()
                & F.col("source.is_fraud").isNotNull()
            ),
            set={"is_fraud": "source.is_fraud"},
        )
        .whenNotMatchedInsertAll()
        .execute()
    )
    return {
        "source_rows": batch.count(),
        "new_rows": new_count,
        "label_updates": label_updates,
    }


def process_micro_batch(
    spark: SparkSession,
    batch_df: DataFrame,
    batch_id: int,
    labels_path: str = f"{SILVER_PATH}/labels_stream",
) -> dict[str, int]:
    if batch_df.isEmpty():
        return {"source_rows": 0, "new_rows": 0, "label_updates": 0}

    labels = read_delta(spark, labels_path).select("transaction_id", "is_fraud")
    gold_batch = build_branch(batch_df, labels).withColumn(
        "_gold_processed_at", F.current_timestamp()
    )
    validate_dimensions(gold_batch, spark)
    result = merge_transaction_batch(spark, gold_batch)
    print(
        f"Micro-batch {batch_id}: {result['source_rows']} lignes, "
        f"{result['new_rows']} nouvelles, {result['label_updates']} labels actualisés"
    )
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=["available", "continuous"], default="available")
    parser.add_argument("--interval", default="30 seconds")
    parser.add_argument("--max-bytes", default="128m")
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("FraudAnalytics-Gold-Streaming").getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    query = None
    start = time.monotonic()
    try:
        source = spark.readStream.format("delta").option(
            "maxBytesPerTrigger", args.max_bytes
        ).load(SOURCE_PATH)

        def foreach_batch(batch_df, batch_id):
            process_micro_batch(spark, batch_df, batch_id)

        writer = (
            source.writeStream.queryName("gold_fact_transactions_stream")
            .outputMode("append")
            .foreachBatch(foreach_batch)
            .option("checkpointLocation", CHECKPOINT_PATH)
        )
        if args.mode == "available":
            writer = writer.trigger(availableNow=True)
        else:
            writer = writer.trigger(processingTime=args.interval)
        query = writer.start()
        query.awaitTermination()
        print(f"Durée totale Gold Streaming : {time.monotonic() - start:.2f} s")
    finally:
        if query is not None and query.isActive:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
