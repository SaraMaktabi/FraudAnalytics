"""Actualisation incrémentale des labels dans la table de faits Gold."""

from __future__ import annotations

import argparse
import sys
import time

sys.path.insert(0, "/opt/project")

from delta.tables import DeltaTable
from pyspark.sql import SparkSession, functions as F

from quality.validator import DataQualityError


SILVER_PATH = "s3a://silver"
GOLD_FACT_PATH = "s3a://gold/fact_transactions"


def read_delta(spark, path):
    return spark.read.format("delta").load(path)


def merge_labels(spark, labels, target_path=GOLD_FACT_PATH):
    target = DeltaTable.forPath(spark, target_path)
    target_df = target.toDF()
    labels = labels.select("transaction_id", "is_fraud")

    invalid = labels.filter(
        F.col("is_fraud").isNotNull() & ~F.col("is_fraud").isin([0, 1])
    ).limit(1).count()
    if invalid:
        raise DataQualityError("Label invalide dans la source Silver.")
    if labels.groupBy("transaction_id").count().filter(F.col("count") > 1).limit(1).count():
        raise DataQualityError("Plusieurs labels existent pour une transaction.")

    conflicts = target_df.alias("target").join(
        labels.alias("source"),
        F.col("target.transaction_id") == F.col("source.transaction_id"),
        "inner",
    ).filter(
        F.col("target.is_fraud").isNotNull()
        & F.col("source.is_fraud").isNotNull()
        & ~F.col("target.is_fraud").eqNullSafe(F.col("source.is_fraud"))
    )
    if conflicts.limit(1).count():
        raise DataQualityError("Conflit entre un label Gold connu et un label Silver.")

    orphaned = labels.join(
        target_df.select("transaction_id"), "transaction_id", "left_anti"
    ).count()
    if orphaned:
        raise DataQualityError(f"{orphaned} labels ne correspondent à aucune transaction Gold.")

    updates = target_df.alias("target").join(
        labels.alias("source"),
        F.col("target.transaction_id") == F.col("source.transaction_id"),
        "inner",
    ).filter(
        F.col("target.is_fraud").isNull() & F.col("source.is_fraud").isNotNull()
    ).count()

    (
        target.alias("target")
        .merge(labels.alias("source"), "target.transaction_id = source.transaction_id")
        .whenMatchedUpdate(
            condition=(
                F.col("target.is_fraud").isNull()
                & F.col("source.is_fraud").isNotNull()
            ),
            set={"is_fraud": "source.is_fraud"},
        )
        .execute()
    )
    return updates


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--branch", choices=["batch", "stream", "all"], required=True)
    args = parser.parse_args()
    branches = ["batch", "stream"] if args.branch == "all" else [args.branch]

    spark = SparkSession.builder.appName("FraudAnalytics-Gold-Update-Labels").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    start = time.monotonic()
    try:
        total_updates = 0
        for branch in branches:
            labels = read_delta(spark, f"{SILVER_PATH}/labels_{branch}")
            updates = merge_labels(spark, labels)
            total_updates += updates
            print(f"labels_{branch}: {updates} labels actualisés")
        print(f"Total labels actualisés : {total_updates}")
        print(f"Durée totale : {time.monotonic() - start:.2f} s")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
