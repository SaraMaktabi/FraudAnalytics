"""Validation globale légère des tables Gold."""

from __future__ import annotations

import sys
import time

sys.path.insert(0, "/opt/project")

from delta.tables import DeltaTable
from pyspark.sql import SparkSession, functions as F


GOLD_PATH = "s3a://gold"
SENSITIVE_COLUMNS = {
    "card_number",
    "cvv",
    "address",
    "latitude",
    "longitude",
}
EXPECTED_COUNTS = {
    "dim_date": 1826,
    "dim_customer": 2000,
    "dim_card": 6146,
    "dim_mcc": 109,
    "fact_transactions": 6734248,
    "cube_fraud": 29234,
}


def read_delta(spark: SparkSession, table: str):
    return spark.read.format("delta").load(f"{GOLD_PATH}/{table}")


def fail(message: str) -> None:
    raise RuntimeError(f"Validation Gold FAIL: {message}")


def main() -> None:
    start = time.monotonic()
    spark = SparkSession.builder.appName("FraudAnalytics-Validate-Gold").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    try:
        tables = {name: read_delta(spark, name) for name in EXPECTED_COUNTS}

        counts = {}
        for name, df in tables.items():
            counts[name] = df.count()
            if counts[name] != EXPECTED_COUNTS[name]:
                fail(f"{name}: {counts[name]} lignes, attendu {EXPECTED_COUNTS[name]}")
            sensitive = sorted(SENSITIVE_COLUMNS.intersection(df.columns))
            if sensitive:
                fail(f"{name}: colonnes sensibles présentes")

        fact = tables["fact_transactions"]
        fact_stats = fact.agg(
            F.count(F.when(F.col("is_fraud") == 1, 1)).alias("frauds"),
            F.count(F.when(F.col("is_fraud") == 0, 1)).alias("non_frauds"),
            F.count(F.when(F.col("is_fraud").isNull(), 1)).alias("unknown"),
            F.sum("amount").alias("total_amount"),
        ).first().asDict()

        expected_fact = {
            "frauds": 7798,
            "non_frauds": 4504410,
            "unknown": 2222040,
            "total_amount": 288088890.21,
        }
        for column, expected in expected_fact.items():
            actual = fact_stats[column]
            if column == "total_amount":
                actual = float(actual)
            if actual != expected:
                fail(f"fact_transactions.{column}: {actual}, attendu {expected}")

        detail = DeltaTable.forPath(spark, f"{GOLD_PATH}/fact_transactions").detail()
        partition_columns = detail.select("partitionColumns").first()[0]
        if partition_columns != ["year"]:
            fail(f"partitionnement fact_transactions: {partition_columns}")

        cube = tables["cube_fraud"]
        grouping_ids = cube.select("grouping_id").distinct().count()
        if grouping_ids != 16:
            fail(f"grouping_id distincts: {grouping_ids}")

        global_rows = cube.filter(F.col("grouping_id") == 31)
        if global_rows.count() != 1:
            fail("l'agrégation globale ne contient pas une seule ligne")

        global_stats = global_rows.select(
            "total_transactions",
            "total_amount",
            "labeled_transactions",
            "fraud_count",
            "non_fraud_count",
            "unknown_count",
            "fraud_rate_pct",
        ).first().asDict()
        cube_fact_mapping = {
            "total_transactions": 6734248,
            "total_amount": 288088890.21,
            "labeled_transactions": 4512208,
            "fraud_count": 7798,
            "non_fraud_count": 4504410,
            "unknown_count": 2222040,
        }
        for column, expected in cube_fact_mapping.items():
            actual = global_stats[column]
            if column == "total_amount":
                actual = float(actual)
            if actual != expected:
                fail(f"cube global {column}: {actual}, attendu {expected}")
        if abs(float(global_stats["fraud_rate_pct"]) - 0.172820) > 0.000001:
            fail(f"taux de fraude global: {global_stats['fraud_rate_pct']}")

        checkpoint = spark._jvm.org.apache.hadoop.fs.Path(
            "s3a://gold/_checkpoints/transactions_stream"
        )
        filesystem = checkpoint.getFileSystem(spark._jsc.hadoopConfiguration())
        if not filesystem.exists(checkpoint) or not filesystem.listStatus(checkpoint):
            fail("checkpoint Gold Streaming absent ou illisible")

        print("========== VALIDATION GOLD PASS ==========")
        for name, count in counts.items():
            print(f"{name}: {count} lignes")
        print(f"KPI fact: {fact_stats}")
        print(f"Cube global: {global_stats}")
        print(f"grouping_id distincts: {grouping_ids}")
        print(f"Partition fact_transactions: {partition_columns}")
        print("Checkpoint Gold Streaming: présent et lisible")
        print(f"Durée totale : {time.monotonic() - start:.2f} s")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
