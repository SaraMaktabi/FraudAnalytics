"""Smoke test for the Airflow-to-Spark Standalone connection."""

from __future__ import annotations

from pyspark.sql import SparkSession, functions as F


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("FraudAnalytics-Airflow-Spark-Smoke-Test")
        .getOrCreate()
    )

    try:
        spark.sparkContext.setLogLevel("WARN")
        print(f"Spark version: {spark.version}", flush=True)
        print(f"Spark master: {spark.sparkContext.master}", flush=True)
        print(
            f"Spark application ID: {spark.sparkContext.applicationId}",
            flush=True,
        )

        total = (
            spark.range(0, 1000, numPartitions=2)
            .agg(F.sum("id").alias("total"))
            .first()["total"]
        )
        if total != 499500:
            raise RuntimeError(f"Unexpected distributed sum: {total}")
        print("Distributed sum: 499500", flush=True)

        mcc = spark.read.format("delta").load("s3a://gold/dim_mcc")
        mcc_count = mcc.count()
        if mcc_count != 109:
            raise RuntimeError(f"Unexpected dim_mcc count: {mcc_count}")
        print("dim_mcc rows: 109", flush=True)
        print("SPARK_SMOKE_TEST_PASSED", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
