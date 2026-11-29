"""Traitement des labels de fraude Bronze vers Silver."""

import argparse
import sys
import time

sys.path.insert(0, "/opt/project")

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from quality.validator import (
    DataQualityValidator,
    DataQualityError,
)

from quality.great_expectations.expectations.labels import (
    LABEL_COLUMNS,
    labels_expectations,
)

from processing.silver.process_references import validate_types


BRONZE_PATH = "s3a://bronze"
SILVER_PATH = "s3a://silver"


def read_delta(spark, path):

    return spark.read.format("delta").load(path)


def process_labels(spark, validator, branch):

    start = time.monotonic()

    table = f"labels_{branch}"

    print(f"\n========== {table.upper()} ==========")

    # 1. Lecture Bronze

    labels = read_delta(
        spark,
        f"{BRONZE_PATH}/{table}"
    )

    # 2. Validation qualité

    validator.validate(
        labels.select(*LABEL_COLUMNS),
        f"labels_{branch}"
    )

    validate_types(labels, {
        "transaction_id": "string",
        "is_fraud": "int",
    })

    # 3. Intégrité référentielle

    transactions = read_delta(
        spark,
        f"{SILVER_PATH}/transactions_{branch}"
    )

    missing = (
        labels
        .join(
            transactions.select(
                F.col("id").alias("transaction_id")
            ),
            on="transaction_id",
            how="left_anti"
        )
        .count()
    )

    if missing > 0:

        raise DataQualityError(
            f"{missing} labels sans transaction."
        )

    # 4. Transformation

    silver = labels.withColumn(
        "_processed_at",
        F.current_timestamp()
    )

    # 5. Statistiques

    stats = silver.agg(

        F.count("*").alias("total"),

        F.count(
            F.when(F.col("is_fraud") == 1, 1)
        ).alias("frauds"),

        F.count(
            F.when(F.col("is_fraud") == 0, 1)
        ).alias("non_frauds"),

    ).first().asDict()

    # 6. Écriture Delta

    (
        silver.write
        .format("delta")
        .mode("overwrite")
        .save(f"{SILVER_PATH}/{table}")
    )

    print(f"Total : {stats['total']}")
    print(f"Fraudes : {stats['frauds']}")
    print(f"Non-fraudes : {stats['non_frauds']}")
    print(f"Labels orphelins : {missing}")
    print(f"Durée : {time.monotonic() - start:.2f} s")
    print("Statut : PASS")


def main():

    parser = argparse.ArgumentParser(description=__doc__)

    parser.add_argument(
        "--branch",
        choices=["batch", "stream", "all"],
        required=True
    )

    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("FraudAnalytics-Silver-Labels")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        validator = DataQualityValidator(persist_results=True)

        validator.register(
            "labels_batch",
            labels_expectations()
        )

        validator.register(
            "labels_stream",
            labels_expectations()
        )

        branches = (
            ["batch", "stream"]
            if args.branch == "all"
            else [args.branch]
        )

        for branch in branches:

            process_labels(
                spark,
                validator,
                branch
            )

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
