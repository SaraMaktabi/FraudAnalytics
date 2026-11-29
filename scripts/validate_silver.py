"""Validation légère et consolidée des tables Silver existantes."""

from __future__ import annotations

import sys

sys.path.insert(0, "/opt/project")

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from processing.silver.process_references import validate_types
from quality.great_expectations.expectations.mcc import mcc_expectations
from quality.great_expectations.expectations.transactions import BUSINESS_COLUMNS
from quality.validator import DataQualityValidator


SILVER_ROOT = "s3a://silver"

EXPECTED_COUNTS = {
    "mcc": 109,
    "users": 2000,
    "cards": 6146,
    "transactions_batch": 5574282,
    "transactions_stream": 1159966,
    "labels_batch": 3734869,
    "labels_stream": 777339,
}


def read_table(spark, name):
    return spark.read.format("delta").load(f"{SILVER_ROOT}/{name}")


def count_files(spark, path, suffix=None):
    files = spark.read.format("binaryFile").load(path)
    if suffix:
        files = files.filter(F.col("path").endswith(suffix))
    return files.count()


def main():
    spark = (
        SparkSession.builder
        .appName("FraudAnalytics-Validate-Silver")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        tables = {
            name: read_table(spark, name)
            for name in EXPECTED_COUNTS
        }

        print("========== VALIDATION SILVER ==========")
        for name, expected in EXPECTED_COUNTS.items():
            actual = tables[name].count()
            print(f"{name}: {actual} (attendu {expected}) - "
                  f"{'PASS' if actual == expected else 'FAIL'}")
            if actual != expected:
                raise RuntimeError(f"Volumétrie Silver incorrecte : {name}")

        transactions_batch = tables["transactions_batch"]
        transactions_stream = tables["transactions_stream"]
        labels_batch = tables["labels_batch"]
        labels_stream = tables["labels_stream"]

        transaction_total = (
            transactions_batch.count() + transactions_stream.count()
        )
        label_total = labels_batch.count() + labels_stream.count()
        fraud_total = (
            labels_batch.filter(F.col("is_fraud") == 1).count()
            + labels_stream.filter(F.col("is_fraud") == 1).count()
        )
        non_fraud_total = (
            labels_batch.filter(F.col("is_fraud") == 0).count()
            + labels_stream.filter(F.col("is_fraud") == 0).count()
        )
        unlabeled_total = transaction_total - label_total

        totals = {
            "total_transactions": (transaction_total, 6734248),
            "total_labels": (label_total, 4512208),
            "total_frauds": (fraud_total, 7798),
            "total_non_frauds": (non_fraud_total, 4504410),
            "unlabeled_transactions": (unlabeled_total, 2222040),
        }
        for name, (actual, expected) in totals.items():
            print(f"{name}: {actual} (attendu {expected}) - "
                  f"{'PASS' if actual == expected else 'FAIL'}")
            if actual != expected:
                raise RuntimeError(f"Agrégat Silver incorrect : {name}")

        batch_types = {
            field.name: field.dataType.simpleString()
            for field in transactions_batch.schema
            if field.name in BUSINESS_COLUMNS
        }
        stream_types = {
            field.name: field.dataType.simpleString()
            for field in transactions_stream.schema
            if field.name in BUSINESS_COLUMNS
        }
        compatible = batch_types == stream_types
        print(f"Schémas métier Batch/Streaming compatibles : {compatible}")
        if not compatible:
            raise RuntimeError("Schémas métier Batch/Streaming incompatibles")

        sensitive = {
            "card_number", "cvv", "address", "latitude", "longitude"
        }
        sensitive_present = any(
            sensitive.intersection(frame.columns)
            for frame in tables.values()
        )
        print(f"Colonnes sensibles absentes : {not sensitive_present}")
        if sensitive_present:
            raise RuntimeError("Colonne sensible présente dans Silver")

        for name in ("transactions_batch", "transactions_stream"):
            detail = DeltaTable.forPath(
                spark, f"{SILVER_ROOT}/{name}"
            ).detail().select("partitionColumns").first()[0]
            partitioned = detail == ["year"]
            print(f"Partitionnement {name} par year : {partitioned}")
            if not partitioned:
                raise RuntimeError(f"Partitionnement incorrect : {name}")

        checkpoint_path = f"{SILVER_ROOT}/_checkpoints/transactions_stream"
        checkpoint_files = count_files(spark, checkpoint_path)
        print(f"Checkpoint Silver lisible : {checkpoint_files > 0}")
        if checkpoint_files == 0:
            raise RuntimeError("Checkpoint Silver absent ou vide")

        validator = DataQualityValidator(persist_results=True)
        validator.register("mcc_silver_final", mcc_expectations())
        mcc_result = validator.validate(
            tables["mcc"],
            "mcc_silver_final",
        )
        if not mcc_result.success:
            raise RuntimeError("Validation MCC finale échouée")

        quality = read_table(spark, f"_quality/validation_results")
        quality_count = quality.count()
        print(f"Résultats qualité lisibles : {quality_count > 0}")
        if quality_count == 0:
            raise RuntimeError("Table des résultats qualité vide")

        for name in EXPECTED_COUNTS:
            parquet = count_files(
                spark,
                f"{SILVER_ROOT}/{name}",
                ".parquet",
            )
            delta_log = count_files(
                spark,
                f"{SILVER_ROOT}/{name}/_delta_log",
            )
            print(f"{name}: parquet={parquet > 0}, delta_log={delta_log > 0}")
            if parquet == 0 or delta_log == 0:
                raise RuntimeError(f"Fichiers Delta absents : {name}")

        print("========== SILVER VALIDATION PASS ==========")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
