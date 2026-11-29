"""Ingestion batch des données dans la couche Bronze."""

from __future__ import annotations

import argparse
import json
import sys

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

sys.path.insert(0, "/opt/project/processing/common")

from schemas import (
    CARDS_SCHEMA,
    LABELS_SCHEMA,
    TRANSACTIONS_SCHEMA,
    USERS_SCHEMA,
)


# ==========================================================
# Configuration
# ==========================================================

DATA_ROOT = "/opt/project/data"
BRONZE_ROOT = "s3a://bronze"

MCC_PATH = f"{DATA_ROOT}/raw/mcc_codes.json"
CARDS_PATH = f"{DATA_ROOT}/raw/cards_data.csv"
USERS_PATH = f"{DATA_ROOT}/raw/users_data.csv"
TRANSACTIONS_PATH = f"{DATA_ROOT}/prepared/transactions.csv"
LABELS_PATH = f"{DATA_ROOT}/prepared/train_fraud_labels.csv"


# ==========================================================
# Écriture Delta Lake
# ==========================================================

def read_csv(spark: SparkSession, path: str, schema):
    return (
        spark.read
        .option("header", True)
        .schema(schema)
        .csv(path)
    )


def validate_delta(spark: SparkSession, table_name: str):
    path = f"{BRONZE_ROOT}/{table_name}"
    delta = spark.read.format("delta").load(path)
    print(f"Validation {path} : {delta.count()} lignes")
    print(f"Colonnes {table_name} : {delta.columns}")

def write_delta(df: DataFrame, table_name: str, partition_by=None):

    path = f"{BRONZE_ROOT}/{table_name}"

    writer = (
        df.write
        .format("delta")
        .mode("overwrite")
    )
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.save(path)

    print(f"Table Bronze enregistrée : {path}")
    validate_delta(df.sparkSession, table_name)


# ==========================================================
# Ingestion MCC
# ==========================================================

def ingest_mcc(spark: SparkSession):

    print("\n========== INGESTION MCC ==========")

    with open(MCC_PATH, "r", encoding="utf-8") as file:
        mcc_data = json.load(file)

    mcc = spark.createDataFrame(
        list(mcc_data.items()),
        schema="mcc string, description string"
    )

    write_delta(mcc, "mcc")


def ingest_cards(spark: SparkSession):
    print("\n========== INGESTION CARDS ==========")
    cards = read_csv(spark, CARDS_PATH, CARDS_SCHEMA).drop("card_number", "cvv")
    write_delta(cards, "cards")


def ingest_users(spark: SparkSession):
    print("\n========== INGESTION USERS ==========")
    users = read_csv(spark, USERS_PATH, USERS_SCHEMA).drop(
        "address", "latitude", "longitude"
    )
    write_delta(users, "users")


def ingest_transactions(spark: SparkSession):
    print("\n========== INGESTION TRANSACTIONS BATCH ==========")
    transactions = read_csv(spark, TRANSACTIONS_PATH, TRANSACTIONS_SCHEMA)
    transactions = (
        transactions
        .withColumn("year", F.substring("date", 1, 4).cast("int"))
        .where(F.col("year").between(2015, 2018))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
        .withColumn("_ingestion_type", F.lit("batch"))
    )
    write_delta(transactions, "transactions_batch", partition_by=["year"])


def ingest_labels(spark: SparkSession):
    print("\n========== INGESTION LABELS BATCH ==========")
    labels = read_csv(spark, LABELS_PATH, LABELS_SCHEMA)
    transactions_batch = (
        spark.read
        .format("delta")
        .load(f"{BRONZE_ROOT}/transactions_batch")
        .select("id")
    )
    labels_batch = (
        labels
        .join(
            transactions_batch,
            labels.transaction_id == transactions_batch.id,
            "left_semi",
        )
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_ingestion_type", F.lit("batch"))
        .withColumn("_source_file", F.lit(LABELS_PATH))
    )
    write_delta(labels_batch, "labels_batch")


def ingest_labels_stream(spark: SparkSession):
    print("\n========== INGESTION LABELS STREAM ==========")
    labels = read_csv(spark, LABELS_PATH, LABELS_SCHEMA)
    transactions_stream = (
        spark.read
        .format("delta")
        .load(f"{BRONZE_ROOT}/transactions_stream")
        .select("id")
    )
    labels_stream = (
        labels
        .join(
            transactions_stream,
            labels.transaction_id == transactions_stream.id,
            "left_semi",
        )
        .select("transaction_id", "is_fraud")
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_ingestion_type", F.lit("batch"))
        .withColumn("_source_file", F.lit(LABELS_PATH))
    )
    write_delta(labels_stream, "labels_stream")


# ==========================================================
# Ingestions disponibles
# ==========================================================

INGESTIONS = {
    "mcc": ingest_mcc,
    "cards": ingest_cards,
    "users": ingest_users,
    "transactions": ingest_transactions,
    "labels": ingest_labels,
    "labels_stream": ingest_labels_stream,
}

ALL_INGESTIONS = tuple(
    name for name in INGESTIONS if name != "labels_stream"
)


# ==========================================================
# Fonction principale
# ==========================================================

def main():

    parser = argparse.ArgumentParser(description=__doc__)

    parser.add_argument(
        "--dataset",
        choices=["all", *INGESTIONS.keys()],
        required=True
    )

    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName(f"FraudAnalytics-Bronze-{args.dataset}")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        if args.dataset == "all":
            for name in ALL_INGESTIONS:
                INGESTIONS[name](spark)
        else:
            INGESTIONS[args.dataset](spark)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
