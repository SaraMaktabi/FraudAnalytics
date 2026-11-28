"""Ingestion streaming Kafka vers la couche Bronze Delta Lake."""

from __future__ import annotations

import argparse
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
)

sys.path.insert(0, "/opt/project/processing/common")

from schemas import TRANSACTIONS_SCHEMA


# ==========================================================
# 1. Configuration
# ==========================================================

KAFKA_BOOTSTRAP_SERVERS = "kafka:29092"
KAFKA_TOPIC = "banking.public.transactions"

BRONZE_PATH = "s3a://bronze/transactions_stream"

CHECKPOINT_PATH = (
    "s3a://bronze/_checkpoints/transactions_stream"
)


# ==========================================================
# 2. Schéma Debezium
# ==========================================================

DEBEZIUM_SCHEMA = StructType([
    StructField("after", TRANSACTIONS_SCHEMA, True),
    StructField("op", StringType(), True),
    StructField("ts_ms", LongType(), True),
])


# ==========================================================
# 3. Lecture du flux Kafka
# ==========================================================

def read_kafka_stream(spark, max_offsets):

    return (
        spark.readStream
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            KAFKA_BOOTSTRAP_SERVERS
        )
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", max_offsets)
        .option("failOnDataLoss", "true")
        .load()
    )


# ==========================================================
# 4. Extraction des transactions
# ==========================================================

def parse_transactions(kafka_stream):

    parsed = kafka_stream.withColumn(
        "event",
        F.from_json(
            F.col("value").cast("string"),
            DEBEZIUM_SCHEMA
        )
    )

    transactions = (
        parsed

        # Conserver les créations et snapshots
        .filter(
            F.col("event.op").isin("c", "r")
            & F.col("event.after").isNotNull()
        )

        # Extraire les données et métadonnées
        .select(
            "event.after.*",

            F.col("topic").alias("_kafka_topic"),
            F.col("partition").alias("_kafka_partition"),
            F.col("offset").alias("_kafka_offset"),
            F.col("timestamp").alias("_kafka_timestamp"),

            F.col("event.op").alias("_cdc_op"),
            F.col("event.ts_ms").alias("_cdc_ts_ms"),
        )

        .withColumn(
            "year",
            F.substring("date", 1, 4).cast("int")
        )

        .withColumn(
            "_ingested_at",
            F.current_timestamp()
        )

        .withColumn(
            "_ingestion_type",
            F.lit("streaming")
        )
    )

    return transactions


# ==========================================================
# 5. Écriture Streaming dans Delta Lake
# ==========================================================

def write_stream(transactions, mode, interval):

    writer = (
        transactions.writeStream
        .queryName("bronze_transactions_stream")
        .format("delta")
        .outputMode("append")
        .partitionBy("year")
        .option(
            "checkpointLocation",
            CHECKPOINT_PATH
        )
    )

    if mode == "available":
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime=interval)

    return writer.start(BRONZE_PATH)


# ==========================================================
# 6. Fonction principale
# ==========================================================

def main():

    parser = argparse.ArgumentParser(description=__doc__)

    parser.add_argument(
        "--mode",
        choices=["available", "continuous"],
        default="continuous"
    )

    parser.add_argument(
        "--interval",
        default="10 seconds"
    )

    parser.add_argument(
        "--max-offsets",
        type=int,
        default=10000
    )

    args = parser.parse_args()

    if args.max_offsets <= 0:
        parser.error("--max-offsets doit être positif")

    spark = (
        SparkSession.builder
        .appName("FraudAnalytics-Bronze-Streaming")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    query = None

    try:

        print("========== INGESTION STREAMING ==========")
        print(f"Topic : {KAFKA_TOPIC}")
        print(f"Destination : {BRONZE_PATH}")
        print(f"Checkpoint : {CHECKPOINT_PATH}")
        print(f"Mode : {args.mode}")

        kafka_stream = read_kafka_stream(
            spark,
            args.max_offsets
        )

        transactions = parse_transactions(kafka_stream)

        transactions.printSchema()

        query = write_stream(
            transactions,
            args.mode,
            args.interval
        )

        query.awaitTermination()

        print("Ingestion streaming terminée.")

        if query.lastProgress:
            print("Dernière progression :")
            print(query.lastProgress)

    except KeyboardInterrupt:

        print("Arrêt demandé du streaming.")

    finally:

        if query is not None and query.isActive:
            query.stop()

        spark.stop()


if __name__ == "__main__":
    main()