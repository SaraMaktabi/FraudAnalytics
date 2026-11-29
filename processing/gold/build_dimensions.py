"""Construction des dimensions du modèle Gold."""

import sys
import time

sys.path.insert(0, "/opt/project")

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from quality.validator import DataQualityError


SILVER_PATH = "s3a://silver"
GOLD_PATH = "s3a://gold"


def read_silver(spark, table):

    return (
        spark.read
        .format("delta")
        .load(f"{SILVER_PATH}/{table}")
    )


# ==========================================================
# Dimension Date
# ==========================================================

def build_dim_date(spark):

    df = spark.sql("""
        SELECT explode(
            sequence(
                DATE '2015-01-01',
                DATE '2019-12-31',
                INTERVAL 1 DAY
            )
        ) AS full_date
    """)

    return df.select(

        F.date_format(
            "full_date", "yyyyMMdd"
        ).cast("int").alias("date_key"),

        F.col("full_date"),

        F.year("full_date").alias("year"),

        F.quarter("full_date").alias("quarter"),

        F.month("full_date").alias("month"),

        F.date_format(
            "full_date", "MMMM"
        ).alias("month_name"),

        F.dayofmonth("full_date").alias("day"),

        (
            F.pmod(
                F.dayofweek("full_date") + 5, 7
            ) + 1
        ).alias("day_of_week"),

        F.date_format(
            "full_date", "EEEE"
        ).alias("day_name"),

        F.dayofweek("full_date")
        .isin([1, 7])
        .alias("is_weekend"),
    )


# ==========================================================
# Dimension Customer
# ==========================================================

def build_dim_customer(spark):

    return (
        read_silver(spark, "users")
        .withColumnRenamed("id", "client_id")
    )


# ==========================================================
# Dimension Card
# ==========================================================

def build_dim_card(spark):

    return (
        read_silver(spark, "cards")
        .withColumnRenamed("id", "card_id")
    )


# ==========================================================
# Dimension MCC
# ==========================================================

def build_dim_mcc(spark):

    return read_silver(spark, "mcc")


# ==========================================================
# Validation des dimensions
# ==========================================================

def validate_dimension(df, table, key):

    stats = df.agg(

        F.count("*").alias("total"),

        F.countDistinct(key).alias("distinct_ids"),

        F.count(
            F.when(F.col(key).isNull(), 1)
        ).alias("null_ids"),

    ).first().asDict()

    if (
        stats["total"] == 0
        or stats["null_ids"] > 0
        or stats["total"] != stats["distinct_ids"]
    ):

        raise DataQualityError(
            f"Dimension non conforme : {table}"
        )

    print(f"{table} : {stats['total']} lignes — PASS")


def write_dimension(df, table):

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .save(f"{GOLD_PATH}/{table}")
    )


# ==========================================================
# Pipeline principal
# ==========================================================

def main():

    start = time.monotonic()

    spark = (
        SparkSession.builder
        .appName("FraudAnalytics-Gold-Dimensions")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        dimensions = [
            (
                "dim_date",
                build_dim_date(spark),
                "date_key"
            ),
            (
                "dim_customer",
                build_dim_customer(spark),
                "client_id"
            ),
            (
                "dim_card",
                build_dim_card(spark),
                "card_id"
            ),
            (
                "dim_mcc",
                build_dim_mcc(spark),
                "mcc"
            ),
        ]

        # Valider avant toute écriture
        for table, df, key in dimensions:

            validate_dimension(df, table, key)

        # Écriture des dimensions Gold
        for table, df, _ in dimensions:

            write_dimension(df, table)

        print("========== GOLD DIMENSIONS PASS ==========")

        print(
            f"Durée totale : "
            f"{time.monotonic() - start:.2f} s"
        )

    finally:

        spark.stop()


if __name__ == "__main__":
    main()