"""Construction du cube analytique FraudAnalytics."""

import sys
import time

sys.path.insert(0, "/opt/project")

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from quality.validator import DataQualityError


GOLD_PATH = "s3a://gold"

FACT_PATH = f"{GOLD_PATH}/fact_transactions"
CUBE_PATH = f"{GOLD_PATH}/cube_fraud"


# ==========================================================
# 1. Ensembles de regroupement
# ==========================================================

TIME_LEVELS = [
    [],
    ["year"],
    ["year", "quarter"],
    ["year", "quarter", "month"],
]

BUSINESS_LEVELS = [
    [],
    ["use_chip"],
    ["mcc"],
    ["use_chip", "mcc"],
]


def build_grouping_sets():

    groups = []

    for time_level in TIME_LEVELS:

        for business_level in BUSINESS_LEVELS:

            columns = time_level + business_level

            groups.append(
                "(" + ", ".join(columns) + ")"
            )

    return ",\n".join(groups)


# ==========================================================
# 2. Construction du cube Spark SQL
# ==========================================================

def build_cube(spark, fact):

    fact.select(
        "year",
        F.quarter(
            "transaction_date"
        ).alias("quarter"),
        F.month(
            "transaction_date"
        ).alias("month"),
        "use_chip",
        "mcc",
        "amount",
        "is_fraud",
        "errors",
    ).createOrReplaceTempView("transactions_olap")

    grouping_sets = build_grouping_sets()

    return spark.sql(f"""

        SELECT

            year,
            quarter,
            month,
            use_chip,
            mcc,

            GROUPING_ID(
                year,
                quarter,
                month,
                use_chip,
                mcc
            ) AS grouping_id,

            CASE
                WHEN GROUPING(year) = 1 THEN 'GLOBAL'
                WHEN GROUPING(quarter) = 1 THEN 'YEAR'
                WHEN GROUPING(month) = 1 THEN 'QUARTER'
                ELSE 'MONTH'
            END AS time_level,

            COUNT(*) AS total_transactions,

            SUM(amount) AS total_amount,

            AVG(amount) AS avg_amount,

            COUNT(is_fraud)
                AS labeled_transactions,

            COUNT(
                CASE WHEN is_fraud = 1 THEN 1 END
            ) AS fraud_count,

            COUNT(
                CASE WHEN is_fraud = 0 THEN 1 END
            ) AS non_fraud_count,

            COUNT(
                CASE WHEN is_fraud IS NULL THEN 1 END
            ) AS unknown_count,

            SUM(
                CASE
                    WHEN is_fraud = 1 THEN amount
                    ELSE CAST(0 AS DECIMAL(18,2))
                END
            ) AS fraud_amount,

            ROUND(
                100.0 *
                COUNT(
                    CASE WHEN is_fraud = 1 THEN 1 END
                )
                / NULLIF(COUNT(is_fraud), 0),
                6
            ) AS fraud_rate_pct,

            ROUND(
                100.0 * COUNT(is_fraud)
                / COUNT(*),
                6
            ) AS label_coverage_pct,

            COUNT(errors) AS error_count

        FROM transactions_olap

        GROUP BY
            year,
            quarter,
            month,
            use_chip,
            mcc
        GROUPING SETS (
            {grouping_sets}
        )

    """)


# ==========================================================
# 3. Validation du cube
# ==========================================================

def validate_cube(cube, fact):

    source = fact.agg(

        F.count("*").alias("total_transactions"),

        F.sum("amount").alias("total_amount"),

        F.count("is_fraud")
        .alias("labeled_transactions"),

        F.count(
            F.when(F.col("is_fraud") == 1, 1)
        ).alias("fraud_count"),

        F.count(
            F.when(F.col("is_fraud") == 0, 1)
        ).alias("non_fraud_count"),

        F.count(
            F.when(F.col("is_fraud").isNull(), 1)
        ).alias("unknown_count"),

    ).first().asDict()

    # Agrégation globale, toutes dimensions confondues

    global_rows = (
        cube.filter(F.col("grouping_id") == 31)
        .limit(2)
        .collect()
    )

    if len(global_rows) != 1:

        raise DataQualityError(
            "Agrégation globale invalide."
        )

    global_stats = global_rows[0].asDict()

    for column, expected in source.items():

        if global_stats[column] != expected:

            raise DataQualityError(
                f"KPI global incohérent : {column}"
            )

    # Vérification de chaque ensemble de regroupement

    totals = cube.groupBy("grouping_id").agg(

        F.sum("total_transactions")
        .alias("total_transactions"),

        F.sum("total_amount")
        .alias("total_amount"),

        F.sum("fraud_count")
        .alias("fraud_count"),

        F.sum("labeled_transactions")
        .alias("labeled_transactions"),

        F.sum("non_fraud_count")
        .alias("non_fraud_count"),

        F.sum("unknown_count")
        .alias("unknown_count"),

    ).collect()

    if len(totals) != 16:

        raise DataQualityError(
            "Nombre de regroupements incorrect."
        )

    for row in totals:

        values = row.asDict()

        for column, expected in source.items():

            if values[column] != expected:

                raise DataQualityError(
                    "Regroupement incohérent : "
                    f"{row.grouping_id}, {column}"
                )

    invalid = cube.filter(

        (
            F.col("total_transactions")
            != F.col("fraud_count")
            + F.col("non_fraud_count")
            + F.col("unknown_count")
        )

        | (
            F.col("labeled_transactions")
            != F.col("fraud_count")
            + F.col("non_fraud_count")
        )

    ).limit(1).count()

    if invalid:

        raise DataQualityError(
            "Incohérence des indicateurs du cube."
        )

    print("16 regroupements OLAP : PASS")
    print("Conservation des indicateurs : PASS")

    print("KPI globaux :")

    for column in source:

        print(f"{column}: {global_stats[column]}")


# ==========================================================
# 4. Pipeline principal
# ==========================================================

def main():

    start = time.monotonic()

    spark = (
        SparkSession.builder
        .appName("FraudAnalytics-Gold-Cube")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    cube = None

    try:

        fact = (
            spark.read
            .format("delta")
            .load(FACT_PATH)
        )

        cube = build_cube(
            spark, fact
        ).persist(StorageLevel.DISK_ONLY)

        validate_cube(cube, fact)

        (
            cube.write
            .format("delta")
            .mode("overwrite")
            .save(CUBE_PATH)
        )

        print(f"Lignes du cube : {cube.count()}")

        print(
            f"Durée totale : "
            f"{time.monotonic() - start:.2f} s"
        )

        print("========== GOLD CUBE PASS ==========")

    finally:

        if cube is not None:
            cube.unpersist()

        spark.stop()


if __name__ == "__main__":
    main()
