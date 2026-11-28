"""Exploration des données du projet FraudAnalytics."""

from __future__ import annotations

import argparse
import sys
import json

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

sys.path.insert(0, "/opt/project/processing/common")

from schemas import (
    TRANSACTIONS_SCHEMA,
    LABELS_SCHEMA,
    CARDS_SCHEMA,
    USERS_SCHEMA,
)


# ==========================================================
# 1. Chemins des datasets
# ==========================================================

DATA_ROOT = "/opt/project/data"

TRANSACTIONS_PATH = f"{DATA_ROOT}/prepared/transactions.csv"
LABELS_PATH = f"{DATA_ROOT}/prepared/train_fraud_labels.csv"
CARDS_PATH = f"{DATA_ROOT}/raw/cards_data.csv"
USERS_PATH = f"{DATA_ROOT}/raw/users_data.csv"
MCC_PATH = f"{DATA_ROOT}/raw/mcc_codes.json"


# ==========================================================
# 2. Fonctions communes
# ==========================================================

def read_csv(spark, path, schema):
    """Lire un CSV avec un schéma explicite."""

    return (
        spark.read
        .option("header", True)
        .schema(schema)
        .csv(path)
    )

def read_mcc(spark: SparkSession):

    with open(MCC_PATH, "r", encoding="utf-8") as file:
        mcc_data = json.load(file)

    return spark.createDataFrame(
        list(mcc_data.items()),
        schema="mcc string, description string"
    )

def missing_count(column):
    """Compter les valeurs nulles et les chaînes vides."""

    return F.count(
        F.when(
            F.col(column).isNull()
            | (F.trim(F.col(column).cast("string")) == ""),
            1
        )
    )


def explore_reference(df: DataFrame, name: str):
    """Contrôler la qualité d'un référentiel."""

    print(f"\n========== {name} ==========")

    df.printSchema()

    df.agg(
        F.count("*").alias("total"),
        F.countDistinct("id").alias("unique_ids"),

        *[
            missing_count(c).alias(f"missing_{c}")
            for c in df.columns
        ]

    ).show(vertical=True)


# ==========================================================
# 3. Exploration des transactions
# ==========================================================

def explore_transactions(spark: SparkSession):

    print("\n========== TRANSACTIONS ==========")

    transactions = read_csv(
        spark,
        TRANSACTIONS_PATH,
        TRANSACTIONS_SCHEMA
    )

    transactions.printSchema()

    transactions.select(
        "date", "amount", "use_chip", "mcc"
    ).show(5, truncate=False)

    print("Partitions :", transactions.rdd.getNumPartitions())

    # Volumétrie et unicité des identifiants

    transactions.agg(
        F.count("*").alias("total"),
        F.count("id").alias("non_null_ids"),
        F.countDistinct("id").alias("unique_ids")
    ).show()

    # Valeurs manquantes

    transactions.agg(*[
        missing_count(c).alias(c)
        for c in transactions.columns
    ]).show(vertical=True)

    # Conversion des types

    transactions_typed = (
        transactions
        .withColumn(
            "event_ts",
            F.to_timestamp("date", "yyyy-MM-dd HH:mm:ss")
        )
        .withColumn(
            "amount_decimal",
            F.regexp_replace("amount", r"[$,]", "")
            .cast("decimal(18,2)")
        )
    )

    # Analyse des dates et montants

    transactions_typed.agg(
        F.count(
            F.when(F.col("event_ts").isNull(), 1)
        ).alias("invalid_dates"),

        F.count(
            F.when(F.col("amount_decimal").isNull(), 1)
        ).alias("invalid_amounts"),

        F.count(
            F.when(F.col("amount_decimal") < 0, 1)
        ).alias("negative_amounts"),

        F.count(
            F.when(F.col("amount_decimal") == 0, 1)
        ).alias("zero_amounts"),

        F.min("amount_decimal").alias("min_amount"),
        F.max("amount_decimal").alias("max_amount"),
        F.avg("amount_decimal").alias("avg_amount"),

        F.min("event_ts").alias("min_date"),
        F.max("event_ts").alias("max_date")

    ).show(vertical=True)


# ==========================================================
# 4. Exploration des labels
# ==========================================================

def explore_labels(spark: SparkSession):

    print("\n========== LABELS ==========")

    labels = read_csv(
        spark,
        LABELS_PATH,
        LABELS_SCHEMA
    )

    labels.printSchema()

    labels.agg(
        F.count("*").alias("total"),

        F.countDistinct("transaction_id").alias("unique_ids"),

        missing_count("transaction_id").alias("missing_ids"),

        F.count(
            F.when(
                F.col("is_fraud").isNull()
                | (~F.col("is_fraud").isin(0, 1)),
                1
            )
        ).alias("invalid_labels")

    ).show()

    # Distribution des classes

    labels.groupBy("is_fraud").count().show()


# ==========================================================
# 5. Exploration des cartes
# ==========================================================

def explore_cards(spark: SparkSession):

    cards = read_csv(
        spark,
        CARDS_PATH,
        CARDS_SCHEMA
    ).drop("card_number", "cvv")

    # Qualité du référentiel

    explore_reference(cards, "CARDS")

    # Distribution des marques et types de cartes

    cards.groupBy(
        "card_brand", "card_type"
    ).count().show(truncate=False)


# ==========================================================
# 6. Exploration des clients
# ==========================================================

def explore_users(spark: SparkSession):

    users = read_csv(
        spark,
        USERS_PATH,
        USERS_SCHEMA
    ).drop("address", "latitude", "longitude")

    # Qualité du référentiel

    explore_reference(users, "USERS")

    # Statistiques descriptives

    users.select(
        F.col("current_age").cast("int").alias("age"),
        F.col("credit_score").cast("int").alias("credit_score")
    ).summary().show()


# ==========================================================
# 7. Exploration des codes MCC (prochaine étape)
# ==========================================================

def explore_mcc(spark: SparkSession):

    print("\n========== MCC CODES ==========")

    mcc = read_mcc(spark)

    mcc.printSchema()

    mcc.show(5, truncate=False)

    mcc.agg(
        F.count("*").alias("total"),
        F.countDistinct("mcc").alias("unique_codes"),
        missing_count("mcc").alias("missing_codes"),
        missing_count("description").alias("missing_descriptions")
    ).show(vertical=True)


# ==========================================================
# 8. Intégrité référentielle (prochaine étape)
# ==========================================================

def check_relationships(spark: SparkSession):

    print("\n========== INTEGRITE REFERENTIELLE ==========")

    # Lecture des colonnes nécessaires uniquement
    transactions = read_csv(
        spark, TRANSACTIONS_PATH, TRANSACTIONS_SCHEMA
    ).select("id", "client_id", "card_id", "mcc", "date")

    cards = read_csv(
        spark, CARDS_PATH, CARDS_SCHEMA
    ).select(
        F.col("id").alias("ref_card_id"),
        F.col("client_id").alias("card_owner_id")
    )

    users = read_csv(
        spark, USERS_PATH, USERS_SCHEMA
    ).select(
        F.col("id").alias("ref_user_id")
    )

    mcc = read_mcc(spark).select(
        F.col("mcc").alias("ref_mcc")
    )

    labels = read_csv(
        spark, LABELS_PATH, LABELS_SCHEMA
    )

    # 1. Jointures avec les petits référentiels

    enriched = (
        transactions

        .join(
            F.broadcast(cards),
            F.col("card_id") == F.col("ref_card_id"),
            "left"
        )

        .join(
            F.broadcast(users),
            F.col("client_id") == F.col("ref_user_id"),
            "left"
        )

        .join(
            F.broadcast(mcc),
            F.col("mcc") == F.col("ref_mcc"),
            "left"
        )
    )

    # 2. Vérification des correspondances

    enriched.agg(

        F.count("*").alias("total_transactions"),

        F.count(
            F.when(F.col("ref_card_id").isNull(), 1)
        ).alias("missing_cards"),

        F.count(
            F.when(F.col("ref_user_id").isNull(), 1)
        ).alias("missing_users"),

        F.count(
            F.when(F.col("ref_mcc").isNull(), 1)
        ).alias("missing_mcc"),

        F.count(
            F.when(
                F.col("ref_card_id").isNotNull()
                & (F.col("client_id") != F.col("card_owner_id")),
                1
            )
        ).alias("card_owner_mismatches")

    ).show(vertical=True)

    # 3. Vérification des propriétaires des cartes

    orphan_cards = cards.join(
        F.broadcast(users),
        cards.card_owner_id == users.ref_user_id,
        "left_anti"
    )

    print("Cartes sans client :", orphan_cards.count())

    # 4. Vérification des labels sans transaction

    orphan_labels = labels.join(
        transactions.select("id"),
        labels.transaction_id == transactions.id,
        "left_anti"
    )

    print("Labels sans transaction :", orphan_labels.count())

    # 5. Distribution annuelle des labels

    labeled = transactions.join(
        labels,
        transactions.id == labels.transaction_id,
        "left"
    )

    labeled = labeled.withColumn(
        "year",
        F.substring("date", 1, 4).cast("int")
    )

    labeled.groupBy("year").agg(

        F.count("*").alias("transactions"),

        F.count("is_fraud").alias("labeled"),

        F.count(
            F.when(F.col("is_fraud").isNull(), 1)
        ).alias("unlabeled"),

        F.count(
            F.when(F.col("is_fraud") == 1, 1)
        ).alias("fraud"),

        F.count(
            F.when(F.col("is_fraud") == 0, 1)
        ).alias("non_fraud")

    ).orderBy("year").show()


# ==========================================================
# 9. Analyses disponibles
# ==========================================================

ANALYSES = {
    "transactions": explore_transactions,
    "labels": explore_labels,
    "cards": explore_cards,
    "users": explore_users,
    "mcc": explore_mcc,
    "relationships": check_relationships,
}


# ==========================================================
# 10. Arguments du script
# ==========================================================

def parse_args():

    parser = argparse.ArgumentParser(description=__doc__)

    parser.add_argument(
        "--dataset",
        choices=["all", *ANALYSES.keys()],
        required=True,
        help="Dataset à explorer."
    )

    return parser.parse_args()


# ==========================================================
# 11. Fonction principale
# ==========================================================

def main():

    args = parse_args()

    spark = (
        SparkSession.builder
        .appName(f"FraudAnalytics-EDA-{args.dataset}")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        if args.dataset == "all":

            for analysis in ANALYSES.values():
                analysis(spark)

        else:

            ANALYSES[args.dataset](spark)

    finally:

        spark.stop()


if __name__ == "__main__":
    main()