"""Construction des features comportementales Gold pour le Machine Learning."""

from __future__ import annotations

import sys
import time
import argparse

sys.path.insert(0, "/opt/project")

from pyspark.sql import DataFrame, SparkSession, Window, functions as F


FACT_PATH = "s3a://gold/fact_transactions"
FEATURES_PATH = "s3a://gold/ml_features"

FEATURE_COLUMNS = [
    "amount_feature", "amount_abs", "transaction_hour",
    "transaction_day_of_week", "is_weekend", "is_night",
    "client_txn_count_before", "client_amount_sum_before",
    "client_avg_amount_before", "client_txn_count_24h", "card_txn_count_24h",
    "merchant_txn_count_before", "merchant_amount_sum_before",
    "merchant_avg_amount_before", "mcc_txn_count_24h", "errors_present",
]


def _history_window(partition_columns: list[str], start: int, end: int) -> Window:
    return Window.partitionBy(*partition_columns).orderBy("_event_ts").rangeBetween(start, end)


def build_features(fact: DataFrame) -> DataFrame:
    """Ajoute 16 features sans utiliser le label de fraude dans les calculs."""
    required = {
        "transaction_id", "transaction_date", "client_id", "card_id",
        "merchant_id", "mcc", "amount", "year", "errors", "is_fraud",
    }
    missing = required.difference(fact.columns)
    if missing:
        raise ValueError(f"Colonnes Gold manquantes: {sorted(missing)}")

    result = fact.withColumn("_event_ts", F.col("transaction_date").cast("long"))
    client_before = _history_window(["client_id"], Window.unboundedPreceding, -1)
    client_24h = _history_window(["client_id"], -86400, -1)
    card_24h = _history_window(["card_id"], -86400, -1)
    merchant_before = _history_window(["merchant_id"], Window.unboundedPreceding, -1)
    mcc_24h = _history_window(["mcc"], -86400, -1)
    amount = F.col("amount").cast("decimal(18,2)")

    result = (
        result
        .withColumn("amount_feature", amount)
        .withColumn("amount_abs", F.abs(amount).cast("decimal(18,2)"))
        .withColumn("transaction_hour", F.hour("transaction_date").cast("int"))
        .withColumn("transaction_day_of_week", (F.dayofweek("transaction_date") - 1).cast("int"))
        .withColumn("is_weekend", F.dayofweek("transaction_date").isin([1, 7]).cast("int"))
        .withColumn(
            "is_night",
            ((F.hour("transaction_date") < 6) | (F.hour("transaction_date") >= 22)).cast("int"),
        )
        .withColumn("client_txn_count_before", F.count(F.lit(1)).over(client_before).cast("long"))
        .withColumn(
            "client_amount_sum_before",
            F.coalesce(F.sum(amount).over(client_before), F.lit(0).cast("decimal(18,2)")),
        )
        .withColumn(
            "client_avg_amount_before",
            F.coalesce(F.avg(amount).over(client_before), F.lit(0).cast("decimal(18,2)")),
        )
        .withColumn("client_txn_count_24h", F.count(F.lit(1)).over(client_24h).cast("long"))
        .withColumn("card_txn_count_24h", F.count(F.lit(1)).over(card_24h).cast("long"))
        .withColumn("merchant_txn_count_before", F.count(F.lit(1)).over(merchant_before).cast("long"))
        .withColumn(
            "merchant_amount_sum_before",
            F.coalesce(F.sum(amount).over(merchant_before), F.lit(0).cast("decimal(18,2)")),
        )
        .withColumn(
            "merchant_avg_amount_before",
            F.coalesce(F.avg(amount).over(merchant_before), F.lit(0).cast("decimal(18,2)")),
        )
        .withColumn("mcc_txn_count_24h", F.count(F.lit(1)).over(mcc_24h).cast("long"))
        .withColumn(
            "errors_present",
            F.when(F.trim(F.coalesce(F.col("errors"), F.lit(""))) != "", 1).otherwise(0).cast("int"),
        )
    )
    return result.drop("_event_ts").select(
        "transaction_id", "transaction_date", "client_id", "card_id", "year", "is_fraud",
        *FEATURE_COLUMNS,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-path", default=FACT_PATH)
    parser.add_argument("--source-delta-version", type=int, default=None)
    parser.add_argument("--destination", "--features-path", dest="destination", default=FEATURES_PATH)
    parser.add_argument("--reuse-existing", action="store_true")
    args = parser.parse_args()

    start = time.monotonic()
    spark = SparkSession.builder.appName("FraudAnalytics-ML-Features").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        if args.reuse_existing:
            existing = spark.read.format("delta").load(args.destination)
            missing = sorted(set(FEATURE_COLUMNS) - set(existing.columns))
            if missing:
                raise RuntimeError(f"Features existantes incompatibles: {missing}")
            print(f"Features réutilisées : {args.destination}", flush=True)
            print(f"Lignes : {existing.count()}", flush=True)
            return

        source_reader = spark.read.format("delta")
        if args.source_delta_version is not None:
            source_reader = source_reader.option("versionAsOf", args.source_delta_version)
        fact = source_reader.load(args.source_path)
        features = build_features(fact)
        features.write.format("delta").mode("errorifexists").partitionBy("year").save(args.destination)
        print(f"Features écrites : {args.destination}", flush=True)
        print(f"Lignes : {features.count()}", flush=True)
        print(f"Durée totale : {time.monotonic() - start:.2f} s", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
