"""Publie les agrégats Gold dans PostgreSQL BI par staging puis promotion atomique."""

from __future__ import annotations

import argparse
import os
import time
from pathlib import Path

import mlflow
import psycopg2
from psycopg2 import sql
from pyspark.sql import SparkSession, functions as F, types as T


GOLD = "s3a://gold"
JDBC_DRIVER = "org.postgresql.Driver"
DEFAULT_FINAL_RUN_ID = "162368e297954e06aca40d746c04a158"


def _db_config() -> tuple[str, dict[str, str]]:
    database = os.getenv("BI_DB_NAME", "fraudanalytics_bi")
    props = {
        "user": os.environ["BI_PUBLISH_USER"],
        "password": os.environ["BI_PUBLISH_PASSWORD"],
        "driver": JDBC_DRIVER,
    }
    url = (
        f"jdbc:postgresql://{os.getenv('BI_DB_HOST', 'postgres')}"
        f":{os.getenv('BI_DB_PORT', '5432')}/{database}"
    )
    return url, props


def _read_alerts(spark: SparkSession):
    predictions = spark.read.format("delta").load(f"{GOLD}/fraud_predictions")
    status = (
        F.when(F.col("is_fraud") == 1, F.lit("fraud_confirmed"))
        .when(F.col("is_fraud") == 0, F.lit("non_fraud_confirmed"))
        .otherwise(F.lit("label_unknown"))
    )
    return (
        predictions.withColumn("label_status", status)
        .groupBy("year", "prediction_context", "label_status")
        .agg(
            F.count("transaction_id").alias("transaction_count"),
            F.sum(F.when(F.col("predicted_fraud") == 1, 1).otherwise(0)).alias("alert_count"),
            F.sum(F.when(F.col("predicted_fraud") == 0, 1).otherwise(0)).alias("non_alert_count"),
        )
    )


def _model_performance(spark: SparkSession, run_id: str):
    client = mlflow.MlflowClient(os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000"))
    run = client.get_run(run_id)
    params = run.data.params
    metrics = run.data.metrics
    source_run_id = params.get("source_model_run_id")
    source = client.get_run(source_run_id) if source_run_id else None
    model_name = source.data.params.get("model_type") if source else params.get("model_name", "unknown")

    def metric(*names: str):
        for name in names:
            if name in metrics:
                return float(metrics[name])
        return None

    row = {
        "final_run_id": run_id,
        "source_model_run_id": source_run_id,
        "model_name": model_name,
        "model_uri": source.data.params.get("model_uri") if source else params.get("model_uri"),
        "threshold": float(params["threshold"]) if params.get("threshold") else None,
        "test_period": params.get("test_period", "2019"),
        "delta_version": int(params["delta_version"]) if params.get("delta_version") else None,
        "roc_auc": metric("test_roc_auc", "test_roc_auc_score"),
        "pr_auc": metric("test_pr_auc", "test_pr_auc_score"),
        "precision": metric("test_precision"),
        "recall": metric("test_recall"),
        "f1": metric("test_f1"),
        "accuracy": metric("test_accuracy"),
        "false_positive_rate": metric("test_false_positive_rate", "test_fpr"),
        "tp": metric("test_tp"),
        "tn": metric("test_tn"),
        "fp": metric("test_fp"),
        "fn": metric("test_fn"),
    }
    schema = T.StructType([
        T.StructField(name, T.DoubleType() if name not in {"final_run_id", "source_model_run_id", "model_name", "model_uri", "test_period"} else T.StringType(), True)
        for name in row
    ])
    # Les identifiants et la période restent textuels ; les métriques sont numériques.
    values = [str(v) if name in {"final_run_id", "source_model_run_id", "model_name", "model_uri", "test_period"} and v is not None else v for name, v in row.items()]
    return spark.createDataFrame([tuple(values)], schema=schema)


def _promote(connection, table_names: list[str], views_sql: str) -> None:
    with connection.cursor() as cursor:
        cursor.execute("SELECT pg_advisory_xact_lock(hashtext('fraudanalytics_bi_publish'))")
        for table in table_names:
            staging = f"{table}__staging"
            old = f"{table}__previous"
            cursor.execute(f'DROP TABLE IF EXISTS "{old}"')
            cursor.execute(f'ALTER TABLE IF EXISTS "{table}" RENAME TO "{old}"')
            cursor.execute(f'ALTER TABLE "{staging}" RENAME TO "{table}"')
            cursor.execute(f'DROP TABLE IF EXISTS "{old}"')
        cursor.execute(views_sql)
        cursor.execute(sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA public TO {}") .format(
            sql.Identifier(os.environ["BI_READ_USER"])))
    connection.commit()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--final-run-id", default=DEFAULT_FINAL_RUN_ID)
    parser.add_argument("--views-sql", default=str(Path(__file__).with_name("views.sql")))
    args = parser.parse_args()
    started = time.monotonic()
    spark = SparkSession.builder.appName("FraudAnalytics-BI-Publish").getOrCreate()
    try:
        url, properties = _db_config()
        tables = {
            "bi_cube_fraud": spark.read.format("delta").load(f"{GOLD}/cube_fraud"),
            "bi_dim_mcc": spark.read.format("delta").load(f"{GOLD}/dim_mcc"),
            "bi_ml_alerts": _read_alerts(spark),
            "bi_model_performance": _model_performance(spark, args.final_run_id),
        }
        for name, dataframe in tables.items():
            dataframe.write.jdbc(
                url=url,
                table=f'public."{name}__staging"',
                mode="overwrite",
                properties=properties,
            )
            print(f"STAGED table={name}", flush=True)

        with psycopg2.connect(
            host=os.getenv("BI_DB_HOST", "postgres"),
            port=int(os.getenv("BI_DB_PORT", "5432")),
            dbname=os.getenv("BI_DB_NAME", "fraudanalytics_bi"),
            user=os.environ["BI_PUBLISH_USER"],
            password=os.environ["BI_PUBLISH_PASSWORD"],
            connect_timeout=10,
        ) as connection:
            _promote(connection, list(tables), Path(args.views_sql).read_text(encoding="utf-8"))
        print(f"BI_PUBLICATION_PASS duration={time.monotonic() - started:.2f}s", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
