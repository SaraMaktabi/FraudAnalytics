"""Validation légère et en lecture seule de la phase Machine Learning."""

from __future__ import annotations

import os
import sys
import time

sys.path.insert(0, "/opt/project")

import boto3
import mlflow
from delta.tables import DeltaTable
from pyspark.sql import SparkSession, functions as F

from machine_learning.features.build_features import FEATURE_COLUMNS


FEATURES_PATH = "s3a://gold/ml_features"
PREDICTIONS_PATH = "s3a://gold/fraud_predictions"
EXPERIMENT_NAME = "FraudAnalytics-FraudDetection-v2"
EXPECTED_FEATURE_ROWS = 6_734_248
EXPECTED_PREDICTION_ROWS = 6_734_248
EXPECTED_LABELED = 4_512_208
EXPECTED_UNLABELED = 2_222_040
EXPECTED_ALERTS = 221_771

RUNS = {
    "logistic_regression": "eb91b26990e642ac816da4505fe2b617",
    "random_forest": "36384c74569548959dbaa88842f4fc4b",
    "selection": "7295d698bf8e4e0dbb10ca5620c1a0ff",
    "final_evaluation": "162368e297954e06aca40d746c04a158",
}


def _partition_columns(spark: SparkSession, path: str) -> list[str]:
    detail = DeltaTable.forPath(spark, path).detail().first()
    return list(detail["partitionColumns"] or [])


def _validate_delta_tables(spark: SparkSession) -> dict[str, object]:
    print("DELTA_VALIDATION_STARTED", flush=True)
    feature_table = DeltaTable.forPath(spark, FEATURES_PATH)
    prediction_table = DeltaTable.forPath(spark, PREDICTIONS_PATH)
    features = spark.read.format("delta").load(FEATURES_PATH)
    predictions = spark.read.format("delta").load(PREDICTIONS_PATH)

    missing_features = sorted(set(FEATURE_COLUMNS) - set(features.columns))
    if missing_features or len(set(FEATURE_COLUMNS)) != 16:
        raise RuntimeError(f"Invalid feature schema: missing={missing_features}")

    invalid_score = (
        F.col("fraud_score").isNull()
        | F.isnan(F.col("fraud_score"))
        | (F.col("fraud_score") < F.lit(0.0))
        | (F.col("fraud_score") > F.lit(1.0))
        | (F.col("fraud_score") == F.lit(float("inf")))
        | (F.col("fraud_score") == F.lit(float("-inf")))
    )
    expected_prediction = F.when(F.col("fraud_score") >= F.lit(0.70), 1).otherwise(0)
    invalid_metadata = (
        F.col("model_name").isNull()
        | F.col("model_run_id").isNull()
        | F.col("selection_run_id").isNull()
        | F.col("features_delta_version").isNull()
        | F.col("prediction_context").isNull()
        | F.col("threshold").isNull()
    )

    # Une seule agrégation pour les contrôles de la table de prédictions.
    summary = predictions.agg(
        F.count("*").alias("rows"),
        F.countDistinct("transaction_id").alias("distinct_ids"),
        F.sum(F.when(F.col("is_fraud").isNotNull(), 1).otherwise(0)).alias("labeled"),
        F.sum(F.when(F.col("is_fraud").isNull(), 1).otherwise(0)).alias("unlabeled"),
        F.sum(F.when(F.col("predicted_fraud") == 1, 1).otherwise(0)).alias("alerts"),
        F.sum(F.when(invalid_score, 1).otherwise(0)).alias("invalid_scores"),
        F.sum(F.when(~F.col("predicted_fraud").isin([0, 1]), 1).otherwise(0)).alias("invalid_predictions"),
        F.sum(F.when(F.col("predicted_fraud") != expected_prediction, 1).otherwise(0)).alias("threshold_mismatches"),
        F.sum(F.when(invalid_metadata, 1).otherwise(0)).alias("invalid_metadata"),
        F.sum(F.when((F.col("year") == 2019) & (F.col("is_fraud") == 1) & (F.col("predicted_fraud") == 1), 1).otherwise(0)).alias("tp_2019"),
        F.sum(F.when((F.col("year") == 2019) & (F.col("is_fraud") == 0) & (F.col("predicted_fraud") == 0), 1).otherwise(0)).alias("tn_2019"),
        F.sum(F.when((F.col("year") == 2019) & (F.col("is_fraud") == 0) & (F.col("predicted_fraud") == 1), 1).otherwise(0)).alias("fp_2019"),
        F.sum(F.when((F.col("year") == 2019) & (F.col("is_fraud") == 1) & (F.col("predicted_fraud") == 0), 1).otherwise(0)).alias("fn_2019"),
    ).first().asDict()

    expected = {
        "rows": EXPECTED_PREDICTION_ROWS,
        "distinct_ids": EXPECTED_PREDICTION_ROWS,
        "labeled": EXPECTED_LABELED,
        "unlabeled": EXPECTED_UNLABELED,
        "alerts": EXPECTED_ALERTS,
        "invalid_scores": 0,
        "invalid_predictions": 0,
        "threshold_mismatches": 0,
        "invalid_metadata": 0,
        "tp_2019": 65,
        "tn_2019": 772542,
        "fp_2019": 3437,
        "fn_2019": 1295,
    }
    for key, value in expected.items():
        if int(summary[key] or 0) != value:
            raise RuntimeError(f"Prediction validation failed for {key}: {summary[key]}")

    feature_rows = features.count()
    if feature_rows != EXPECTED_FEATURE_ROWS:
        raise RuntimeError(f"Unexpected feature rows: {feature_rows}")

    feature_partitions = _partition_columns(spark, FEATURES_PATH)
    prediction_partitions = _partition_columns(spark, PREDICTIONS_PATH)
    if prediction_partitions != ["year"]:
        raise RuntimeError(f"Unexpected prediction partitions: {prediction_partitions}")

    print(f"FEATURES rows={feature_rows} feature_count={len(FEATURE_COLUMNS)} readable=true partitions={feature_partitions}", flush=True)
    print(f"PREDICTIONS {summary} partitions={prediction_partitions}", flush=True)
    print(f"DELTA_VERSIONS features={feature_table.history(1).first()['version']} predictions={prediction_table.history(1).first()['version']}", flush=True)
    print("DELTA_VALIDATION_FINISHED", flush=True)
    return summary


def _validate_mlflow_and_models() -> None:
    print("MLFLOW_VALIDATION_STARTED", flush=True)
    tracking_uri = os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000")
    client = mlflow.MlflowClient(tracking_uri)
    experiment = client.get_experiment_by_name(EXPERIMENT_NAME)
    if experiment is None:
        raise RuntimeError(f"MLflow experiment not found: {EXPERIMENT_NAME}")

    run_data = {}
    for name, run_id in RUNS.items():
        run = client.get_run(run_id)
        if run.info.status != "FINISHED":
            raise RuntimeError(f"MLflow run {name} is not FINISHED: {run.info.status}")
        params = run.data.params
        metrics = run.data.metrics
        run_data[name] = (params, metrics)
        print(
            f"MLFLOW_RUN name={name} status={run.info.status} "
            f"params={len(params)} metrics={len(metrics)} "
            f"model_uri_present={bool(params.get('model_uri'))}",
            flush=True,
        )

    if run_data["logistic_regression"][0].get("model_type") != "logistic_regression":
        raise RuntimeError("Unexpected Logistic Regression run parameters")
    if run_data["random_forest"][0].get("model_type") != "random_forest":
        raise RuntimeError("Unexpected Random Forest run parameters")

    selection = run_data["selection"][0]
    if selection.get("selected_model") != "random_forest":
        raise RuntimeError("Selection run does not select random_forest")
    if selection.get("random_forest_run_id") != RUNS["random_forest"]:
        raise RuntimeError("Selection source run mismatch")
    if selection.get("selected_threshold") != "0.7":
        raise RuntimeError("Selection threshold mismatch")
    if selection.get("delta_version") != "0":
        raise RuntimeError("Selection Delta version mismatch")

    final_params, final_metrics = run_data["final_evaluation"]
    if final_params.get("source_model_run_id") != RUNS["random_forest"]:
        raise RuntimeError("Final evaluation source run mismatch")
    if final_params.get("selection_run_id") != RUNS["selection"]:
        raise RuntimeError("Final evaluation selection run mismatch")
    if final_params.get("threshold") != "0.7" or final_params.get("delta_version") != "0":
        raise RuntimeError("Final evaluation configuration mismatch")
    for key, value in {"test_tp": 65.0, "test_tn": 772542.0, "test_fp": 3437.0, "test_fn": 1295.0}.items():
        if final_metrics.get(key) != value:
            raise RuntimeError(f"Final metric mismatch: {key}={final_metrics.get(key)}")

    s3 = boto3.client(
        "s3",
        endpoint_url=os.getenv("AWS_ENDPOINT_URL", "http://minio:9000"),
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
        region_name="us-east-1",
    )
    for name in ("logistic_regression", "random_forest"):
        uri = run_data[name][0].get("model_uri", "")
        if not uri.startswith("s3a://"):
            raise RuntimeError(f"Unexpected native model URI for {name}")
        bucket, prefix = uri[6:].split("/", 1)
        objects = s3.list_objects_v2(Bucket=bucket, Prefix=prefix.rstrip("/") + "/").get("Contents", [])
        if not objects:
            raise RuntimeError(f"Native model not found in MinIO for {name}")
        print(f"MODEL_STORAGE name={name} objects={len(objects)} present=true", flush=True)
    print("MLFLOW_VALIDATION_FINISHED", flush=True)


def main() -> None:
    started = time.monotonic()
    print("ML_VALIDATION_STARTED", flush=True)
    spark = SparkSession.builder.appName("FraudAnalytics-ML-Validation").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        _validate_mlflow_and_models()
        _validate_delta_tables(spark)
        print(f"ML_VALIDATION_DURATION {time.monotonic() - started:.2f}s", flush=True)
        print("ML_VALIDATION_PASS", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
