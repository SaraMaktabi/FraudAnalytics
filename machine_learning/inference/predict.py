"""Inférence FraudAnalytics sur toutes les transactions ML features."""

from __future__ import annotations

import sys
import time
import argparse

sys.path.insert(0, "/opt/project")

import mlflow
from delta.tables import DeltaTable
from pyspark.ml.functions import vector_to_array
from pyspark.ml.pipeline import PipelineModel
from pyspark.sql import SparkSession, functions as F

from machine_learning.features.build_features import FEATURE_COLUMNS
from machine_learning.training.prepare_data import FEATURES_PATH, cast_numeric_features


EXPERIMENT_NAME = "FraudAnalytics-FraudDetection-v2"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--selection-run-id", required=True)
    parser.add_argument("--features-path", default=FEATURES_PATH)
    parser.add_argument("--delta-version", type=int, required=True)
    parser.add_argument("--destination", required=True)
    parser.add_argument("--experiment-name", default=EXPERIMENT_NAME)
    args = parser.parse_args()

    started = time.monotonic()
    print("INFERENCE_STARTED", flush=True)
    spark = (
        SparkSession.builder
        .appName("FraudAnalytics-Inference")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        if DeltaTable.isDeltaTable(spark, args.destination):
            raise RuntimeError(f"Prediction table already exists: {args.destination}")

        client = mlflow.MlflowClient("http://mlflow:5000")
        experiment = client.get_experiment_by_name(args.experiment_name)
        if experiment is None:
            raise RuntimeError(f"Experiment not found: {EXPERIMENT_NAME}")
        selection = client.get_run(args.selection_run_id)
        params = selection.data.params
        model_name = params.get("selected_model")
        if model_name not in {"logistic_regression", "random_forest"}:
            raise RuntimeError("Unsupported selected model")
        source_run_id = params.get(f"{model_name}_run_id")
        threshold = float(params.get("selected_threshold", "0.5"))
        if not source_run_id or not 0.0 < threshold < 1.0:
            raise RuntimeError("Invalid selection references")
        if params.get("features_path", args.features_path) != args.features_path:
            raise RuntimeError("Selection features path mismatch")
        if params.get("delta_version") != str(args.delta_version):
            raise RuntimeError("Selection Delta version mismatch")

        source = client.get_run(source_run_id)
        model_uri = source.data.params.get("model_uri")
        if not model_uri:
            raise RuntimeError("Missing source model_uri")
        model = PipelineModel.load(model_uri)
        print(f"MODEL_LOADED model_uri={model_uri}", flush=True)

        features = (
            spark.read.format("delta")
            .option("versionAsOf", args.delta_version)
            .load(args.features_path)
        )
        features = cast_numeric_features(features).select(
            "transaction_id",
            "transaction_date",
            "year",
            "is_fraud",
            *FEATURE_COLUMNS,
        )

        print("PREDICTION_STARTED", flush=True)
        predictions = model.transform(features).select(
            "transaction_id",
            "transaction_date",
            "year",
            "is_fraud",
            "probability",
        )
        predictions = (
            predictions
            .withColumn(
                "fraud_score",
                vector_to_array(F.col("probability"))[1].cast("double"),
            )
            .withColumn(
                "predicted_fraud",
                (F.col("fraud_score") >= F.lit(threshold)).cast("int"),
            )
            .withColumn("threshold", F.lit(threshold).cast("double"))
            .withColumn("model_name", F.lit(model_name))
            .withColumn("model_run_id", F.lit(source_run_id))
            .withColumn("selection_run_id", F.lit(args.selection_run_id))
            .withColumn("features_delta_version", F.lit(args.delta_version).cast("long"))
            .withColumn(
                "prediction_context",
                F.when(F.col("year").between(2015, 2017), F.lit("train"))
                .when(F.col("year") == 2018, F.lit("validation"))
                .when(F.col("year") == 2019, F.lit("test"))
                .otherwise(F.lit(None).cast("string")),
            )
            .withColumn("_predicted_at", F.current_timestamp())
            .drop("probability")
        )

        print("PREDICTION_FINISHED", flush=True)
        print("VALIDATION_STARTED", flush=True)
        validation_row = predictions.agg(
            F.count("transaction_id").alias("total"),
            F.countDistinct("transaction_id").alias("distinct_ids"),
            F.count(F.when(F.col("is_fraud").isin(0, 1), 1)).alias("labeled"),
            F.count(F.when(F.col("is_fraud").isNull(), 1)).alias("unlabeled"),
            F.count(F.when(
                F.col("fraud_score").isNull()
                | F.isnan("fraud_score")
                | (F.col("fraud_score") < 0)
                | (F.col("fraud_score") > 1),
                1,
            )).alias("invalid_scores"),
            F.count(F.when(~F.col("predicted_fraud").isin(0, 1), 1)).alias("invalid_predictions"),
            F.count(F.when(
                F.col("predicted_fraud")
                != (F.col("fraud_score") >= F.col("threshold")).cast("int"),
                1,
            )).alias("threshold_incoherence"),
            F.count(F.when(
                (F.col("year") == 2019) & (F.col("is_fraud") == 1) & (F.col("predicted_fraud") == 1),
                1,
            )).alias("test_tp"),
            F.count(F.when(
                (F.col("year") == 2019) & (F.col("is_fraud") == 0) & (F.col("predicted_fraud") == 0),
                1,
            )).alias("test_tn"),
            F.count(F.when(
                (F.col("year") == 2019) & (F.col("is_fraud") == 0) & (F.col("predicted_fraud") == 1),
                1,
            )).alias("test_fp"),
            F.count(F.when(
                (F.col("year") == 2019) & (F.col("is_fraud") == 1) & (F.col("predicted_fraud") == 0),
                1,
            )).alias("test_fn"),
        ).first().asDict()

        if validation_row["total"] != 6734248 or validation_row["distinct_ids"] != 6734248:
            raise RuntimeError(f"Unexpected prediction counts: {validation_row}")
        if validation_row["invalid_scores"] or validation_row["invalid_predictions"] or validation_row["threshold_incoherence"]:
            raise RuntimeError(f"Invalid prediction values: {validation_row}")
        if tuple(validation_row[key] for key in ("test_tp", "test_tn", "test_fp", "test_fn")) != (65, 772542, 3437, 1295):
            raise RuntimeError(f"2019 coherence check failed: {validation_row}")

        print("VALIDATION_FINISHED", flush=True)
        predictions.write.format("delta").mode("errorifexists").partitionBy("year").save(args.destination)
        print(f"WRITE_FINISHED path={args.destination}", flush=True)

        alerts = (
            predictions.groupBy(
                "year",
                F.when(F.col("is_fraud").isNull(), F.lit("unlabeled"))
                .otherwise(F.col("is_fraud").cast("string"))
                .alias("label_status"),
            )
            .agg(F.sum("predicted_fraud").alias("alerts"))
            .orderBy("year", "label_status")
            .collect()
        )
        for row in alerts:
            print(f"ALERTS year={row['year']} label_status={row['label_status']} count={row['alerts']}", flush=True)

        print(f"TOTAL_DURATION {time.monotonic() - started:.2f}s", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
