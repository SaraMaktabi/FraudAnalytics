"""Évaluation finale du modèle sélectionné sur les transactions 2019."""

from __future__ import annotations

import json
import sys
import time
import argparse

sys.path.insert(0, "/opt/project")

import mlflow
from delta.tables import DeltaTable
from pyspark import StorageLevel
from pyspark.ml.pipeline import PipelineModel
from pyspark.sql import SparkSession

from machine_learning.features.build_features import FEATURE_COLUMNS
from machine_learning.training.evaluate import evaluate_predictions
from machine_learning.training.prepare_data import (
    FEATURES_PATH,
    cast_numeric_features,
    temporal_split,
)


TRACKING_URI = "http://mlflow:5000"
EXPERIMENT_NAME = "FraudAnalytics-FraudDetection-v2"
EXPECTED_TOTAL = 777339
EXPECTED_FRAUD = 1360
EXPECTED_NON_FRAUD = 775979


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--selection-run-id", required=True)
    parser.add_argument("--features-path", default=FEATURES_PATH)
    parser.add_argument("--delta-version", type=int, required=True)
    parser.add_argument("--experiment-name", default=EXPERIMENT_NAME)
    parser.add_argument("--run-name", default="final_evaluation_2019")
    parser.add_argument("--correlation-id", default=None)
    args = parser.parse_args()

    started = time.monotonic()
    print("FINAL_EVALUATION_STARTED", flush=True)

    spark = (
        SparkSession.builder
        .appName("FraudAnalytics-FinalEvaluation-2019")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        mlflow.set_tracking_uri(TRACKING_URI)
        client = mlflow.MlflowClient(TRACKING_URI)
        experiment = client.get_experiment_by_name(args.experiment_name)
        if experiment is None:
            raise RuntimeError(f"Experiment not found: {EXPERIMENT_NAME}")

        selection = client.get_run(args.selection_run_id)
        selection_params = selection.data.params
        selected_model = selection_params.get("selected_model")
        if selected_model not in {"logistic_regression", "random_forest"}:
            raise RuntimeError("Selection run has an unsupported model")
        if selection_params.get("features_path", args.features_path) != args.features_path:
            raise RuntimeError("Selection features path mismatch")
        if selection_params.get("delta_version") != str(args.delta_version):
            raise RuntimeError("Selection Delta version mismatch")

        source_run_id = selection_params.get(f"{selected_model}_run_id")
        threshold = float(selection_params.get("selected_threshold", "0.5"))
        if not 0.0 < threshold < 1.0:
            raise RuntimeError("Selection threshold is outside (0, 1)")
        source_run = client.get_run(source_run_id)
        model_uri = source_run.data.params.get("model_uri")
        if not model_uri:
            raise RuntimeError("Missing model_uri in source run")
        selected_uri = selection_params.get("selected_model_uri")
        if selected_uri and selected_uri != model_uri:
            raise RuntimeError("Selection model_uri differs from source model_uri")

        model = PipelineModel.load(model_uri)
        print(f"MODEL_LOADED model_uri={model_uri}", flush=True)

        current_version = (
            DeltaTable.forPath(spark, args.features_path)
            .history(1)
            .select("version")
            .first()["version"]
        )
        if current_version != 0:
            raise RuntimeError(f"Unexpected current Delta version: {current_version}")

        features = (
            spark.read.format("delta")
            .option("versionAsOf", args.delta_version)
            .load(args.features_path)
        )
        _, _, test = temporal_split(features)
        test = cast_numeric_features(test).select(
            *FEATURE_COLUMNS,
            "is_fraud",
        )

        evaluation_started = time.monotonic()
        print("PREDICTION_STARTED", flush=True)
        predictions = (
            model.transform(test)
            .select("is_fraud", "probability")
            .persist(StorageLevel.DISK_ONLY)
        )
        metrics = evaluate_predictions(predictions, threshold=threshold)
        predictions.unpersist()

        total = metrics["evaluated_transactions"]
        fraud = metrics["tp"] + metrics["fn"]
        non_fraud = metrics["tn"] + metrics["fp"]
        if (total, fraud, non_fraud) != (
            EXPECTED_TOTAL,
            EXPECTED_FRAUD,
            EXPECTED_NON_FRAUD,
        ):
            raise RuntimeError(
                f"Unexpected test counts: total={total}, fraud={fraud}, "
                f"non_fraud={non_fraud}"
            )

        evaluation_duration = time.monotonic() - evaluation_started
        confusion = {
            key: metrics[key]
            for key in ("tp", "tn", "fp", "fn")
        }
        with mlflow.start_run(
            experiment_id=experiment.experiment_id,
            run_name=args.run_name,
        ) as run:
            if args.correlation_id:
                mlflow.set_tag("fraudanalytics.correlation_id", args.correlation_id)
            print(f"MLFLOW_RUN_STARTED run_id={run.info.run_id}", flush=True)
            mlflow.log_params({
                "source_model_run_id": source_run_id,
                "selection_run_id": args.selection_run_id,
                "model_uri": model_uri,
                "delta_version": args.delta_version,
                "threshold": threshold,
                "test_period": "2019",
            })
            mlflow.log_metrics({
                f"test_{key}": float(value)
                for key, value in metrics.items()
            })
            mlflow.log_metric("evaluation_duration_seconds", evaluation_duration)
            mlflow.log_dict(confusion, "test_confusion_matrix.json")

            print("PREDICTION_FINISHED", flush=True)
            print(json.dumps(metrics), flush=True)
            print(f"FINAL_EVALUATION_DURATION {evaluation_duration:.2f}s", flush=True)
            print(f"FINAL_EVALUATION_RUN_ID {run.info.run_id}", flush=True)

        print(f"TOTAL_DURATION {time.monotonic() - started:.2f}s", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
