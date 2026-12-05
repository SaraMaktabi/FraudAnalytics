"""Compare les modèles existants et sélectionne un seuil de décision."""

from __future__ import annotations

import json
import sys
import time

sys.path.insert(0, "/opt/project")

import mlflow
from delta.tables import DeltaTable
from pyspark import StorageLevel
from pyspark.ml.functions import vector_to_array
from pyspark.ml.pipeline import PipelineModel
from pyspark.sql import SparkSession, functions as F

from machine_learning.features.build_features import FEATURE_COLUMNS
from machine_learning.training.prepare_data import (
    FEATURES_PATH,
    cast_numeric_features,
    temporal_split,
)


TRACKING_URI = "http://mlflow:5000"
EXPERIMENT_NAME = "FraudAnalytics-FraudDetection-v2"
THRESHOLDS = [round(index / 100, 2) for index in range(5, 100, 5)]


def _metric(tp: int, tn: int, fp: int, fn: int) -> dict:
    total = tp + tn + fp + fn
    alerts = tp + fp
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = (
        2 * precision * recall / (precision + recall)
        if precision + recall
        else 0.0
    )
    false_positive_rate = fp / (fp + tn) if fp + tn else 0.0
    accuracy = (tp + tn) / total if total else 0.0
    return {
        "tp": tp,
        "tn": tn,
        "fp": fp,
        "fn": fn,
        "precision": precision,
        "recall": recall,
        "f1": f1,
        "false_positive_rate": false_positive_rate,
        "accuracy": accuracy,
        "alerts": alerts,
    }


def aggregate_thresholds(scores):
    expressions = []
    for threshold in THRESHOLDS:
        positive = F.col("is_fraud") == F.lit(1.0)
        negative = F.col("is_fraud") == F.lit(0.0)
        predicted = F.col("score") >= F.lit(threshold)
        prefix = f"t_{int(threshold * 100):02d}"
        expressions.extend(
            [
                F.sum(F.when(predicted & positive, 1).otherwise(0)).alias(f"{prefix}_tp"),
                F.sum(F.when(~predicted & negative, 1).otherwise(0)).alias(f"{prefix}_tn"),
                F.sum(F.when(predicted & negative, 1).otherwise(0)).alias(f"{prefix}_fp"),
                F.sum(F.when(~predicted & positive, 1).otherwise(0)).alias(f"{prefix}_fn"),
            ]
        )

    row = scores.agg(*expressions).first()
    results = []
    for threshold in THRESHOLDS:
        prefix = f"t_{int(threshold * 100):02d}"
        counts = tuple(int(row[f"{prefix}_{name}"] or 0) for name in ("tp", "tn", "fp", "fn"))
        results.append({"threshold": threshold, **_metric(*counts)})
    return results


def select_threshold(results):
    return max(
        results,
        key=lambda item: (item["f1"], item["precision"], item["threshold"]),
    )


def main():
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--logistic-run-id", required=True)
    parser.add_argument("--random-forest-run-id", required=True)
    parser.add_argument("--features-path", default=FEATURES_PATH)
    parser.add_argument("--delta-version", type=int, required=True)
    parser.add_argument("--experiment-name", default=EXPERIMENT_NAME)
    parser.add_argument("--run-name", default="model_selection")
    parser.add_argument("--correlation-id", default=None)
    args = parser.parse_args()

    source_runs = {
        "logistic_regression": args.logistic_run_id,
        "random_forest": args.random_forest_run_id,
    }
    started = time.monotonic()
    print("SELECTION_STARTED", flush=True)

    spark = (
        SparkSession.builder
        .appName("FraudAnalytics-ModelSelection")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        mlflow.set_tracking_uri(TRACKING_URI)
        client = mlflow.MlflowClient(TRACKING_URI)
        experiment = client.get_experiment_by_name(args.experiment_name)
        if experiment is None:
            raise RuntimeError(f"Experiment not found: {EXPERIMENT_NAME}")

        version = (
            DeltaTable.forPath(spark, args.features_path)
            .history(1)
            .select("version")
            .first()["version"]
        )
        if version < args.delta_version:
            raise RuntimeError(f"Delta version unavailable: {args.delta_version}")

        features = (
            spark.read.format("delta")
            .option("versionAsOf", args.delta_version)
            .load(args.features_path)
        )
        _, validation, _ = temporal_split(features)
        validation = cast_numeric_features(validation).select(
            *FEATURE_COLUMNS,
            "is_fraud",
        )

        comparisons = {}
        source_metadata = {}

        for model_name, run_id in source_runs.items():
            source_run = client.get_run(run_id)
            if source_run.info.status != "FINISHED":
                raise RuntimeError(f"Source run is not finished: {run_id}")
            source_params = source_run.data.params
            if source_params.get("model_type") != model_name:
                raise RuntimeError(f"Incompatible model type for run {run_id}")
            if source_params.get("features_path") != args.features_path:
                raise RuntimeError(f"Features path mismatch for run {run_id}")
            if source_params.get("delta_version") != str(args.delta_version):
                raise RuntimeError(f"Delta version mismatch for run {run_id}")
            model_uri = source_run.data.params.get("model_uri")
            if not model_uri:
                raise RuntimeError(f"Missing model_uri for run {run_id}")

            model = PipelineModel.load(model_uri)
            scores = (
                model.transform(validation)
                .select(
                    "is_fraud",
                    vector_to_array(F.col("probability"))[1]
                    .cast("double")
                    .alias("score"),
                )
                .persist(StorageLevel.DISK_ONLY)
            )
            print(f"SCORES_READY model={model_name}", flush=True)
            results = aggregate_thresholds(scores)
            scores.unpersist()

            source_metrics = dict(source_run.data.metrics)
            at_050 = next(item for item in results if item["threshold"] == 0.5)
            comparisons[model_name] = {
                "run_id": run_id,
                "model_uri": model_uri,
                "source_metrics": {
                    key: value
                    for key, value in source_metrics.items()
                    if key.startswith("validation_")
                },
                "thresholds": results,
                "best_threshold": select_threshold(results),
                "confusion_at_0_50_matches_source": None,
            }
            source_metadata[model_name] = {
                "run_id": run_id,
                "model_uri": model_uri,
                "pr_auc": source_metrics["validation_pr_auc"],
            }

            print(f"THRESHOLDS_READY model={model_name}", flush=True)
            for item in results:
                print(json.dumps({"model": model_name, **item}), flush=True)

        selected_model = max(
            source_metadata,
            key=lambda name: source_metadata[name]["pr_auc"],
        )
        selected = comparisons[selected_model]
        selected_threshold = selected["best_threshold"]

        selection_payload = {
            "criteria": {
                "model": "highest validation PR-AUC",
                "threshold": "highest F1, then Precision, then threshold",
                "candidate_thresholds": THRESHOLDS,
            },
            "delta_version": args.delta_version,
            "models": comparisons,
            "selected_model": selected_model,
            "selected_model_uri": selected["model_uri"],
            "selected_threshold": selected_threshold["threshold"],
        }

        with mlflow.start_run(
            experiment_id=experiment.experiment_id,
            run_name=args.run_name,
        ) as run:
            if args.correlation_id:
                mlflow.set_tag("fraudanalytics.correlation_id", args.correlation_id)
            mlflow.log_params({
                "logistic_regression_run_id": source_runs["logistic_regression"],
                "random_forest_run_id": source_runs["random_forest"],
                "features_path": args.features_path,
                "delta_version": args.delta_version,
                "selected_model": selected_model,
                "selected_model_uri": selected["model_uri"],
                "selected_threshold": selected_threshold["threshold"],
                "selection_criteria": "PR-AUC; F1; Precision; highest threshold",
            })
            mlflow.log_metrics({
                f"selected_{key}": value
                for key, value in selected_threshold.items()
                if key != "threshold"
            })
            mlflow.log_dict(selection_payload, "threshold_comparison.json")

            print("SELECTION_RUN_STARTED", flush=True)
            print(f"Selection run_id={run.info.run_id}", flush=True)

        print(f"MODEL_SELECTED {selected_model}", flush=True)
        print(f"BEST_THRESHOLD {selected_threshold['threshold']}", flush=True)
        print(f"DURATION {time.monotonic() - started:.2f}s", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
