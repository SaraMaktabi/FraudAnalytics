"""Inférence FraudAnalytics sur toutes les transactions ML features."""

from __future__ import annotations

import sys
import time

sys.path.insert(0, "/opt/project")

import mlflow
from delta.tables import DeltaTable
from pyspark.ml.functions import vector_to_array
from pyspark.ml.pipeline import PipelineModel
from pyspark.sql import SparkSession, functions as F

from machine_learning.features.build_features import FEATURE_COLUMNS
from machine_learning.training.prepare_data import FEATURES_PATH, cast_numeric_features


SELECTION_RUN_ID = "7295d698bf8e4e0dbb10ca5620c1a0ff"
SOURCE_RUN_ID = "36384c74569548959dbaa88842f4fc4b"
EXPERIMENT_NAME = "FraudAnalytics-FraudDetection-v2"
PREDICTIONS_PATH = "s3a://gold/fraud_predictions"
DELTA_VERSION = 0
THRESHOLD = 0.70


def main():
    started = time.monotonic()
    print("INFERENCE_STARTED", flush=True)
    spark = (
        SparkSession.builder
        .appName("FraudAnalytics-Inference")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        if DeltaTable.isDeltaTable(spark, PREDICTIONS_PATH):
            raise RuntimeError(f"Prediction table already exists: {PREDICTIONS_PATH}")

        client = mlflow.MlflowClient("http://mlflow:5000")
        experiment = client.get_experiment_by_name(EXPERIMENT_NAME)
        if experiment is None:
            raise RuntimeError(f"Experiment not found: {EXPERIMENT_NAME}")
        selection = client.get_run(SELECTION_RUN_ID)
        params = selection.data.params
        if params.get("selected_model") != "random_forest":
            raise RuntimeError("Selection run does not select random_forest")
        if params.get("random_forest_run_id") != SOURCE_RUN_ID:
            raise RuntimeError("Unexpected source Random Forest run")
        if params.get("selected_threshold") != "0.7":
            raise RuntimeError("Unexpected selected threshold")
        if params.get("delta_version") != "0":
            raise RuntimeError("Unexpected Delta version")

        source = client.get_run(SOURCE_RUN_ID)
        model_uri = source.data.params.get("model_uri")
        if not model_uri:
            raise RuntimeError("Missing source model_uri")
        model = PipelineModel.load(model_uri)
        print(f"MODEL_LOADED model_uri={model_uri}", flush=True)

        features = (
            spark.read.format("delta")
            .option("versionAsOf", DELTA_VERSION)
            .load(FEATURES_PATH)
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
                (F.col("fraud_score") >= F.lit(THRESHOLD)).cast("int"),
            )
            .withColumn("threshold", F.lit(THRESHOLD).cast("double"))
            .withColumn("model_name", F.lit("random_forest"))
            .withColumn("model_run_id", F.lit(SOURCE_RUN_ID))
            .withColumn("selection_run_id", F.lit(SELECTION_RUN_ID))
            .withColumn("features_delta_version", F.lit(DELTA_VERSION).cast("long"))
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
        predictions.write.format("delta").mode("errorifexists").partitionBy("year").save(PREDICTIONS_PATH)
        print(f"WRITE_FINISHED path={PREDICTIONS_PATH}", flush=True)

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
