"""Entraînement des modèles Spark MLlib avec MLflow."""

import os
import sys
import time
import argparse

sys.path.insert(0, "/opt/project")

import mlflow

from delta.tables import DeltaTable

from pyspark import StorageLevel
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.sql import SparkSession

from machine_learning.features.build_features import (
    FEATURE_COLUMNS,
)

from machine_learning.training.prepare_data import (
    FEATURES_PATH,
    load_features,
    temporal_split,
    cast_numeric_features,
    add_class_weights,
    build_preprocessing_pipeline,
    CATEGORICAL_COLUMNS,
    NUMERIC_COLUMNS,
)

from machine_learning.training.evaluate import (
    evaluate_predictions,
)

from machine_learning.training.model_publishing import (
    load_spark_model,
    save_spark_model,
)


EXPERIMENT_NAME = "FraudAnalytics-FraudDetection-v2"

TRACKING_URI = os.getenv(
    "MLFLOW_TRACKING_URI",
    "http://mlflow:5000"
)

RUN_NAME = os.getenv(
    "MLFLOW_RUN_NAME",
    "logistic_regression_baseline_retry"
)

def build_model(model_name):
    if model_name == "logistic_regression":
        return LogisticRegression(
            featuresCol="features",
            labelCol="is_fraud",
            weightCol="class_weight",
            maxIter=30,
            regParam=0.01,
            elasticNetParam=0.0,
            standardization=True,
            threshold=0.5,
        )

    return RandomForestClassifier(
        featuresCol="features",
        labelCol="is_fraud",
        weightCol="class_weight",
        numTrees=20,
        maxDepth=5,
        maxBins=32,
        minInstancesPerNode=10,
        featureSubsetStrategy="sqrt",
        impurity="gini",
        subsamplingRate=1.0,
        maxMemoryInMB=128,
        cacheNodeIds=False,
        seed=42,
    )


def assembled_feature_names(model):
    names = list(NUMERIC_COLUMNS)
    if not CATEGORICAL_COLUMNS:
        return names

    encoder = next(
        stage
        for stage in model.stages
        if stage.__class__.__name__ == "OneHotEncoderModel"
    )
    for column, size in zip(CATEGORICAL_COLUMNS, encoder.categorySizes):
        names.extend(f"{column}_encoded[{index}]" for index in range(size))
    return names


def main():

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--model",
        choices=["logistic_regression", "random_forest"],
        default="logistic_regression",
    )
    parser.add_argument("--features-path", default=FEATURES_PATH)
    parser.add_argument("--delta-version", type=int, default=None)
    parser.add_argument("--run-name", default=None)
    parser.add_argument("--experiment-name", default=EXPERIMENT_NAME)
    parser.add_argument("--correlation-id", default=None)
    parser.add_argument("--previous-run-id", default=None)
    args = parser.parse_args()
    model_name = args.model
    run_name = os.getenv(
        "MLFLOW_RUN_NAME",
        "random_forest_baseline"
        if model_name == "random_forest"
        else "logistic_regression_baseline_retry",
    )
    if args.run_name:
        run_name = args.run_name

    start = time.monotonic()

    spark = (
        SparkSession.builder
        .appName(f"FraudAnalytics-{model_name}")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    train = None
    predictions = None

    try:

        # 1. Configuration MLflow

        mlflow.set_tracking_uri(TRACKING_URI)

        mlflow.set_experiment(args.experiment_name)

        # 2. Identifier la version du dataset

        latest_version = (
            DeltaTable.forPath(spark, args.features_path)
            .history(1)
            .select("version")
            .first()["version"]
        )
        version = latest_version if args.delta_version is None else args.delta_version
        if version < 0 or version > latest_version:
            raise RuntimeError(f"Invalid Delta version {version} for {args.features_path}")

        # Lire explicitement cette version

        df = (
            spark.read
            .format("delta")
            .option("versionAsOf", version)
            .load(args.features_path)
        )

        # 3. Séparation temporelle

        train, validation, _ = temporal_split(df)

        train = cast_numeric_features(train)

        validation = cast_numeric_features(
            validation
        )

        train, weights = add_class_weights(train)

        train = train.select(
            *FEATURE_COLUMNS,
            "is_fraud",
            "class_weight"
        ).persist(StorageLevel.DISK_ONLY)

        validation = validation.select(
            *FEATURE_COLUMNS,
            "is_fraud"
        )

        train_count = train.count()

        print("PREPARATION_DONE", flush=True)

        # 4. Pipeline complet

        preprocessing = (
            build_preprocessing_pipeline()
        )

        classifier = build_model(model_name)

        pipeline = Pipeline(
            stages=(
                preprocessing.getStages()
                + [classifier]
            )
        )

        # 5. Expérience MLflow

        with mlflow.start_run(
            run_name=run_name
        ) as run:

            print(f"RUN_STARTED run_id={run.info.run_id}", flush=True)

            if args.correlation_id:
                mlflow.set_tag("fraudanalytics.correlation_id", args.correlation_id)
            if args.previous_run_id:
                mlflow.set_tag("previous_run_id", args.previous_run_id)

            mlflow.log_params({

                "model_type": model_name,

                "features_path": args.features_path,

                "delta_version": version,

                "feature_count": len(FEATURE_COLUMNS),

                "train_period": "2015-2017",

                "validation_period": "2018",

                "test_period": "2019",

                "train_count": train_count,

                "threshold": 0.5,

                "class_weight_0": weights[0],

                "class_weight_1": weights[1],

            })

            if model_name == "logistic_regression":
                mlflow.log_params({
                    "maxIter": 30,
                    "regParam": 0.01,
                    "elasticNetParam": 0.0,
                    "standardization": True,
                })
            else:
                mlflow.log_params({
                    "numTrees": 20,
                    "maxDepth": 5,
                    "maxBins": 32,
                    "minInstancesPerNode": 10,
                    "featureSubsetStrategy": "sqrt",
                    "impurity": "gini",
                    "subsamplingRate": 1.0,
                    "maxMemoryInMB": 128,
                    "cacheNodeIds": False,
                    "seed": 42,
                })

            mlflow.log_dict(
                {"features": FEATURE_COLUMNS},
                "features.json"
            )

            # 6. Entraînement

            print("TRAINING_STARTED", flush=True)
            training_start = time.monotonic()

            model = pipeline.fit(train)

            training_duration = (
                time.monotonic() - training_start
            )

            actual_iterations = None
            if model_name == "logistic_regression":
                actual_iterations = model.stages[-1].summary.totalIterations

            print(
                f"TRAINING_FINISHED duration={training_duration:.2f}s",
                flush=True,
            )

            print("SAVE_STARTED", flush=True)
            model_uri = save_spark_model(
                model,
                run_id=run.info.run_id,
            )
            print(f"SAVE_FINISHED model_uri={model_uri}", flush=True)

            if model_name == "random_forest":
                importances = model.stages[-1].featureImportances.toArray().tolist()
                mlflow.log_dict(
                    {
                        "feature_names": assembled_feature_names(model),
                        "feature_importances": importances,
                    },
                    "feature_importances.json",
                )

            train.unpersist()
            train = None

            print("EVALUATION_STARTED", flush=True)

            # 7. Évaluation sur 2018 uniquement

            predictions = (
                model.transform(validation)
                .select(
                    "is_fraud",
                    "probability"
                )
                .persist(StorageLevel.DISK_ONLY)
            )

            metrics = evaluate_predictions(
                predictions,
                threshold=0.5
            )

            mlflow.log_metrics({
                f"validation_{name}": value
                for name, value in metrics.items()
            })

            mlflow.log_metric(
                "training_duration_seconds",
                training_duration
            )

            if actual_iterations is not None:
                mlflow.log_metric("actual_iterations", actual_iterations)

            mlflow.log_dict(
                {
                    key: metrics[key]
                    for key in ["tp", "tn", "fp", "fn"]
                },
                "validation_confusion_matrix.json"
            )

            print("EVALUATION_FINISHED", flush=True)

            # 8. Sauvegarde du modèle Spark complet

            sample = validation.limit(5)
            before_reload = [
                (
                    float(row["prediction"]),
                    row["probability"].toArray().tolist(),
                )
                for row in (
                    model.transform(sample)
                    .select("prediction", "probability")
                    .collect()
                )
            ]
            print("RELOAD_STARTED", flush=True)
            reloaded_model = load_spark_model(model_uri)
            after_reload = [
                (
                    float(row["prediction"]),
                    row["probability"].toArray().tolist(),
                )
                for row in (
                    reloaded_model.transform(sample)
                    .select("prediction", "probability")
                    .collect()
                )
            ]
            reload_predictions_identical = before_reload == after_reload
            print("RELOAD_FINISHED", flush=True)

            print("========== ML TRAINING PASS ==========")

            print(f"MLflow run_id : {run.info.run_id}")

            print(f"Delta version : {version}")

            print(
                f"Training duration : "
                f"{training_duration:.2f} s"
            )

            if actual_iterations is not None:
                print(f"Actual iterations : {actual_iterations}")
            print(f"Model URI : {model_uri}")
            if model_name == "random_forest":
                print(f"Feature importances : {importances}")
            print(
                "Reload predictions identical : "
                f"{reload_predictions_identical}"
            )

            for name, value in metrics.items():
                print(f"{name}: {value}")

    finally:

        if train is not None:
            train.unpersist()

        if predictions is not None:
            predictions.unpersist()

        spark.stop()

        print(
            f"Durée totale : "
            f"{time.monotonic() - start:.2f} s"
        )


if __name__ == "__main__":
    main()
