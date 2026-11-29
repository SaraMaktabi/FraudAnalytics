"""Test d'intégration du cycle Spark MLlib vers MLflow."""

from __future__ import annotations

import sys
import unittest

sys.path.insert(0, "/opt/project")

import mlflow
import mlflow.spark

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import SparkSession

from machine_learning.training.model_publishing import (
    load_published_spark_model,
    publish_spark_model,
)


class MLflowPublicationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .master("local[2]")
            .appName("FraudAnalytics-MLflow-Publication-Test")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_save_publish_reload_and_prediction_identity(self):
        data = self.spark.createDataFrame(
            [
                (0.0, 0.0),
                (1.0, 0.2),
                (0.0, 0.1),
                (1.0, 0.9),
            ],
            ["is_fraud", "amount_feature"],
        )
        pipeline = Pipeline(stages=[
            VectorAssembler(
                inputCols=["amount_feature"],
                outputCol="features",
            ),
            LogisticRegression(
                labelCol="is_fraud",
                featuresCol="features",
                maxIter=5,
            ),
        ])
        model = pipeline.fit(data)

        mlflow.set_tracking_uri("http://mlflow:5000")
        mlflow.set_experiment("FraudAnalytics-MLflow-Publication-Tests-v2")
        with mlflow.start_run(run_name="synthetic_publication") as run:
            print("TEST_MARKER=RUN_STARTED", flush=True)
            recovery_path = publish_spark_model(
                model,
                run.info.run_id,
            )
            print("TEST_MARKER=PUBLISH_DONE", flush=True)
            model_uri = f"runs:/{run.info.run_id}/model"
            client = mlflow.MlflowClient()
            artifacts = client.list_artifacts(run.info.run_id, "model")
            print("TEST_MARKER=LIST_DONE", flush=True)
            self.assertIn("model/MLmodel", [item.path for item in artifacts])

            restored = load_published_spark_model(model_uri)
            print("TEST_MARKER=LOAD_DONE", flush=True)
            before = model.transform(data).select("prediction").collect()
            after = restored.transform(data).select("prediction").collect()
            self.assertEqual(before, after)
            self.assertTrue(recovery_path.startswith("s3a://gold/_models/recovery/"))


if __name__ == "__main__":
    unittest.main()
