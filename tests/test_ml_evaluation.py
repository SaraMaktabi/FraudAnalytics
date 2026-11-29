"""Tests synthétiques de l'évaluation et de la persistance d'un modèle Spark."""

from __future__ import annotations

import tempfile
import unittest
import sys

sys.path.insert(0, "/opt/project")

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.ml.linalg import VectorUDT, Vectors
from pyspark.ml.pipeline import PipelineModel
from pyspark.sql import SparkSession, functions as F, types as T

from machine_learning.training.evaluate import evaluate_predictions


class MLEvaluationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .master("local[2]")
            .appName("FraudAnalytics-ML-Evaluation-Tests")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def prediction_frame(self):
        rows = [
            (0.0, Vectors.dense([0.95, 0.05])),
            (0.0, Vectors.dense([0.80, 0.20])),
            (1.0, Vectors.dense([0.10, 0.90])),
            (1.0, Vectors.dense([0.40, 0.60])),
        ]
        schema = T.StructType([
            T.StructField("is_fraud", T.DoubleType(), False),
            T.StructField("probability", VectorUDT(), False),
        ])
        return self.spark.createDataFrame(rows, schema)

    def test_classification_metrics_and_confusion_matrix(self):
        metrics = evaluate_predictions(self.prediction_frame())

        self.assertEqual(
            metrics["tp"] + metrics["tn"] + metrics["fp"] + metrics["fn"],
            4,
        )
        self.assertEqual(metrics["tp"], 2)
        self.assertEqual(metrics["tn"], 2)
        self.assertAlmostEqual(metrics["precision"], 1.0)
        self.assertAlmostEqual(metrics["recall"], 1.0)
        self.assertAlmostEqual(metrics["f1"], 1.0)
        self.assertAlmostEqual(metrics["accuracy"], 1.0)
        self.assertGreaterEqual(metrics["roc_auc"], 0.99)
        self.assertGreaterEqual(metrics["pr_auc"], 0.99)

    def test_threshold_changes_predictions(self):
        low = evaluate_predictions(self.prediction_frame(), threshold=0.5)
        high = evaluate_predictions(self.prediction_frame(), threshold=0.95)

        self.assertNotEqual(low["tp"], high["tp"])
        self.assertNotEqual(low["fn"], high["fn"])

    def test_zero_divisions_are_defined(self):
        rows = [
            (0.0, Vectors.dense([0.9, 0.1])),
            (0.0, Vectors.dense([0.8, 0.2])),
        ]
        predictions = self.spark.createDataFrame(
            rows,
            ["is_fraud", "probability"],
        )
        metrics = evaluate_predictions(predictions)

        self.assertEqual(metrics["precision"], 0.0)
        self.assertEqual(metrics["recall"], 0.0)
        self.assertEqual(metrics["f1"], 0.0)
        self.assertEqual(metrics["false_positive_rate"], 0.0)

    def test_synthetic_pipeline_can_be_saved_and_reloaded(self):
        rows = [
            (0.0, 0.0),
            (1.0, 0.2),
            (0.0, 0.1),
            (1.0, 0.9),
        ]
        data = self.spark.createDataFrame(rows, ["is_fraud", "amount_feature"])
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

        with tempfile.TemporaryDirectory() as directory:
            model.write().overwrite().save(directory)
            restored = PipelineModel.load(directory)
            predictions = restored.transform(data)
            self.assertEqual(predictions.count(), 4)
            self.assertIn("probability", predictions.columns)


if __name__ == "__main__":
    unittest.main()
