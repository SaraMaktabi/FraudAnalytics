"""Tests synthétiques de la préparation Spark ML."""

from __future__ import annotations

import sys
import unittest

from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.sql import SparkSession

sys.path.insert(0, "/opt/project")

from machine_learning.features.build_features import FEATURE_COLUMNS
from machine_learning.training.prepare_data import (
    add_class_weights,
    build_preprocessing_pipeline,
    cast_numeric_features,
    temporal_split,
)


class MLPreparationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.master("local[2]").appName(
            "FraudAnalytics-ML-Preparation-Tests"
        ).getOrCreate()
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def data(self):
        rows = [
            ("a", 2017, 0, 1.0, "CHIP", "1111"),
            ("b", 2017, 1, 2.0, "SWIPE", "2222"),
            ("c", 2018, 0, 3.0, "CHIP", "1111"),
            ("d", 2019, 1, 4.0, "ONLINE", "3333"),
            ("e", 2019, None, 5.0, "NEW", "9999"),
        ]
        fields = "transaction_id string, year int, is_fraud int, amount_feature double, use_chip string, mcc string"
        return self.spark.createDataFrame(rows, fields)

    def test_temporal_split_excludes_null_labels(self):
        train, validation, test = temporal_split(self.data())
        self.assertEqual(train.count(), 2)
        self.assertEqual(validation.count(), 1)
        self.assertEqual(test.count(), 1)
        self.assertEqual(test.filter("is_fraud is null").count(), 0)

    def test_weights_and_single_class_rejection(self):
        train = self.data().filter("year = 2017").union(
            self.data().filter("transaction_id = 'a'")
        )
        weighted, weights = add_class_weights(train)
        self.assertEqual(set(weights), {0, 1})
        self.assertIn("class_weight", weighted.columns)
        self.assertGreater(weights[1], weights[0])
        with self.assertRaises(ValueError):
            add_class_weights(train.filter("is_fraud = 1"))

    def test_numeric_cast(self):
        casted = cast_numeric_features(self.data())
        self.assertEqual(casted.schema["amount_feature"].dataType.simpleString(), "double")
        self.assertEqual(casted.schema["is_fraud"].dataType.simpleString(), "double")

    def test_pipeline_uses_train_only_and_handles_unknown_categories(self):
        train = self.data().filter("year = 2017")
        validation = self.data().filter("year = 2019")
        pipeline = build_preprocessing_pipeline(
            categorical_columns=["use_chip", "mcc"],
            numeric_columns=["amount_feature"],
        )
        stages = pipeline.getStages()
        self.assertEqual(len([s for s in stages if isinstance(s, StringIndexer)]), 2)
        self.assertEqual(len([s for s in stages if isinstance(s, OneHotEncoder)]), 1)
        self.assertEqual(len([s for s in stages if isinstance(s, VectorAssembler)]), 1)
        model = pipeline.fit(train)
        transformed = model.transform(validation)
        self.assertEqual(transformed.count(), validation.count())
        self.assertTrue(all(row.features is not None for row in transformed.select("features").collect()))
        self.assertNotIn("transaction_id", model.stages[-1].getInputCols())
        self.assertNotIn("is_fraud", model.stages[-1].getInputCols())

    def test_actual_pipeline_is_numeric_and_excludes_metadata(self):
        pipeline = build_preprocessing_pipeline()
        assembler = pipeline.getStages()[-1]
        self.assertEqual(assembler.getInputCols(), FEATURE_COLUMNS)
        for forbidden in ["transaction_id", "transaction_date", "client_id", "card_id", "year", "is_fraud"]:
            self.assertNotIn(forbidden, assembler.getInputCols())


if __name__ == "__main__":
    unittest.main()
