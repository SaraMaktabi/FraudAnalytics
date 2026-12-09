"""Tests du snapshot et de la préparation SQL, sans PostgreSQL ni Spark."""

from copy import deepcopy
import json
from pathlib import Path
import unittest

from governance.catalog.collect_metadata import load_registry
from governance.catalog.publish_catalog import prepare_rows, validate_snapshot


ROOT = Path(__file__).resolve().parents[1] / "governance/catalog"


class CatalogPublishingTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.registry = load_registry(ROOT / "datasets.json")
        cls.snapshot = json.loads((ROOT / "metadata_snapshot.json").read_text(encoding="utf-8"))

    def test_complete_snapshot_and_columns(self):
        run_id, collected_at, rows = validate_snapshot(self.snapshot, self.registry)
        datasets, columns = prepare_rows(rows, collected_at, run_id)
        self.assertEqual((len(datasets), len(columns)), (34, 388))
        self.assertEqual(len({row["dataset_id"] for row in datasets}), 34)
        self.assertEqual(len(set(columns)), 388)

    def test_duplicate_dataset_rejected(self):
        snapshot = deepcopy(self.snapshot)
        snapshot["datasets"][1]["dataset_id"] = snapshot["datasets"][0]["dataset_id"]
        with self.assertRaises(ValueError):
            validate_snapshot(snapshot, self.registry)

    def test_incomplete_snapshot_rejected(self):
        snapshot = deepcopy(self.snapshot)
        snapshot["datasets"][0]["status"] = "partial"
        with self.assertRaises(ValueError):
            validate_snapshot(snapshot, self.registry)

    def test_duplicate_column_rejected(self):
        snapshot = deepcopy(self.snapshot)
        columns = snapshot["datasets"][0]["technical"]["columns"]
        columns[1]["name"] = columns[0]["name"]
        with self.assertRaises(ValueError):
            validate_snapshot(snapshot, self.registry)

    def test_nulls_preserved(self):
        run_id, collected_at, rows = validate_snapshot(self.snapshot, self.registry)
        datasets, _ = prepare_rows(rows, collected_at, run_id)
        delta = next(row for row in datasets if row["dataset_id"] == "gold.fact_transactions")
        self.assertIsNone(delta["row_count"])
        self.assertEqual(delta["row_count_accuracy"], "unavailable")

    def test_stable_run_id(self):
        first = validate_snapshot(self.snapshot, self.registry)[0]
        second = validate_snapshot(deepcopy(self.snapshot), self.registry)[0]
        self.assertEqual(first, second)
        self.assertEqual(len(first), 64)


if __name__ == "__main__":
    unittest.main()
