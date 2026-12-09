"""Tests du registre et de la normalisation, sans dépendance Spark."""

import json
from pathlib import Path
import tempfile
import unittest

from governance.catalog.collect_metadata import (
    collect_snapshot, empty_technical, load_registry, normalize_columns, safe_error,
)

REGISTRY = Path(__file__).resolve().parents[1] / "governance/catalog/datasets.json"


class CatalogMetadataTests(unittest.TestCase):
    def test_registry_unique_and_complete(self):
        entries = load_registry(REGISTRY)
        self.assertEqual(len(entries), 34)
        self.assertEqual(len({entry["dataset_id"] for entry in entries}), 34)

    def test_duplicate_rejected(self):
        entries = load_registry(REGISTRY)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "registry.json"
            path.write_text(json.dumps({"datasets": [entries[0], entries[0]]}), encoding="utf-8")
            with self.assertRaises(ValueError):
                load_registry(path)

    def test_missing_required_field_rejected(self):
        entry = dict(load_registry(REGISTRY)[0])
        del entry["location"]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "registry.json"
            path.write_text(json.dumps({"datasets": [entry]}), encoding="utf-8")
            with self.assertRaises(ValueError):
                load_registry(path)

    def test_normalization_and_unavailable_volume(self):
        self.assertEqual(normalize_columns([("id", "text", False)]),
                         [{"name": "id", "type": "text", "position": 1, "nullable": False}])
        technical = empty_technical()
        self.assertIsNone(technical["row_count"])
        self.assertEqual(technical["row_count_accuracy"], "unavailable")

    def test_errors_do_not_expose_driver_message(self):
        self.assertNotIn("password", safe_error(RuntimeError("password=secret")))
        item = load_registry(REGISTRY)[0]
        snapshot = collect_snapshot([item])
        self.assertEqual(snapshot["summary"]["error"], 1)
        self.assertEqual(snapshot["datasets"][0]["status"], "error")
        self.assertIsNone(snapshot["datasets"][0]["technical"]["row_count"])


if __name__ == "__main__":
    unittest.main()
