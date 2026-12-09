"""Contrôles du lineage statique, sans accès PostgreSQL."""

from copy import deepcopy
import json
from pathlib import Path
import unittest

from governance.lineage.publish_lineage import validate_lineage, traverse


ROOT = Path(__file__).resolve().parents[1]


class LineageTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.registry = json.loads((ROOT / "governance/catalog/datasets.json").read_text(encoding="utf-8"))
        cls.document = json.loads((ROOT / "governance/lineage/lineage.json").read_text(encoding="utf-8"))

    def test_real_graph_and_traversal(self):
        edges = validate_lineage(self.document, self.registry, ROOT)
        self.assertIn("gold.cube_fraud", traverse(edges, "bi.v_mcc", direction="upstream"))
        self.assertIn("gold.fraud_predictions", traverse(edges, "gold.ml_features", direction="downstream"))
        self.assertNotIn("technical.checkpoint.bronze.transactions_stream",
                         traverse(edges, "gold.fact_transactions", direction="upstream"))

    def test_unknown_identifier_rejected(self):
        document = deepcopy(self.document)
        document["relations"][0]["source_id"] = "external.unknown"
        with self.assertRaises(ValueError):
            validate_lineage(document, self.registry, ROOT)

    def test_duplicate_relation_rejected(self):
        document = deepcopy(self.document)
        document["relations"].append(deepcopy(document["relations"][0]))
        with self.assertRaises(ValueError):
            validate_lineage(document, self.registry, ROOT)

    def test_data_cycle_rejected(self):
        document = deepcopy(self.document)
        edge = deepcopy(document["relations"][0])
        edge.update(source_id="bi.v_kpi_global", target_id="external.raw.transactions")
        document["relations"].append(edge)
        with self.assertRaises(ValueError):
            validate_lineage(document, self.registry, ROOT)

    def test_checkpoint_not_business_source(self):
        document = deepcopy(self.document)
        edge = deepcopy(document["relations"][0])
        edge.update(source_id="technical.checkpoint.bronze.transactions_stream", target_id="bronze.transactions_stream")
        document["relations"].append(edge)
        with self.assertRaises(ValueError):
            validate_lineage(document, self.registry, ROOT)


if __name__ == "__main__":
    unittest.main()
