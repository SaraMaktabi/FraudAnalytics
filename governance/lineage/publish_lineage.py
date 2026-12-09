"""Valide et publie le lineage statique avec governance_publisher."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
KINDS = {"data", "validation", "control", "execution"}


def validate_lineage(document: dict, registry: dict, root: Path = ROOT) -> list[dict]:
    datasets = registry.get("datasets", [])
    externals = registry.get("external_sources", [])
    technical = registry.get("technical_artifacts", [])
    registered = {x["dataset_id"] for x in datasets + externals + technical}
    references = document.get("external_references", [])
    reference_ids = {x["id"] for x in references}
    if len(reference_ids) != len(references) or reference_ids & registered:
        raise ValueError("Références externes invalides")
    known = registered | reference_ids
    relations = document.get("relations")
    if not isinstance(relations, list) or not relations:
        raise ValueError("Relations absentes")
    seen = set()
    graph = {}
    for edge in relations:
        if not isinstance(edge, dict) or set(edge) != {
            "source_id", "target_id", "transformation", "producer_script", "dependency_type"
        }:
            raise ValueError("Relation mal formée")
        source, target, kind = edge["source_id"], edge["target_id"], edge["dependency_type"]
        if source not in known or target not in known or source == target or kind not in KINDS:
            raise ValueError("Identifiant ou type de dépendance invalide")
        if not edge["transformation"] or not edge["producer_script"]:
            raise ValueError("Preuve de relation manquante")
        if not (root / edge["producer_script"]).is_file():
            raise ValueError("Script producteur introuvable")
        key = (source, target, kind)
        if key in seen:
            raise ValueError("Relation dupliquée")
        seen.add(key)
        if source.startswith("technical.checkpoint.") and kind == "data":
            raise ValueError("Checkpoint utilisé comme source métier")
        if kind == "data":
            graph.setdefault(source, set()).add(target)
    visiting, visited = set(), set()

    def visit(node: str) -> None:
        if node in visiting:
            raise ValueError("Cycle dans les dépendances de données")
        if node in visited:
            return
        visiting.add(node)
        for child in graph.get(node, ()):
            visit(child)
        visiting.remove(node)
        visited.add(node)

    for node in graph:
        visit(node)
    return relations


def traverse(relations: list[dict], dataset_id: str, *, direction: str, kinds=("data",)) -> set[str]:
    """Renvoie les ancêtres ou descendants transitifs d'un dataset."""
    if direction not in ("upstream", "downstream"):
        raise ValueError("Direction invalide")
    origin = "target_id" if direction == "upstream" else "source_id"
    destination = "source_id" if direction == "upstream" else "target_id"
    graph = {}
    for edge in relations:
        if edge["dependency_type"] in kinds:
            graph.setdefault(edge[origin], set()).add(edge[destination])
    found, frontier = set(), [dataset_id]
    while frontier:
        for neighbor in graph.get(frontier.pop(), ()):
            if neighbor != dataset_id and neighbor not in found:
                found.add(neighbor)
                frontier.append(neighbor)
    return found


def publish(relations: list[dict], dataset_ids: set[str]) -> int:
    try:
        import psycopg2 as driver
    except ImportError:
        import psycopg as driver
    password = os.environ.get("GOV_PUBLISH_PASSWORD")
    if not password:
        raise RuntimeError("Variable obligatoire absente: GOV_PUBLISH_PASSWORD")
    connection = driver.connect(
        host=os.getenv("GOV_DB_HOST", "postgres"), port=int(os.getenv("GOV_DB_PORT", "5432")),
        dbname="fraudanalytics_governance", user="governance_publisher",
        password=password, connect_timeout=10,
    )
    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.execute("SELECT pg_advisory_xact_lock(hashtext('fraudanalytics_catalog_lineage'))")
                cursor.execute("SELECT dataset_id FROM catalog_datasets")
                if {row[0] for row in cursor.fetchall()} != dataset_ids:
                    raise ValueError("Catalogue PostgreSQL non concordant avec le registre")
                for edge in relations:
                    source, target = edge["source_id"], edge["target_id"]
                    cursor.execute(
                        "INSERT INTO catalog_lineage "
                        "(source_id, target_id, relation_type, source_dataset_id, target_dataset_id) "
                        "VALUES (%s, %s, %s, %s, %s) "
                        "ON CONFLICT (source_id, target_id, relation_type) DO NOTHING",
                        (source, target, edge["dependency_type"],
                         source if source in dataset_ids else None,
                         target if target in dataset_ids else None),
                    )
        return len(relations)
    finally:
        connection.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lineage", type=Path, default=Path(__file__).with_name("lineage.json"))
    parser.add_argument("--registry", type=Path, default=ROOT / "governance/catalog/datasets.json")
    args = parser.parse_args()
    document = json.loads(args.lineage.read_text(encoding="utf-8"))
    registry = json.loads(args.registry.read_text(encoding="utf-8"))
    relations = validate_lineage(document, registry)
    count = publish(relations, {item["dataset_id"] for item in registry["datasets"]})
    print(f"Lineage publié: {count} relations déclarées")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        raise SystemExit(
            f"Publication lineage échouée: {type(exc).__name__}; "
            f"SQLSTATE={getattr(exc, 'sqlstate', getattr(exc, 'pgcode', None))}"
        ) from None
