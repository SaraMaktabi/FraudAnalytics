"""Publie un snapshot complet dans PostgreSQL en une transaction idempotente."""

from __future__ import annotations

import argparse
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path

try:
    from .collect_metadata import load_registry
except ImportError:  # Exécution directe depuis le dossier catalog/.
    from collect_metadata import load_registry


DATASET_FIELDS = (
    "dataset_id", "name", "layer", "object_type", "storage_format", "location",
    "description", "classification", "owner_role", "contains_personal_data",
    "pseudonymized", "retention_policy", "producers", "sources",
    "declared_partitions", "observed_partitions", "size_bytes", "file_count",
    "last_modified_at", "delta_version", "last_commit_at", "last_operation",
    "row_count", "row_count_accuracy", "observed_object_type",
    "collection_status", "collected_at_utc", "run_id",
    "declarative_metadata", "technical_metadata",
)
JSON_FIELDS = {"producers", "sources", "declared_partitions", "observed_partitions",
               "declarative_metadata", "technical_metadata"}


def validate_snapshot(snapshot: dict, registry: list[dict]) -> tuple[str, datetime, list[dict]]:
    """Refuse une collecte incomplète avant toute connexion en écriture."""
    if not isinstance(snapshot, dict) or not isinstance(snapshot.get("datasets"), list):
        raise ValueError("Snapshot invalide: datasets absent")
    rows = snapshot["datasets"]
    expected = {item["dataset_id"]: item for item in registry}
    identifiers = [row.get("dataset_id") for row in rows if isinstance(row, dict)]
    if len(rows) != len(registry) or len(identifiers) != len(rows) or len(set(identifiers)) != len(rows):
        raise ValueError("Snapshot invalide: couverture ou identifiants")
    if set(identifiers) != set(expected):
        raise ValueError("Snapshot invalide: registre non concordant")
    try:
        collected_at = datetime.fromisoformat(snapshot["collected_at_utc"])
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError("Snapshot invalide: timestamp") from exc
    if collected_at.tzinfo is None or collected_at.utcoffset().total_seconds() != 0:
        raise ValueError("Snapshot invalide: timestamp non UTC")
    counts = Counter(row.get("status") for row in rows)
    summary = snapshot.get("summary")
    if not isinstance(summary, dict) or counts != Counter({"success": len(rows)}):
        raise ValueError("Snapshot incomplet: statuts")
    if (summary.get("total"), summary.get("success"), summary.get("partial"), summary.get("error")) != (
        len(rows), len(rows), 0, 0
    ) or summary.get("anomalies"):
        raise ValueError("Snapshot invalide: résumé")
    for row in rows:
        declared, technical = row.get("declarative"), row.get("technical")
        if not isinstance(declared, dict) or declared != expected[row["dataset_id"]]:
            raise ValueError("Snapshot invalide: métadonnées déclaratives")
        if not isinstance(technical, dict) or not isinstance(technical.get("columns"), list) or not technical["columns"]:
            raise ValueError("Snapshot incomplet: colonnes")
        columns = technical["columns"]
        names = [column.get("name") for column in columns if isinstance(column, dict)]
        positions = [column.get("position") for column in columns if isinstance(column, dict)]
        if (len(names) != len(columns) or len(set(names)) != len(names)
                or positions != list(range(1, len(columns) + 1))):
            raise ValueError("Snapshot invalide: clés des colonnes")
        if any(not isinstance(column.get("name"), str) or not column["name"]
               or not isinstance(column.get("type"), str) or not column["type"]
               or not isinstance(column.get("nullable"), bool) for column in columns):
            raise ValueError("Snapshot invalide: types des colonnes")
        if technical.get("partition_columns") != declared["partition_columns"]:
            raise ValueError("Snapshot invalide: partitionnement")
        if technical.get("row_count_accuracy") not in ("exact", "estimated", "unavailable"):
            raise ValueError("Snapshot invalide: précision du volume")
        if declared["storage_format"] == "delta" and any(
            technical.get(field) is None for field in ("delta_version", "size_bytes", "file_count", "last_commit_at")
        ):
            raise ValueError("Snapshot incomplet: métadonnées Delta")
        if technical.get("object_type") != declared["object_type"]:
            raise ValueError("Snapshot invalide: type d'objet")
    canonical = json.dumps(snapshot, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    run_id = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    return run_id, collected_at.astimezone(timezone.utc), rows


def prepare_rows(rows: list[dict], collected_at: datetime, run_id: str) -> tuple[list[dict], list[tuple]]:
    """Aplatit les métadonnées sans remplacer les valeurs indisponibles."""
    datasets, columns = [], []
    for row in rows:
        declared, technical = row["declarative"], row["technical"]
        datasets.append({
            **{key: declared[key] for key in (
                "dataset_id", "name", "layer", "object_type", "storage_format", "location",
                "description", "classification", "owner_role", "contains_personal_data",
                "pseudonymized", "retention_policy", "producers", "sources"
            )},
            "declared_partitions": declared["partition_columns"],
            "observed_partitions": technical["partition_columns"],
            **{key: technical.get(key) for key in (
                "size_bytes", "file_count", "last_modified_at", "delta_version",
                "last_commit_at", "last_operation", "row_count", "row_count_accuracy"
            )},
            "observed_object_type": technical.get("object_type"),
            "collection_status": row["status"],
            "collected_at_utc": collected_at,
            "run_id": run_id,
            "declarative_metadata": declared,
            "technical_metadata": technical,
        })
        columns.extend((row["dataset_id"], col["name"], col["position"], col["type"], col["nullable"])
                       for col in technical["columns"])
    return datasets, columns


def publish(snapshot: dict, registry: list[dict]) -> tuple[str, str, int]:
    """Insère une collecte une seule fois ; les relations lineage restent intactes."""
    try:
        import psycopg2 as driver
        from psycopg2.extras import Json as JsonAdapter
    except ImportError:
        import psycopg as driver
        from psycopg.types.json import Jsonb as JsonAdapter

    run_id, collected_at, rows = validate_snapshot(snapshot, registry)
    datasets, columns = prepare_rows(rows, collected_at, run_id)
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
                cursor.execute("SELECT pg_advisory_xact_lock(hashtext('fraudanalytics_catalog_publish'))")
                cursor.execute(
                    "INSERT INTO catalog_runs (run_id, collected_at_utc, dataset_count, success_count, partial_count, error_count) "
                    "VALUES (%s, %s, %s, %s, 0, 0) ON CONFLICT (run_id) DO NOTHING RETURNING run_id",
                    (run_id, collected_at, len(rows), len(rows)),
                )
                if cursor.fetchone() is None:
                    return run_id, "already_published", 0
                field_names = ", ".join(DATASET_FIELDS)
                placeholders = ", ".join(["%s"] * len(DATASET_FIELDS))
                updates = ", ".join(f"{field} = EXCLUDED.{field}" for field in DATASET_FIELDS if field != "dataset_id")
                upsert = (f"INSERT INTO catalog_datasets ({field_names}) VALUES ({placeholders}) "
                          f"ON CONFLICT (dataset_id) DO UPDATE SET {updates}")
                for row in datasets:
                    values = [
                        JsonAdapter(row[field]) if field in JSON_FIELDS and row[field] is not None
                        else row[field]
                        for field in DATASET_FIELDS
                    ]
                    cursor.execute(upsert, values)
                    cursor.execute("DELETE FROM catalog_columns WHERE dataset_id = %s", (row["dataset_id"],))
                cursor.executemany(
                    "INSERT INTO catalog_columns (dataset_id, column_name, ordinal_position, data_type, is_nullable) "
                    "VALUES (%s, %s, %s, %s, %s)", columns,
                )
        return run_id, "published", len(columns)
    finally:
        connection.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot", type=Path, default=Path(__file__).with_name("metadata_snapshot.json"))
    parser.add_argument("--registry", type=Path, default=Path(__file__).with_name("datasets.json"))
    args = parser.parse_args()
    snapshot = json.loads(args.snapshot.read_text(encoding="utf-8"))
    registry = load_registry(args.registry)
    run_id, status, column_count = publish(snapshot, registry)
    print(f"Catalog publication: {status}; run_id={run_id}; columns={column_count}")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        raise SystemExit(
            f"Publication échouée: {type(exc).__name__}; "
            f"SQLSTATE={getattr(exc, 'sqlstate', getattr(exc, 'pgcode', None))}"
        ) from None
