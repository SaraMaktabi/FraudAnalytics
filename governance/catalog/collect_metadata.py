"""Collecte les métadonnées des objets déclarés, sans scanner les lignes métier."""

from __future__ import annotations

import argparse
from collections import Counter
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re

REQUIRED = {
    "dataset_id", "name", "layer", "object_type", "storage_format",
    "location", "description", "producers", "sources", "partition_columns",
    "classification", "owner_role", "contains_personal_data",
    "pseudonymized", "retention_policy",
}
DELTA_PATH = re.compile(r"^s3a://[a-z0-9][a-z0-9.-]*/[A-Za-z0-9_/-]+$")
BI_LOCATION = re.compile(r"^postgresql://[^/]+/fraudanalytics_bi\.public\.([a-z][a-z0-9_]*)$")


def load_registry(path: Path) -> list[dict]:
    document = json.loads(path.read_text(encoding="utf-8"))
    datasets = document.get("datasets")
    if not isinstance(datasets, list):
        raise ValueError("Registre invalide: datasets doit être une liste")
    seen = set()
    for item in datasets:
        if not isinstance(item, dict) or REQUIRED - item.keys():
            raise ValueError("Registre invalide: champs requis manquants")
        identifier = item["dataset_id"]
        if not isinstance(identifier, str) or identifier in seen or not re.fullmatch(r"[a-z][a-z0-9_.]*", identifier):
            raise ValueError("Registre invalide: identifiant dupliqué ou mal formé")
        seen.add(identifier)
        if item["object_type"] not in ("table", "view") or item["storage_format"] not in ("delta", "postgresql"):
            raise ValueError("Registre invalide: type ou format inconnu")
        for field in ("producers", "sources", "partition_columns"):
            if not isinstance(item[field], list) or not all(isinstance(v, str) for v in item[field]):
                raise ValueError(f"Registre invalide: {field}")
        for field in ("contains_personal_data", "pseudonymized"):
            if not isinstance(item[field], bool):
                raise ValueError(f"Registre invalide: {field}")
        location = item["location"]
        if not isinstance(location, str) or not (DELTA_PATH.fullmatch(location) if item["storage_format"] == "delta" else BI_LOCATION.fullmatch(location)):
            raise ValueError("Registre invalide: emplacement")
    return datasets


def normalize_columns(columns) -> list[dict]:
    """Normalise les colonnes Spark ou les tuples information_schema."""
    result = []
    for position, column in enumerate(columns, 1):
        if isinstance(column, tuple):
            name, data_type, nullable = column
        else:
            name, data_type, nullable = column.name, column.dataType.simpleString(), column.nullable
        result.append({"name": name, "type": data_type, "position": position, "nullable": nullable})
    return result


def empty_technical() -> dict:
    return {
        "columns": None, "partition_columns": None, "size_bytes": None,
        "file_count": None, "last_modified_at": None, "delta_version": None,
        "last_commit_at": None, "last_operation": None, "row_count": None,
        "row_count_accuracy": "unavailable", "object_type": None,
    }


def safe_error(exc: Exception) -> str:
    """N'expose ni message de pilote, ni URL, ni identifiants."""
    return f"metadata_collection_failed:{type(exc).__name__}"


def _iso(value):
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).isoformat() if value.tzinfo else value.replace(tzinfo=timezone.utc).isoformat()
    return str(value)


def collect_delta(spark, item: dict) -> tuple[dict, str]:
    path = item["location"]
    if not DELTA_PATH.fullmatch(path):
        raise ValueError("Invalid Delta path")
    technical = empty_technical()
    errors = []
    try:
        technical["columns"] = normalize_columns(spark.read.format("delta").load(path).schema.fields)
    except Exception as exc:
        errors.append(safe_error(exc))
    try:
        detail = spark.sql(f"DESCRIBE DETAIL delta.`{path}`").first().asDict()
        technical.update(partition_columns=detail.get("partitionColumns"), size_bytes=detail.get("sizeInBytes"),
                         file_count=detail.get("numFiles"), last_modified_at=_iso(detail.get("lastModified")),
                         object_type="table")
    except Exception as exc:
        errors.append(safe_error(exc))
    try:
        history = spark.sql(f"DESCRIBE HISTORY delta.`{path}` LIMIT 1").first()
        if history:
            row = history.asDict()
            technical.update(delta_version=row.get("version"), last_commit_at=_iso(row.get("timestamp")),
                             last_operation=row.get("operation"))
    except Exception as exc:
        errors.append(safe_error(exc))
    return technical, "success" if not errors else ("partial" if technical["columns"] is not None or technical["delta_version"] is not None else "error")


def collect_bi(connection, item: dict) -> tuple[dict, str]:
    relation = BI_LOCATION.fullmatch(item["location"]).group(1)
    technical = empty_technical()
    errors = []
    try:
        with connection.cursor() as cursor:
            cursor.execute("SELECT table_type FROM information_schema.tables WHERE table_schema='public' AND table_name=%s", (relation,))
            row = cursor.fetchone()
            if row is None:
                raise LookupError("Relation missing")
            technical["object_type"] = "view" if row[0] == "VIEW" else "table"
            if technical["object_type"] != item["object_type"]:
                raise ValueError("Object type mismatch")
            cursor.execute("SELECT column_name, data_type, is_nullable FROM information_schema.columns WHERE table_schema='public' AND table_name=%s ORDER BY ordinal_position", (relation,))
            technical["columns"] = normalize_columns([(name, typ, nullable == "YES") for name, typ, nullable in cursor.fetchall()])
            technical["partition_columns"] = []  # Les objets BI déclarés ne sont pas partitionnés.
            if technical["object_type"] == "table":
                cursor.execute("SELECT pg_total_relation_size(to_regclass(%s))", (f"public.{relation}",))
                technical["size_bytes"] = cursor.fetchone()[0]
                cursor.execute("SELECT n_live_tup FROM pg_stat_user_tables WHERE schemaname='public' AND relname=%s", (relation,))
                estimate = cursor.fetchone()
                technical["row_count"] = estimate[0] if estimate else None
                technical["row_count_accuracy"] = "estimated" if estimate else "unavailable"
    except Exception as exc:
        errors.append(safe_error(exc))
    return technical, "success" if not errors else ("partial" if technical["columns"] is not None else "error")


def collect_snapshot(registry: list[dict], *, layer=None, dataset_id=None, spark=None, connection=None) -> dict:
    selected = [item for item in registry if (layer is None or item["layer"] == layer) and (dataset_id is None or item["dataset_id"] == dataset_id)]
    if not selected:
        raise ValueError("Aucun objet ne correspond aux filtres")
    results = []
    for item in selected:
        try:
            if item["storage_format"] == "delta":
                if spark is None:
                    raise RuntimeError("Spark unavailable")
                technical, status = collect_delta(spark, item)
            else:
                if connection is None:
                    raise RuntimeError("PostgreSQL unavailable")
                technical, status = collect_bi(connection, item)
            error = None if status == "success" else "metadata_collection_incomplete"
        except Exception as exc:
            technical, status, error = empty_technical(), "error", safe_error(exc)
        results.append({"dataset_id": item["dataset_id"], "declarative": item, "technical": technical,
                        "status": status, "error": error})
    counts = Counter(row["status"] for row in results)
    return {"collected_at_utc": datetime.now(timezone.utc).isoformat(), "datasets": results,
            "summary": {"total": len(results), "success": counts["success"], "partial": counts["partial"],
                        "error": counts["error"], "anomalies": [row["dataset_id"] for row in results if row["status"] != "success"]}}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--registry", type=Path, default=Path(__file__).with_name("datasets.json"))
    parser.add_argument("--output", type=Path, default=Path("metadata_snapshot.json"))
    parser.add_argument("--layer")
    parser.add_argument("--dataset-id")
    args = parser.parse_args()
    registry = load_registry(args.registry)
    selected = [item for item in registry if (not args.layer or item["layer"] == args.layer) and (not args.dataset_id or item["dataset_id"] == args.dataset_id)]
    if not selected:
        parser.error("Aucun objet ne correspond aux filtres")
    spark = connection = None
    try:
        if any(item["storage_format"] == "delta" for item in selected):
            from pyspark.sql import SparkSession
            spark = SparkSession.builder.appName("FraudAnalytics-Metadata-Catalog").getOrCreate()
        if any(item["storage_format"] == "postgresql" for item in selected):
            import psycopg2
            connection = psycopg2.connect(host=os.getenv("BI_DB_HOST", "postgres"), port=os.getenv("BI_DB_PORT", "5432"),
                                           dbname=os.getenv("BI_DB_NAME", "fraudanalytics_bi"),
                                           user=os.environ["BI_READ_USER"], password=os.environ["BI_READ_PASSWORD"],
                                           connect_timeout=10)
            connection.set_session(readonly=True, autocommit=True)
        snapshot = collect_snapshot(registry, layer=args.layer, dataset_id=args.dataset_id, spark=spark, connection=connection)
        args.output.write_text(json.dumps(snapshot, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(snapshot["summary"]))
    finally:
        if connection is not None:
            connection.close()
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    main()
