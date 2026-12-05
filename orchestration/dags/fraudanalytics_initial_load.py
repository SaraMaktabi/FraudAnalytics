"""Orchestration déclarative du chargement historique FraudAnalytics.

Le chargement est volontairement bloqué si les branches Streaming nécessaires
ou une table de sortie déjà validée sont présentes.
"""

import json
import os
from pathlib import Path
from datetime import timedelta
from urllib.request import urlopen

import boto3
import pendulum
from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator


SPARK_POOL = "fraudanalytics_spark"
SPARK_DEFAULTS = {
    "conn_id": "spark_default",
    "deploy_mode": "client",
    "num_executors": 1,
    "executor_cores": 1,
    "executor_memory": "1g",
    "driver_memory": "1g",
    "pool": SPARK_POOL,
}


def _s3():
    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("MLFLOW_S3_ENDPOINT_URL", "http://minio:9000"),
    )


def _has_prefix(bucket: str, prefix: str) -> bool:
    return bool(_s3().list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=1).get("Contents"))


def check_initial_load_safe() -> None:
    outputs = (
        ("bronze", "mcc/"), ("bronze", "cards/"), ("bronze", "users/"),
        ("bronze", "transactions_batch/"), ("bronze", "labels_batch/"),
        ("bronze", "transactions_stream/"), ("bronze", "labels_stream/"),
        ("silver", "mcc/"), ("silver", "cards/"), ("silver", "users/"),
        ("silver", "transactions_batch/"), ("silver", "labels_batch/"),
        ("silver", "transactions_stream/"), ("silver", "labels_stream/"),
        ("gold", "dim_date/"), ("gold", "dim_customer/"),
        ("gold", "dim_card/"), ("gold", "dim_mcc/"),
        ("gold", "fact_transactions/"), ("gold", "cube_fraud/"),
    )
    existing = [f"s3a://{bucket}/{prefix}" for bucket, prefix in outputs if _has_prefix(bucket, prefix)]
    if existing:
        raise AirflowException(
            "Chargement initial bloqué : sorties existantes détectées : "
            + ", ".join(existing)
        )

    checkpoints = (
        ("bronze", "_checkpoints/transactions_stream/"),
        ("silver", "_checkpoints/transactions_stream/"),
        ("gold", "_checkpoints/transactions_stream/"),
    )
    existing_checkpoints = [
        f"s3a://{bucket}/{prefix}"
        for bucket, prefix in checkpoints
        if _has_prefix(bucket, prefix)
    ]
    if existing_checkpoints:
        raise AirflowException(
            "Chargement initial bloqué : checkpoints existants détectés : "
            + ", ".join(existing_checkpoints)
        )

    required_files = (
        "/opt/project/data/raw/mcc_codes.json",
        "/opt/project/data/raw/cards_data.csv",
        "/opt/project/data/raw/users_data.csv",
        "/opt/project/data/prepared/transactions.csv",
        "/opt/project/data/prepared/train_fraud_labels.csv",
    )
    missing_files = [path for path in required_files if not Path(path).is_file()]
    if missing_files:
        raise AirflowException(
            "Chargement initial bloqué : sources absentes : "
            + ", ".join(missing_files)
        )


def check_streaming_prerequisites() -> None:
    """Vérifie Kafka Connect sans créer de topic ni lancer le simulateur.

    La présence d'événements dans le topic Kafka reste une précondition externe :
    Kafka Connect peut être RUNNING tout en ayant un topic vide. Dans ce cas,
    l'ingestion available doit être considérée comme non exécutable.
    """
    try:
        with urlopen(
            "http://kafka-connect:8083/connectors/"
            "fraud-transactions-connector/status",
            timeout=5,
        ) as response:
            status = json.load(response)
    except Exception as exc:
        raise AirflowException(
            "Précondition Streaming impossible à vérifier : Kafka Connect."
        ) from exc

    connector = status.get("connector", {}).get("state")
    tasks = status.get("tasks", [])
    if connector != "RUNNING" or not tasks or any(
        task.get("state") != "RUNNING" for task in tasks
    ):
        raise AirflowException(
            "Précondition Streaming invalide : Debezium doit être RUNNING."
        )


def spark_task(task_id: str, application: str, args: tuple[str, ...] = (), timeout: int = 1800):
    return SparkSubmitOperator(
        task_id=task_id,
        application=application,
        application_args=list(args),
        name=f"fraudanalytics-{task_id}",
        execution_timeout=timedelta(seconds=timeout),
        verbose=False,
        **SPARK_DEFAULTS,
    )


with DAG(
    dag_id="fraudanalytics_initial_load",
    schedule=None,
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args={"retries": 0},
    tags=["fraudanalytics", "initial-load"],
) as dag:
    safety_gate = PythonOperator(
        task_id="check_initial_load_safe",
        python_callable=check_initial_load_safe,
        execution_timeout=timedelta(seconds=120),
        pool=SPARK_POOL,
    )
    ingest_mcc = spark_task("ingest_mcc", "/opt/project/ingestion/batch/ingest_batch.py", ("--dataset", "mcc"))
    ingest_cards = spark_task("ingest_cards", "/opt/project/ingestion/batch/ingest_batch.py", ("--dataset", "cards"))
    ingest_users = spark_task("ingest_users", "/opt/project/ingestion/batch/ingest_batch.py", ("--dataset", "users"))
    ingest_transactions = spark_task("ingest_transactions", "/opt/project/ingestion/batch/ingest_batch.py", ("--dataset", "transactions"))
    ingest_labels = spark_task("ingest_labels", "/opt/project/ingestion/batch/ingest_batch.py", ("--dataset", "labels"))
    streaming_gate = PythonOperator(
        task_id="check_streaming_prerequisites",
        python_callable=check_streaming_prerequisites,
        execution_timeout=timedelta(seconds=120),
        pool=SPARK_POOL,
    )
    ingest_stream = spark_task(
        "ingest_stream_available",
        "/opt/project/ingestion/streaming/ingest_stream.py",
        ("--mode", "available"),
        timeout=2400,
    )
    ingest_labels_stream = spark_task(
        "ingest_labels_stream",
        "/opt/project/ingestion/batch/ingest_batch.py",
        ("--dataset", "labels_stream"),
    )
    silver_references = spark_task("process_silver_references", "/opt/project/processing/silver/process_references.py")
    silver_batch = spark_task("process_silver_batch", "/opt/project/processing/silver/process_batch.py", timeout=3600)
    silver_labels = spark_task("process_silver_labels_batch", "/opt/project/processing/silver/process_labels.py", ("--branch", "batch"))
    silver_stream = spark_task(
        "process_silver_stream_available",
        "/opt/project/processing/silver/process_stream.py",
        ("--mode", "available"),
        timeout=2400,
    )
    silver_labels_stream = spark_task(
        "process_silver_labels_stream",
        "/opt/project/processing/silver/process_labels.py",
        ("--branch", "stream"),
    )
    dimensions = spark_task("build_gold_dimensions", "/opt/project/processing/gold/build_dimensions.py")
    fact = spark_task("build_gold_fact", "/opt/project/processing/gold/build_fact.py", timeout=3600)
    cube = spark_task("build_gold_cube", "/opt/project/processing/gold/build_cube.py", timeout=3600)
    validate_silver = spark_task("validate_silver", "/opt/project/scripts/validate_silver.py", timeout=1800)
    validate_gold = spark_task("validate_gold", "/opt/project/scripts/validate_gold.py", timeout=1800)

    safety_gate >> ingest_mcc >> ingest_cards >> ingest_users >> ingest_transactions >> ingest_labels
    safety_gate >> streaming_gate >> ingest_stream >> ingest_labels_stream
    [ingest_mcc, ingest_cards, ingest_users] >> silver_references
    [ingest_transactions, silver_references] >> silver_batch
    [ingest_labels, silver_batch] >> silver_labels
    [ingest_stream, silver_references] >> silver_stream
    [ingest_labels_stream, silver_stream] >> silver_labels_stream
    [silver_references, silver_labels] >> dimensions
    [silver_batch, silver_labels, silver_stream, silver_labels_stream, dimensions] >> fact
    fact >> cube >> validate_silver >> validate_gold
