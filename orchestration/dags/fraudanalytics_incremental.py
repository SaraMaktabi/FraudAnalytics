"""Orchestration incrémentale Bronze Streaming vers Gold."""

import os
from datetime import timedelta

import boto3
import pendulum
from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator


SPARK_POOL = "fraudanalytics_spark"
FINAL_MLFLOW_RUN_ID = "162368e297954e06aca40d746c04a158"
SPARK_DEFAULTS = {
    "conn_id": "spark_default", "deploy_mode": "client", "num_executors": 1,
    "executor_cores": 1, "executor_memory": "1g", "driver_memory": "1g",
    "pool": SPARK_POOL,
}


def _labels_available() -> None:
    client = boto3.client("s3", endpoint_url=os.environ.get("MLFLOW_S3_ENDPOINT_URL", "http://minio:9000"))
    missing = []
    for prefix in ("labels_batch/", "labels_stream/"):
        if not client.list_objects_v2(Bucket="silver", Prefix=prefix, MaxKeys=1).get("Contents"):
            missing.append(f"s3a://silver/{prefix}")
    if missing:
        raise AirflowException("Mise à jour Gold bloquée : labels Silver absents : " + ", ".join(missing))


def spark_task(task_id: str, application: str, args: tuple[str, ...] = (), timeout: int = 3600):
    return SparkSubmitOperator(
        task_id=task_id, application=application, application_args=list(args),
        name=f"fraudanalytics-{task_id}", execution_timeout=timedelta(seconds=timeout),
        verbose=False, **SPARK_DEFAULTS,
    )


with DAG(
    dag_id="fraudanalytics_incremental",
    schedule=None,
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args={"retries": 0},
    tags=["fraudanalytics", "incremental", "streaming"],
) as dag:
    ingest_stream = spark_task("ingest_stream_available", "/opt/project/ingestion/streaming/ingest_stream.py", ("--mode", "available"), timeout=3600)
    silver_stream = spark_task("process_silver_stream_available", "/opt/project/processing/silver/process_stream.py", ("--mode", "available"), timeout=3600)
    gold_stream = spark_task("process_gold_stream_available", "/opt/project/processing/gold/process_stream.py", ("--mode", "available"), timeout=3600)
    labels_gate = PythonOperator(task_id="check_silver_labels_available", python_callable=_labels_available, pool=SPARK_POOL)
    update_labels = spark_task("update_gold_labels", "/opt/project/processing/gold/update_labels.py", ("--branch", "all"), timeout=1800)
    rebuild_cube = spark_task("rebuild_gold_cube", "/opt/project/processing/gold/build_cube.py", timeout=3600)
    publish_bi = spark_task(
        "publish_bi",
        "/opt/project/dashboards/superset/publish_bi.py",
        ("--final-run-id", FINAL_MLFLOW_RUN_ID),
        timeout=300,
    )

    ingest_stream >> silver_stream >> gold_stream >> labels_gate >> update_labels >> rebuild_cube >> publish_bi
