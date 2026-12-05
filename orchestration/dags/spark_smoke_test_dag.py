"""Airflow DAG for the Airflow-to-Spark connectivity smoke test."""

from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import (
    SparkSubmitOperator,
)


with DAG(
    dag_id="spark_smoke_test",
    schedule=None,
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 0},
    tags=["infrastructure", "spark"],
) as dag:
    test_spark_connection = SparkSubmitOperator(
        task_id="test_spark_connection",
        conn_id="spark_default",
        application="/opt/project/scripts/spark_smoke_test.py",
        deploy_mode="client",
        num_executors=1,
        executor_cores=1,
        executor_memory="1g",
        driver_memory="1g",
        execution_timeout=timedelta(seconds=180),
        name="fraudanalytics-spark-smoke-test",
        verbose=False,
    )
