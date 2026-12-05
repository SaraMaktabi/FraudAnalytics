"""DAG ML réutilisable avec modes reuse_existing et full_training."""

from __future__ import annotations

from datetime import timedelta

import mlflow
import pendulum
from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator


SPARK_POOL = "fraudanalytics_spark"
EXPERIMENT_NAME = "FraudAnalytics-FraudDetection-v2"
FEATURES_PATH = "s3a://gold/ml_features"
PREDICTIONS_PATH = "s3a://gold/fraud_predictions"
EXISTING_RUNS = {
    "logistic_regression": "eb91b26990e642ac816da4505fe2b617",
    "random_forest": "36384c74569548959dbaa88842f4fc4b",
    "selection": "7295d698bf8e4e0dbb10ca5620c1a0ff",
    "final_evaluation": "162368e297954e06aca40d746c04a158",
}
SPARK_DEFAULTS = {
    "conn_id": "spark_default",
    "deploy_mode": "client",
    "num_executors": 1,
    "executor_cores": 1,
    "executor_memory": "1g",
    "driver_memory": "1g",
    "pool": SPARK_POOL,
}


def spark_task(task_id: str, application: str, args: tuple[str, ...] = (), timeout: int = 7200):
    return SparkSubmitOperator(
        task_id=task_id,
        application=application,
        application_args=list(args),
        name=f"fraudanalytics-{task_id}",
        execution_timeout=timedelta(seconds=timeout),
        verbose=False,
        **SPARK_DEFAULTS,
    )


def choose_mode(**context):
    conf = context["dag_run"].conf or {}
    mode = conf.get("mode", "reuse_existing")
    if mode == "reuse_existing":
        return "resolve_existing_ml"
    if mode == "full_training":
        if conf.get("confirmation") != "I_UNDERSTAND_FULL_TRAINING":
            raise AirflowException(
                "full_training exige confirmation=I_UNDERSTAND_FULL_TRAINING"
            )
        return "build_ml_features_full"
    raise AirflowException(f"Mode ML inconnu: {mode}")


def resolve_existing_ml(**context) -> dict[str, str]:
    """Valide les références historiques sans sélectionner le dernier run."""
    client = mlflow.MlflowClient("http://mlflow:5000")
    experiment = client.get_experiment_by_name(EXPERIMENT_NAME)
    if experiment is None:
        raise AirflowException(f"Expérience MLflow absente: {EXPERIMENT_NAME}")
    for name, run_id in EXISTING_RUNS.items():
        run = client.get_run(run_id)
        if run.info.experiment_id != experiment.experiment_id or run.info.status != "FINISHED":
            raise AirflowException(f"Run {name} invalide")
    return {**EXISTING_RUNS, "features_path": FEATURES_PATH, "predictions_path": PREDICTIONS_PATH, "delta_version": "0"}


def _run_by_tag(client, experiment_id: str, correlation_id: str, run_name: str):
    runs = client.search_runs(
        [experiment_id],
        filter_string=f"tags.fraudanalytics.correlation_id = '{correlation_id}'",
    )
    matches = [run for run in runs if run.data.tags.get("mlflow.runName") == run_name]
    if len(matches) != 1:
        raise AirflowException(f"Référence MLflow ambiguë pour {run_name}: {len(matches)}")
    return matches[0]


def resolve_training_runs(**context) -> dict[str, str]:
    client = mlflow.MlflowClient("http://mlflow:5000")
    experiment = client.get_experiment_by_name(EXPERIMENT_NAME)
    correlation_id = context["dag_run"].run_id
    result = {}
    for model_name in ("logistic_regression", "random_forest"):
        run = _run_by_tag(client, experiment.experiment_id, correlation_id, f"{model_name}_{correlation_id}")
        if run.data.params.get("model_type") != model_name:
            raise AirflowException(f"Type inattendu pour {model_name}")
        result[model_name] = run.info.run_id
    return result


def resolve_selection_run(**context) -> dict[str, str]:
    client = mlflow.MlflowClient("http://mlflow:5000")
    experiment = client.get_experiment_by_name(EXPERIMENT_NAME)
    correlation_id = context["dag_run"].run_id
    run = _run_by_tag(client, experiment.experiment_id, correlation_id, f"model_selection_{correlation_id}")
    if run.data.params.get("selected_model") not in {"logistic_regression", "random_forest"}:
        raise AirflowException("Modèle sélectionné invalide")
    return {"selection": run.info.run_id}


def resolve_final_run(**context) -> dict[str, str]:
    client = mlflow.MlflowClient("http://mlflow:5000")
    experiment = client.get_experiment_by_name(EXPERIMENT_NAME)
    correlation_id = context["dag_run"].run_id
    run = _run_by_tag(client, experiment.experiment_id, correlation_id, f"final_evaluation_2019_{correlation_id}")
    return {"final_evaluation": run.info.run_id}


with DAG(
    dag_id="fraudanalytics_ml",
    schedule=None,
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args={"retries": 0},
    tags=["fraudanalytics", "machine-learning"],
) as dag:
    mode_gate = BranchPythonOperator(
        task_id="select_ml_mode",
        python_callable=choose_mode,
        execution_timeout=timedelta(seconds=120),
        pool=SPARK_POOL,
    )
    resolve_existing = PythonOperator(
        task_id="resolve_existing_ml",
        python_callable=resolve_existing_ml,
        execution_timeout=timedelta(seconds=120),
        pool=SPARK_POOL,
    )
    reuse_validate = spark_task(
        "validate_existing_ml",
        "/opt/project/scripts/validate_ml.py",
        ("--features-path", "{{ ti.xcom_pull(task_ids='resolve_existing_ml')['features_path'] }}",
         "--predictions-path", "{{ ti.xcom_pull(task_ids='resolve_existing_ml')['predictions_path'] }}",
         "--logistic-regression-run-id", "{{ ti.xcom_pull(task_ids='resolve_existing_ml')['logistic_regression'] }}",
         "--random-forest-run-id", "{{ ti.xcom_pull(task_ids='resolve_existing_ml')['random_forest'] }}",
         "--selection-run-id", "{{ ti.xcom_pull(task_ids='resolve_existing_ml')['selection'] }}",
         "--final-evaluation-run-id", "{{ ti.xcom_pull(task_ids='resolve_existing_ml')['final_evaluation'] }}",
         "--strict-existing-results"),
        timeout=1800,
    )

    full_features_path = "s3a://gold/ml_features/{{ dag_run.run_id }}"
    full_predictions_path = "s3a://gold/fraud_predictions/{{ dag_run.run_id }}"
    correlation = "{{ dag_run.run_id }}"
    build_features_full = spark_task(
        "build_ml_features_full",
        "/opt/project/machine_learning/features/build_features.py",
        ("--source-path", "s3a://gold/fact_transactions",
         "--source-delta-version", "{{ dag_run.conf.get('fact_delta_version', '1') }}",
         "--destination", full_features_path),
        timeout=7200,
    )
    train_logistic = spark_task(
        "train_logistic_regression",
        "/opt/project/machine_learning/training/train.py",
        ("--model", "logistic_regression", "--features-path", full_features_path,
         "--delta-version", "0", "--run-name", "logistic_regression_{{ dag_run.run_id }}",
         "--correlation-id", correlation),
        timeout=7200,
    )
    train_forest = spark_task(
        "train_random_forest",
        "/opt/project/machine_learning/training/train.py",
        ("--model", "random_forest", "--features-path", full_features_path,
         "--delta-version", "0", "--run-name", "random_forest_{{ dag_run.run_id }}",
         "--correlation-id", correlation),
        timeout=7200,
    )
    resolve_runs = PythonOperator(
        task_id="resolve_training_runs",
        python_callable=resolve_training_runs,
        execution_timeout=timedelta(seconds=120),
        pool=SPARK_POOL,
    )
    select_model = spark_task(
        "select_model",
        "/opt/project/machine_learning/training/select_model.py",
        ("--logistic-run-id", "{{ ti.xcom_pull(task_ids='resolve_training_runs')['logistic_regression'] }}",
         "--random-forest-run-id", "{{ ti.xcom_pull(task_ids='resolve_training_runs')['random_forest'] }}",
         "--features-path", full_features_path, "--delta-version", "0",
         "--run-name", "model_selection_{{ dag_run.run_id }}", "--correlation-id", correlation),
        timeout=1800,
    )
    resolve_selection = PythonOperator(
        task_id="resolve_selection_run",
        python_callable=resolve_selection_run,
        execution_timeout=timedelta(seconds=120),
        pool=SPARK_POOL,
    )
    evaluate_final = spark_task(
        "evaluate_final_2019",
        "/opt/project/machine_learning/training/evaluate_final.py",
        ("--selection-run-id", "{{ ti.xcom_pull(task_ids='resolve_selection_run')['selection'] }}",
         "--features-path", full_features_path, "--delta-version", "0",
         "--run-name", "final_evaluation_2019_{{ dag_run.run_id }}", "--correlation-id", correlation),
        timeout=1800,
    )
    resolve_final = PythonOperator(
        task_id="resolve_final_run",
        python_callable=resolve_final_run,
        execution_timeout=timedelta(seconds=120),
        pool=SPARK_POOL,
    )
    predict = spark_task(
        "predict_all_transactions",
        "/opt/project/machine_learning/inference/predict.py",
        ("--selection-run-id", "{{ ti.xcom_pull(task_ids='resolve_selection_run')['selection'] }}",
         "--features-path", full_features_path, "--delta-version", "0",
         "--destination", full_predictions_path),
        timeout=7200,
    )
    validate_full = spark_task(
        "validate_full_training_ml",
        "/opt/project/scripts/validate_ml.py",
        ("--features-path", full_features_path, "--predictions-path", full_predictions_path,
         "--logistic-regression-run-id", "{{ ti.xcom_pull(task_ids='resolve_training_runs')['logistic_regression'] }}",
         "--random-forest-run-id", "{{ ti.xcom_pull(task_ids='resolve_training_runs')['random_forest'] }}",
         "--selection-run-id", "{{ ti.xcom_pull(task_ids='resolve_selection_run')['selection'] }}",
         "--final-evaluation-run-id", "{{ ti.xcom_pull(task_ids='resolve_final_run')['final_evaluation'] }}"),
        timeout=1800,
    )

    mode_gate >> [resolve_existing, build_features_full]
    resolve_existing >> reuse_validate
    build_features_full >> train_logistic >> train_forest >> resolve_runs >> select_model
    select_model >> resolve_selection >> evaluate_final >> resolve_final >> predict >> validate_full
