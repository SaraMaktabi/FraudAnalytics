"""Persistance durable et publication des modèles Spark dans MLflow."""

from __future__ import annotations

import mlflow
from pyspark.ml.pipeline import PipelineModel


MODEL_ROOT = "s3a://mlartifacts/spark-models"


def save_spark_model(model: PipelineModel, run_id: str) -> str:
    """Sauvegarde native dans MinIO et enregistre l'URI dans MLflow."""

    model_uri = f"{MODEL_ROOT}/{run_id}/model"
    model.write().save(model_uri)
    mlflow.log_param("model_uri", model_uri)
    mlflow.set_tag("model_format", "spark_pipeline")
    return model_uri


def load_spark_model(model_uri: str) -> PipelineModel:
    """Recharge un PipelineModel depuis son URI S3A natif Spark."""

    return PipelineModel.load(model_uri)


''' Legacy MLflow publication code retained as documentation only.

def _configure_s3a_default_filesystem(dfs_tmpdir: str) -> None:
    """Configure le FileSystem Hadoop utilisé par MLflow Spark."""

    parsed = urlparse(dfs_tmpdir)
    if parsed.scheme != "s3a" or not parsed.netloc:
        return

    spark = SparkSession.getActiveSession()
    if spark is None:
        raise RuntimeError("Une SparkSession active est requise pour publier le modèle.")

    configuration = spark.sparkContext._jsc.hadoopConfiguration()
    configuration.set("fs.defaultFS", f"s3a://{parsed.netloc}")
    configuration.set("fs.s3a.endpoint", "http://minio:9000")
    configuration.set("fs.s3a.path.style.access", "true")
    configuration.set("fs.s3a.connection.ssl.enabled", "false")
    configuration.set(
        "fs.s3a.aws.credentials.provider",
        "com.amazonaws.auth.EnvironmentVariableCredentialsProvider",
    )


def _remove_hadoop_sidecars(local_dir: Path) -> None:
    """Supprime les fichiers CRC locaux, inutiles dans un artefact MLflow."""

    for sidecar in local_dir.rglob("*.crc"):
        sidecar.unlink()


def publish_spark_model(
    model,
    run_id: str,
    dfs_tmpdir: str = "s3a://gold/_mlflow_tmp",
    artifact_path: str = "model",
    persist_recovery: bool = True,
) -> str:
    """Sauvegarde un PipelineModel dans S3A puis le publie dans le run actif."""

    _configure_s3a_default_filesystem(dfs_tmpdir)
    recovery_path = f"s3a://gold/_models/recovery/{run_id}"
    if persist_recovery:
        model.write().overwrite().save(recovery_path)

    local_dir = Path(
        tempfile.mkdtemp(prefix=f"fraudanalytics-model-{run_id}-")
    )

    try:
        raise RuntimeError(
            "La publication native MLflow est désactivée; utilisez save_spark_model."
        )
        """mlflow.spark.save_model(
            model,
            path=str(local_dir),
            dfs_tmpdir=dfs_tmpdir,
        )"""
        _remove_hadoop_sidecars(local_dir)
        mlflow.log_artifacts(str(local_dir), artifact_path=artifact_path)
    finally:
        shutil.rmtree(local_dir, ignore_errors=True)

    return recovery_path


def load_published_spark_model(
    model_uri: str,
    dfs_tmpdir: str = "s3a://gold/_mlflow_tmp",
):
    """Recharge un modèle Spark publié par MLflow avec un staging S3A."""

    _configure_s3a_default_filesystem(dfs_tmpdir)
    return PipelineModel.load(model_uri)


def load_recovery_spark_model(
    recovery_path: str,
    dfs_tmpdir: str = "s3a://gold/_mlflow_tmp",
):
    """Recharge un PipelineModel Spark depuis sa sauvegarde S3A durable."""

    _configure_s3a_default_filesystem(dfs_tmpdir)
    return PipelineModel.load(recovery_path)
'''
