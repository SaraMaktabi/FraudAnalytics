FROM apache/airflow:2.10.5-python3.11

ARG SPARK_VERSION=3.5.9
ARG HADOOP_PROFILE=hadoop3

USER root

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    SPARK_HOME=/opt/spark \
    PATH=/opt/spark/bin:/opt/spark/sbin:$PATH \
    PYSPARK_PYTHON=/usr/local/bin/python \
    PYSPARK_DRIVER_PYTHON=/usr/local/bin/python \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/opt/project

RUN sed -i 's|http://deb.debian.org|https://deb.debian.org|g' /etc/apt/sources.list /etc/apt/sources.list.d/*.sources 2>/dev/null || true \
    && apt-get update \
    && apt-get install -y --no-install-recommends \
       ca-certificates curl openjdk-17-jre-headless procps bash \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /opt \
    && curl -fL --retry 8 --retry-all-errors --retry-delay 5 --connect-timeout 30 --max-time 900 \
       -o /tmp/spark.tgz \
       "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-${HADOOP_PROFILE}.tgz" \
    && test -s /tmp/spark.tgz \
    && tar -xzf /tmp/spark.tgz -C /opt \
    && rm -f /tmp/spark.tgz \
    && mv "/opt/spark-${SPARK_VERSION}-bin-${HADOOP_PROFILE}" "$SPARK_HOME"

COPY infrastructure/spark/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
COPY infrastructure/spark/metrics.properties /opt/spark/conf/metrics.properties

# Le scheduler exécute le Driver sous l'utilisateur airflow. Le cache partagé
# doit donc être accessible à cet utilisateur et le Driver doit être joignable
# depuis les executors du cluster standalone.
RUN sed -i 's#/root/.ivy2#/home/airflow/.ivy2#g' /opt/spark/conf/spark-defaults.conf \
    && printf '\nspark.driver.host airflow-scheduler\nspark.driver.bindAddress 0.0.0.0\n' >> /opt/spark/conf/spark-defaults.conf \
    && mkdir -p /home/airflow/.ivy2 \
    && chown -R airflow:root /home/airflow/.ivy2

RUN python -m pip install --no-cache-dir \
       "pyspark==${SPARK_VERSION}" \
       "delta-spark==3.2.0" \
       "great-expectations==1.3.2" \
       "mlflow==2.17.2" \
       "boto3==1.36.3" \
       "botocore==1.36.3" \
       "cloudpickle==2.2.1" \
       "psycopg2-binary==2.9.9" \
       "apache-airflow-providers-apache-spark==4.11.3" \
    && airflow version \
    && python --version \
    && java -version \
    && "$SPARK_HOME/bin/spark-submit" --version \
    && python -c "from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator; print(SparkSubmitOperator.__name__)" \
    && python -c "import mlflow, great_expectations, delta, boto3; print('MLflow/GE/Delta/boto3 imports=available')" \
    && python -m pip check

WORKDIR /opt/project

# Les volumes montés à runtime peuvent remplacer les permissions de l'image.
# airflow-init réapplique donc ces permissions sur les volumes persistants.
RUN mkdir -p /opt/airflow/logs /home/airflow/.ivy2 \
    && chown -R 50000:0 /opt/airflow/logs /home/airflow/.ivy2 \
    && chmod -R g+rwX,o-rwx /opt/airflow/logs /home/airflow/.ivy2

USER airflow

CMD ["bash"]
