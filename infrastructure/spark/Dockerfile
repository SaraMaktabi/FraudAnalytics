FROM python:3.11-slim-bookworm

ARG SPARK_VERSION=3.5.9
ARG HADOOP_PROFILE=hadoop3

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    SPARK_HOME=/opt/spark \
    PATH=/opt/spark/bin:/opt/spark/sbin:$PATH \
    PYSPARK_PYTHON=/usr/local/bin/python \
    PYSPARK_DRIVER_PYTHON=/usr/local/bin/python \
    PYTHONUNBUFFERED=1

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
       curl ca-certificates openjdk-17-jre-headless procps bash \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /opt \
    && curl -fsSL "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-${HADOOP_PROFILE}.tgz" \
       | tar -xz -C /opt \
    && mv "/opt/spark-${SPARK_VERSION}-bin-${HADOOP_PROFILE}" "$SPARK_HOME" \
    && python -m pip install --no-cache-dir --upgrade \
       "pyspark==${SPARK_VERSION}" "delta-spark==3.2.0" \
       "great-expectations==1.3.2" "psycopg2-binary==2.9.9" \
       "mlflow==2.17.2" "boto3==1.35.76" \
    && python --version \
    && java -version \
    && "$SPARK_HOME/bin/spark-submit" --version

WORKDIR /opt/project

COPY infrastructure/spark/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
COPY infrastructure/spark/metrics.properties /opt/spark/conf/metrics.properties

CMD ["bash"]
