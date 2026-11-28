FROM apache/kafka:3.9.1

USER root
ARG JMX_EXPORTER_VERSION=1.0.1
ARG JMX_EXPORTER_SHA256=7d61f737fd661610ccc14aea79764faa1ea94a340cbc8f0029b3d2edea3d80c1
RUN mkdir -p /opt/jmx \
    && wget -q "https://repo.maven.apache.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/${JMX_EXPORTER_VERSION}/jmx_prometheus_javaagent-${JMX_EXPORTER_VERSION}.jar" \
       -O /opt/jmx/jmx_prometheus_javaagent.jar \
    && echo "${JMX_EXPORTER_SHA256}  /opt/jmx/jmx_prometheus_javaagent.jar" | sha256sum -c - \
    && chmod 0644 /opt/jmx/jmx_prometheus_javaagent.jar
COPY infrastructure/kafka/jmx-exporter.yml /opt/jmx/kafka.yml
