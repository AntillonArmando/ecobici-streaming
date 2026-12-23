# Build context: repo root (needs airflow/ and spark/src)
FROM apache/airflow:3.4.1-python3.12

USER root
# Java 17 runs the Spark batch jobs (quality, OPTIMIZE, VACUUM) inside the worker.
# Copied from the official Temurin image instead of apt-get: faster, and it does
# not depend on the Debian mirrors.
COPY --from=eclipse-temurin:17-jre /opt/java/openjdk /opt/java
RUN mkdir -p /opt/ivy /opt/airflow/db \
 && chown -R airflow:0 /opt/ivy /opt/airflow/db \
 && chmod -R g+rwX /opt/ivy /opt/airflow/db

ENV JAVA_HOME=/opt/java \
    PATH="/opt/java/bin:${PATH}" \
    IVY_HOME=/opt/ivy \
    DATA_ROOT=/data \
    TZ=UTC \
    PYTHONPATH=/opt/ecobici/src

USER airflow
# Official Airflow constraints: they pin its ~750 dependencies so pip does not spend
# minutes (or hours) trying combinations, and cannot change the Airflow version
ARG AIRFLOW_VERSION=3.4.1
ARG PYTHON_VERSION=3.12
RUN pip install --no-cache-dir \
      "apache-airflow==${AIRFLOW_VERSION}" pyspark==3.5.3 delta-spark==3.2.1 \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

COPY --chown=airflow:0 spark/src /opt/ecobici/src
COPY --chown=airflow:0 airflow/dags /opt/airflow/dags

# Fetch the Delta and Kafka JARs at build time; group permissions allow any UID in group 0
RUN python -m ecobici_spark.warmup && chmod -R g+rwX /opt/ivy
