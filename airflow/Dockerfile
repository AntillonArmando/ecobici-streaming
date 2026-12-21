# Contexto de build: raíz del repo (necesita airflow/ y spark/src)
FROM apache/airflow:3.4.1-python3.12

USER root
# Java 17 para correr los batch de Spark (calidad, OPTIMIZE, VACUUM) dentro del worker.
# Se copia de la imagen oficial de Temurin en vez de usar apt-get: no depende de
# los mirrors de Debian y es más rápido.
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
# Constraints oficiales de Airflow: fijan sus ~750 dependencias para que pip no
# pase minutos (u horas) probando combinaciones, y no cambie la versión de Airflow
ARG AIRFLOW_VERSION=3.4.1
ARG PYTHON_VERSION=3.12
RUN pip install --no-cache-dir \
      "apache-airflow==${AIRFLOW_VERSION}" pyspark==3.5.3 delta-spark==3.2.1 \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

COPY --chown=airflow:0 spark/src /opt/ecobici/src
COPY --chown=airflow:0 airflow/dags /opt/airflow/dags

# JARs de Delta y Kafka en el build; permisos de grupo para correr con cualquier UID del grupo 0
RUN python -m ecobici_spark.warmup && chmod -R g+rwX /opt/ivy
