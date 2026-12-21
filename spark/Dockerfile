FROM python:3.11-slim-bookworm

# Java 17 para Spark 3.5; procps porque los scripts de Spark usan "ps"
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/* \
 && ln -s "$(dirname "$(dirname "$(readlink -f "$(which java)")")")" /opt/java

ENV JAVA_HOME=/opt/java \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    IVY_HOME=/opt/ivy \
    DATA_ROOT=/data

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY src/ ./src/

# Usuario sin privilegios. /data se crea aquí para que el volumen herede el dueño.
RUN useradd --create-home --uid 10001 app \
 && mkdir -p /opt/ivy /data \
 && chown -R app:app /opt/ivy /data
USER app

# Descarga los JARs de Delta y Kafka una sola vez, en el build
RUN python -m ecobici_spark.warmup

CMD ["python", "-m", "ecobici_spark"]
