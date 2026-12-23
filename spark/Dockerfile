FROM python:3.11-slim-bookworm

# Java 17 for Spark 3.5; procps because Spark's scripts call "ps"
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

# Unprivileged user. /data is created here so the volume inherits its owner.
RUN useradd --create-home --uid 10001 app \
 && mkdir -p /opt/ivy /data \
 && chown -R app:app /opt/ivy /data
USER app

# Download the Delta and Kafka JARs once, at build time
RUN python -m ecobici_spark.warmup

CMD ["python", "-m", "ecobici_spark"]
