"""Descarga los JARs de Delta y Kafka durante el docker build.

Así el contenedor arranca sin depender de Maven Central en tiempo de ejecución.
"""

from .job import build_spark

if __name__ == "__main__":
    spark = build_spark("warmup")
    spark.range(1).count()
    spark.stop()
    print("JARs listos")
