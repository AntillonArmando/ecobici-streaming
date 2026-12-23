"""Download the Delta and Kafka JARs during docker build.

The container then starts without depending on Maven Central at runtime.
"""

from .job import build_spark

if __name__ == "__main__":
    spark = build_spark("warmup")
    spark.range(1).count()
    spark.stop()
    print("JARs ready")
