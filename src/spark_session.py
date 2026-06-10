"""SparkSession factory for the project.

Kept in one place so every notebook builds the session with the same config.
On a real cluster, set ``shuffle_partitions`` to roughly 2x the total cores.

``packages`` pulls Spark packages from Maven when the session is built, e.g.
``get_spark(packages=["graphframes:graphframes:0.8.3-spark3.5-s_2.12"])`` for
the GraphFrames notebook.
"""

import os
import sys

from pyspark.sql import SparkSession


def get_spark(
    app_name: str = "FlightDelay",
    driver_memory: str = "4g",
    shuffle_partitions: int = 8,
    packages: list[str] | None = None,
) -> SparkSession:
    # Pin the worker and driver interpreters to the one running this process.
    # On Windows the Microsoft Store "python" alias can shadow the real
    # interpreter, and then Spark's Python workers fail to connect back, which
    # breaks RDDs and Python UDFs. setdefault means an externally set
    # PYSPARK_PYTHON (e.g. from the test launcher) still wins.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    builder = (
        SparkSession.builder
        .appName(app_name)
        # Adaptive execution lets Spark re-plan shuffles from runtime stats.
        .config("spark.sql.adaptive.enabled", "true")
        # Kryo serialises shuffle/cache data faster and smaller than Java.
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.driver.memory", driver_memory)
    )
    # Resolve and download these Maven coordinates when the session starts.
    if packages:
        builder = builder.config("spark.jars.packages", ",".join(packages))

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
