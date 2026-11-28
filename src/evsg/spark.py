"""One place that creates the SparkSession, so every job uses the same settings."""
from __future__ import annotations

import os
import sys
from pathlib import Path


def get_spark(app_name: str = "evsg", shuffle_partitions: int = 4):
    from pyspark.sql import SparkSession

    # Python workers must use the same interpreter and be able to import this package (needed for UDFs).
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    src_dir = str(Path(__file__).resolve().parents[1])
    parts = [p for p in os.environ.get("PYTHONPATH", "").split(os.pathsep) if p]
    if src_dir not in parts:
        os.environ["PYTHONPATH"] = os.pathsep.join([src_dir, *parts])

    spark = (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("EVSG_SPARK_MASTER", "local[*]"))
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.driver.memory", os.environ.get("EVSG_SPARK_DRIVER_MEMORY", "2g"))
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark
