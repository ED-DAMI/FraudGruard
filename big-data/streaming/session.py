from __future__ import annotations

import sys
import os
from pathlib import Path

from pyspark.sql import SparkSession

from . import KAFKA_CONNECTOR


def create_spark_session(
    app_name: str = "fraudguard-t07",
    include_kafka: bool = False,
    master: str | None = None,
) -> SparkSession:
    module_root = str(Path(__file__).resolve().parents[1])
    current_pythonpath = os.environ.get("PYTHONPATH", "")
    pythonpath_entries = [entry for entry in current_pythonpath.split(os.pathsep) if entry]
    if module_root not in pythonpath_entries:
        pythonpath_entries.insert(0, module_root)
    os.environ["PYTHONPATH"] = os.pathsep.join(pythonpath_entries)
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
    )
    spark_local_dir = os.environ.get("FRAUDGUARD_SPARK_LOCAL_DIR")
    ivy_cache = os.environ.get("FRAUDGUARD_IVY_CACHE")
    if spark_local_dir:
        builder = builder.config("spark.local.dir", spark_local_dir)
    if ivy_cache:
        builder = builder.config("spark.jars.ivy", ivy_cache)
    selected_master = master or os.environ.get("FRAUDGUARD_SPARK_MASTER")
    if selected_master:
        builder = builder.master(selected_master)
    if include_kafka:
        builder = builder.config("spark.jars.packages", KAFKA_CONNECTOR)
    return builder.getOrCreate()
