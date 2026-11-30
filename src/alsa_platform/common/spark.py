"""Spark session helpers that behave the same in Fabric and locally."""

from __future__ import annotations

import os


def is_fabric() -> bool:
    """True when running inside a Microsoft Fabric Spark runtime."""
    if os.environ.get("ALSA_FORCE_LOCAL") == "1":
        return False
    try:
        import notebookutils  # noqa: F401  (only present in Fabric / Synapse runtimes)

        return True
    except ImportError:
        return False


def get_spark(app_name: str = "alsa-platform"):
    from pyspark.sql import SparkSession

    active = SparkSession.getActiveSession()
    if active is not None:
        return active
    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("ALSA_SPARK_MASTER", "local[2]"))
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
    )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def apply_fabric_tuning(spark) -> None:
    """Session settings we standardise on in Fabric (V-Order + optimised writes for Direct Lake)."""
    for key, value in {
        "spark.sql.parquet.vorder.default": "true",
        "spark.microsoft.delta.optimizeWrite.enabled": "true",
        "spark.microsoft.delta.optimizeWrite.binSize": "1g",
        "spark.sql.session.timeZone": "UTC",
    }.items():
        spark.conf.set(key, value)
