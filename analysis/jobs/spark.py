"""Local Spark session with the settings every analysis job relies on."""

from __future__ import annotations

import os

from pyspark.sql import SparkSession


def session(shuffle_partitions: int = 16, driver_memory: str = "4g") -> SparkSession:
    """A local session in UTC.

    UTC matters: ``to_date(ts)`` and date-to-timestamp casts follow the
    session time zone, and every date boundary in the analysis (as-of days,
    the pre-period) is a UTC midnight like the sink's ``date=`` partitions.
    ``ABP_SPARK_DRIVER_MEMORY`` overrides ``driver_memory`` (the full Criteo
    dataset, 14M units, needs 8g).
    """
    driver_memory = os.environ.get("ABP_SPARK_DRIVER_MEMORY", driver_memory)
    master = os.environ.get("ABP_SPARK_MASTER", "local[*]")
    spark = (
        SparkSession.Builder()
        .master(master)
        .appName("abplatform-analysis")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC")
        .config("spark.executor.extraJavaOptions", "-Duser.timezone=UTC")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.driver.memory", driver_memory)
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark
