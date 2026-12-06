from __future__ import annotations

import os
import shutil
import time

import pytest

# Collected timestamps are converted with the local zone; keep tests deterministic.
os.environ["TZ"] = "UTC"
time.tzset()
# Avoid hostname lookups in sandboxed CI containers.
os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")


def _java_available() -> bool:
    if os.environ.get("JAVA_HOME"):
        return True
    return shutil.which("java") is not None


@pytest.fixture(scope="session")
def spark():
    """Local SparkSession shared by all Spark tests; skipped when no JVM is installed."""
    pyspark = pytest.importorskip("pyspark")
    if not _java_available():
        pytest.skip("Java runtime not available; Spark tests skipped")
    from pyspark.sql import SparkSession

    assert pyspark.__version__.startswith("3.5")
    session = (
        SparkSession.builder.master("local[2]")
        .appName("ecom-pipeline-tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
