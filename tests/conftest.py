"""
Shared pytest fixtures for Spark job tests.

Uses an in-memory Iceberg catalog (SparkCatalog + HadoopCatalog) backed by a
temp directory — no Nessie, no MinIO required.  Tests run fully offline.

The fixture overrides ICEBERG_CATALOG and ICEBERG_WAREHOUSE env vars so that
spark/config.py picks up the test catalog name and warehouse path.
"""

from __future__ import annotations

import os
import tempfile

import pytest


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    """SparkSession with a local Hadoop Iceberg catalog for test isolation."""
    warehouse = str(tmp_path_factory.mktemp("warehouse"))
    cat = "test_catalog"

    os.environ["ICEBERG_CATALOG"]   = cat
    os.environ["ICEBERG_WAREHOUSE"] = warehouse
    # Prevent spark_factory from trying to reach MinIO
    os.environ["MINIO_ENDPOINT"]    = "http://localhost:9999"

    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("stratum-tpch-tests")
        .config("spark.jars.packages",
                "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1")
        .config(f"spark.sql.catalog.{cat}",
                "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{cat}.type", "hadoop")
        .config(f"spark.sql.catalog.{cat}.warehouse", warehouse)
        .config("spark.sql.defaultCatalog", cat)
        .config("spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.jars.ivy", "/tmp/.ivy2")
        # Suppress verbose Spark logging in test output
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    yield spark
    spark.stop()


@pytest.fixture(autouse=True)
def clean_namespaces(spark):
    """Drop test namespaces before each test to ensure isolation."""
    cat = os.environ.get("ICEBERG_CATALOG", "test_catalog")
    for ns in ("bronze", "silver", "gold", "analytics"):
        try:
            spark.sql(f"DROP NAMESPACE IF EXISTS {cat}.{ns} CASCADE")
        except Exception:
            pass
    yield
