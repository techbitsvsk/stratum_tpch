"""
SparkSession factory for the TPC-H Nessie/Iceberg platform.

Design decisions:
  - Nessie REST catalog (Nessie 0.99+ exposes the Iceberg REST spec at /iceberg)
    is preferred over the legacy NessieCatalog catalog-impl.  The REST type
    ships inside iceberg-spark-runtime — no additional JAR required.
  - S3A filesystem is configured for MinIO (path-style access, no SSL).
  - All credentials come from SparkPipelineConfig (env vars), never hardcoded.
  - The session is created once per JVM process (getOrCreate) so repeated calls
    inside the same Airflow task return the cached session.

Adapted from cloud_agnostic_project/spark_factory.py.
"""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

from spark.config import SparkPipelineConfig

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

# Pre-downloaded JARs live in /opt/spark-jars/ (placed there by the Dockerfile).
# Using spark.jars (not spark.jars.packages) avoids any Maven download at runtime.
_JARS_DIR = os.environ.get("SPARK_JARS_DIR", "/opt/spark-jars")


def _spark_jars() -> str:
    jar_files = [
        "iceberg-spark-runtime.jar",  # Iceberg + Nessie REST catalog (shaded fat JAR)
        "iceberg-aws-bundle.jar",     # S3FileIO with AWS SDK v2 — no hadoop-aws needed
    ]
    return ",".join(f"{_JARS_DIR}/{j}" for j in jar_files)


def create_spark_session(cfg: SparkPipelineConfig, app_name: str = "tpch-spark") -> "SparkSession":
    """Return a fully configured SparkSession with Nessie REST catalog + S3FileIO/MinIO.

    All S3 I/O goes through Iceberg's S3FileIO (AWS SDK v2 from iceberg-aws-bundle).
    Raw Parquet for bronze ingest is downloaded via boto3 to /tmp before Spark reads it,
    so no hadoop-aws / SDK v1 is needed and there is no dual-SDK classpath conflict.
    """
    from pyspark.sql import SparkSession

    cat = cfg.iceberg_catalog

    builder = (
        SparkSession.builder
        .master("local[*]")
        .appName(app_name)
        .config("spark.jars", _spark_jars())

        # ── Nessie REST catalog ────────────────────────────────────────────────
        .config(f"spark.sql.catalog.{cat}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{cat}.type", "rest")
        .config(f"spark.sql.catalog.{cat}.uri", cfg.nessie_uri)
        .config(f"spark.sql.catalog.{cat}.warehouse", cfg.iceberg_warehouse)
        .config("spark.sql.defaultCatalog", cat)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.iceberg.handle-timestamp-without-timezone", "true")

        # ── S3FileIO credentials for Iceberg catalog (AWS SDK v2) ─────────────
        # These are used by iceberg-aws-bundle's S3FileIO when writing data files.
        # Raw Parquet reads use local /tmp paths (downloaded via boto3), not S3.
        .config(f"spark.sql.catalog.{cat}.s3.endpoint", cfg.minio_endpoint)
        .config(f"spark.sql.catalog.{cat}.s3.access-key-id", cfg.minio_access_key)
        .config(f"spark.sql.catalog.{cat}.s3.secret-access-key", cfg.minio_secret_key)
        .config(f"spark.sql.catalog.{cat}.s3.path-style-access", "true")

        # ── Spark tuning ───────────────────────────────────────────────────────
        .config("spark.driver.memory",              cfg.driver_memory)
        .config("spark.executor.memory",            cfg.executor_memory)
        .config("spark.driver.memoryOverhead",      cfg.memory_overhead)
        .config("spark.executor.memoryOverhead",    cfg.memory_overhead)
        .config("spark.sql.shuffle.partitions",     str(cfg.shuffle_partitions))
        .config("spark.sql.adaptive.enabled",       "true")
        .config("spark.sql.autoBroadcastJoinThreshold", "5m")
        .config("spark.memory.fraction",            "0.75")
        # G1GC handles heap pressure better than default parallel GC;
        # kill-on-OOM gives a clean exit instead of an indefinite GC death spiral.
        .config("spark.driver.extraJavaOptions",
                "-XX:+UseG1GC -XX:G1HeapRegionSize=32M "
                "-XX:+HeapDumpOnOutOfMemoryError "
                "-XX:OnOutOfMemoryError='kill -9 %p'")
        # Smaller Iceberg write files = less per-task write buffer in JVM heap
        .config("spark.sql.iceberg.write.target-file-size-bytes", str(32 * 1024 * 1024))
    )

    return builder.getOrCreate()
