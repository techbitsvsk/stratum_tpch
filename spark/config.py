"""
Spark pipeline configuration for the TPC-H Nessie/Iceberg platform.

Adapted from cloud_agnostic_project/config.py with Nessie REST catalog support.
All values read from environment so the same image runs in any environment
(local Docker Compose, AWS Glue, Azure Fabric) without code changes.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field


@dataclass(frozen=True)
class SparkPipelineConfig:
    """Immutable configuration for one Spark pipeline execution.

    Frozen so it can be safely shared across threads in the Airflow worker.
    """

    # Nessie / Iceberg
    nessie_uri: str       = field(default_factory=lambda: os.environ.get("ICEBERG_REST_URI", "http://nessie:19120/iceberg"))
    iceberg_catalog: str  = field(default_factory=lambda: os.environ.get("ICEBERG_CATALOG", "nessie"))
    iceberg_warehouse: str = field(default_factory=lambda: os.environ.get("ICEBERG_WAREHOUSE", "warehouse"))

    # MinIO / S3A
    minio_endpoint: str   = field(default_factory=lambda: os.environ.get("MINIO_ENDPOINT", "http://minio:9000"))
    minio_access_key: str = field(default_factory=lambda: os.environ.get("MINIO_ACCESS_KEY", "minioadmin"))
    minio_secret_key: str = field(default_factory=lambda: os.environ.get("MINIO_SECRET_KEY", "minioadmin"))
    minio_bucket: str     = field(default_factory=lambda: os.environ.get("MINIO_BUCKET", "stratum"))

    # OpenLineage transport (ol-consumer FastAPI service)
    ol_transport_url: str = field(default_factory=lambda: os.environ.get("OPENLINEAGE_URL", "http://ol-consumer:8000"))

    # Spark tuning
    driver_memory: str      = field(default_factory=lambda: os.environ.get("SPARK_DRIVER_MEMORY",   "4g"))
    executor_memory: str    = field(default_factory=lambda: os.environ.get("SPARK_EXECUTOR_MEMORY", "4g"))
    memory_overhead: str    = field(default_factory=lambda: os.environ.get("SPARK_MEMORY_OVERHEAD", "512m"))
    shuffle_partitions: int = field(default_factory=lambda: int(os.environ.get("SPARK_SHUFFLE_PARTITIONS", "4")))

    # Layer database names in Nessie catalog
    @property
    def bronze_db(self) -> str:
        return f"{self.iceberg_catalog}.bronze"

    @property
    def silver_db(self) -> str:
        return f"{self.iceberg_catalog}.silver"

    @property
    def gold_db(self) -> str:
        return f"{self.iceberg_catalog}.gold"

    @property
    def analytics_db(self) -> str:
        return f"{self.iceberg_catalog}.analytics"

    @property
    def s3_namespace(self) -> str:
        return f"s3://{self.minio_bucket}"


def get_config() -> SparkPipelineConfig:
    return SparkPipelineConfig()
