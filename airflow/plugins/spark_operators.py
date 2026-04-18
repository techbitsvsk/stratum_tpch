"""
Airflow operators for the Spark-based TPC-H medallion pipeline.

TpchGenerateOperator  — calls scripts/generate_tpch.py to produce raw Parquet
                         files in MinIO.  Only this operator has a DuckDB dep.

SparkJobOperator      — creates a SparkSession, calls the appropriate spark/jobs
                         module, then emits a ColumnLineageDatasetFacet with the
                         column lineage declared in the job module.

Design principles:
  - DuckDB is isolated to TpchGenerateOperator; Spark job operators are clean.
  - Column lineage is declared statically in each job module (e.g.
    BRONZE_COLUMN_LINEAGE, SILVER_COLUMN_LINEAGE) and translated to
    ColumnLineageDatasetFacet at task completion.
  - SparkSession is started and stopped within execute() so each task gets a
    clean JVM process.  getOrCreate() is fine here because LocalExecutor runs
    one task at a time per worker.
"""

from __future__ import annotations

import logging
import os
from typing import Any

from airflow.models import BaseOperator

log = logging.getLogger(__name__)

DATA_PRODUCT_NS = os.environ.get("AIRFLOW__OPENLINEAGE__NAMESPACE", "tpch-data-product")


def _s3_namespace() -> str:
    bucket = os.environ.get("MINIO_BUCKET", "stratum")
    return f"s3://{bucket}"


def _source_to_ol(source_table: str, source_col: str) -> dict:
    """Convert a lineage source tuple to an OpenLineage inputField dict.

    Source formats used in the job COLUMN_LINEAGE dicts:
      "tpch.<table>"               — raw TPC-H source (bronze inputs)
      "nessie.<layer>.<table>"     — Nessie Iceberg table (silver/gold/analytics)

    Maps to OpenLineage:
      namespace + name (as Dataset id) + field (column name)
    """
    parts = source_table.split(".")
    if parts[0] == "tpch":
        return {"namespace": "tpch://raw", "name": f"tpch/{parts[1]}", "field": source_col}
    # nessie.<layer>.<table>
    layer = parts[1] if len(parts) >= 3 else "unknown"
    table = parts[2] if len(parts) >= 3 else parts[-1]
    return {"namespace": _s3_namespace(), "name": f"{layer}/{table}", "field": source_col}


def _build_column_lineage_facet(column_lineage: dict) -> dict:
    """Build a ColumnLineageDatasetFacet dict from the job's lineage dict.

    Args:
        column_lineage: {output_col: [(source_table, source_col), ...], ...}

    Returns:
        OpenLineage ColumnLineageDatasetFacet as a plain dict.
    """
    fields = {}
    for out_col, sources in column_lineage.items():
        input_fields = [_source_to_ol(src_tbl, src_col) for src_tbl, src_col in sources]
        fields[out_col] = {"inputFields": input_fields}

    return {
        "columnLineage": {
            "_producer": DATA_PRODUCT_NS,
            "_schemaURL": "https://openlineage.io/spec/facets/1-0-3/ColumnLineageDatasetFacet.json",
            "fields": fields,
        }
    }


# ── TpchGenerateOperator ──────────────────────────────────────────────────────

class TpchGenerateOperator(BaseOperator):
    """Generate all 8 TPC-H tables as Parquet files and upload them to MinIO.

    Calls scripts/generate_tpch.generate() which uses DuckDB tpch extension.
    This is the ONLY operator with a DuckDB dependency.

    The raw Parquet files are written to:
      s3://stratum/raw/tpch/<table>/part-0.parquet

    All downstream SparkJobOperators for bronze ingest read from these files.
    """

    template_fields = ("scale_factor", "tables")

    def __init__(
        self,
        scale_factor: float = 0.1,
        tables: list[str] | None = None,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.scale_factor = scale_factor
        self.tables = tables or [
            "orders", "lineitem", "customer",
            "part", "supplier", "nation", "region", "partsupp",
        ]

    def execute(self, context: dict) -> dict:
        from scripts.generate_tpch import generate
        log.info("Generating TPC-H Parquet: sf=%.2f tables=%s", self.scale_factor, self.tables)
        counts = generate(self.scale_factor, self.tables)
        context["task_instance"].xcom_push(key="row_counts", value=counts)
        return counts

    def get_openlineage_facets_on_complete(self, task_instance: Any) -> Any:
        from airflow.providers.openlineage.extractors.base import OperatorLineage
        from openlineage.client.run import Dataset

        outputs = [
            Dataset(
                namespace=_s3_namespace(),
                name=f"raw/tpch/{tbl}",
                facets={
                    "outputStatistics": {
                        "_producer": DATA_PRODUCT_NS,
                        "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/OutputStatisticsOutputDatasetFacet.json",
                        "rowCount": 0,
                    }
                },
            )
            for tbl in self.tables
        ]
        return OperatorLineage(outputs=outputs)


# ── SparkJobOperator ──────────────────────────────────────────────────────────

class SparkJobOperator(BaseOperator):
    """Run one Spark ETL job and emit column-level OpenLineage lineage.

    The operator:
      1. Imports the job module from spark.jobs.<job_module>
      2. Creates a SparkSession via spark.spark_factory.create_spark_session()
      3. Calls <module>.run(spark, table_name, **run_kwargs)
      4. Stops the SparkSession
      5. On completion, emits ColumnLineageDatasetFacet from the job's
         *_COLUMN_LINEAGE constant (keyed by table_name)

    Args:
        table_name:           Table being processed (used as run() arg + lineage key)
        job_module:           Module name under spark.jobs (e.g. 'bronze_ingest')
        lineage_const:        Name of the COLUMN_LINEAGE dict in the module
                              (e.g. 'BRONZE_COLUMN_LINEAGE')
        input_datasets:       List of (layer, table) tuples for OL input datasets
        output_layer:         Layer of the output dataset (bronze/silver/gold/analytics)
        data_product_ns:      OpenLineage job namespace = data product identifier
        run_kwargs:           Extra kwargs forwarded to module.run()
    """

    template_fields = ("table_name",)

    def __init__(
        self,
        table_name: str,
        job_module: str,
        lineage_const: str,
        input_datasets: list[tuple[str, str]],
        output_layer: str,
        data_product_ns: str = DATA_PRODUCT_NS,
        run_kwargs: dict | None = None,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.table_name      = table_name
        self.job_module      = job_module
        self.lineage_const   = lineage_const
        self.input_datasets  = input_datasets
        self.output_layer    = output_layer
        self.data_product_ns = data_product_ns
        self.run_kwargs      = run_kwargs or {}

    def execute(self, context: dict) -> int:
        import importlib

        from spark.config import get_config
        from spark.spark_factory import create_spark_session

        cfg = get_config()
        spark = create_spark_session(cfg, app_name=f"{self.data_product_ns}.{self.task_id}")

        module = importlib.import_module(f"spark.jobs.{self.job_module}")
        row_count = module.run(spark, self.table_name, **self.run_kwargs)
        # No spark.stop() — LocalExecutor runs each task in its own subprocess;
        # the JVM is killed when the process exits, which is cleaner and avoids
        # leaving a dead SparkContext for getOrCreate() to find on retry.

        context["task_instance"].xcom_push(key="row_count", value=row_count)
        log.info("SparkJobOperator complete: table=%s rows=%d", self.table_name, row_count)
        return row_count

    def get_openlineage_facets_on_start(self) -> Any:
        from airflow.providers.openlineage.extractors.base import OperatorLineage
        from openlineage.client.run import Dataset

        ns = _s3_namespace()
        inputs = [
            Dataset(namespace=ns, name=f"{layer}/{tbl}")
            for layer, tbl in self.input_datasets
        ]
        return OperatorLineage(inputs=inputs)

    def get_openlineage_facets_on_complete(self, task_instance: Any) -> Any:
        import importlib

        from airflow.providers.openlineage.extractors.base import OperatorLineage
        from openlineage.client.run import Dataset

        ns         = _s3_namespace()
        row_count  = task_instance.xcom_pull(key="row_count") or 0

        # Load column lineage from the job module
        module = importlib.import_module(f"spark.jobs.{self.job_module}")
        lineage_dict = getattr(module, self.lineage_const, {})
        col_lineage = lineage_dict.get(self.table_name, {})
        facets = {
            "outputStatistics": {
                "_producer": self.data_product_ns,
                "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/OutputStatisticsOutputDatasetFacet.json",
                "rowCount": row_count,
            },
        }
        if col_lineage:
            facets.update(_build_column_lineage_facet(col_lineage))

        inputs = [
            Dataset(namespace=ns, name=f"{layer}/{tbl}")
            for layer, tbl in self.input_datasets
        ]
        outputs = [
            Dataset(
                namespace=ns,
                name=f"{self.output_layer}/{self.table_name}",
                facets=facets,
            )
        ]
        return OperatorLineage(inputs=inputs, outputs=outputs)
