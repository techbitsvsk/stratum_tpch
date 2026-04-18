"""
Custom Airflow operators for the TPC-H medallion pipeline.

Design principles:
  - Each operator does exactly one thing: generate data (ingest) or transform it.
  - OpenLineage facet methods are implemented directly on the operators so the
    openlineage-airflow provider emits rich, schema-aware lineage events with
    no DAG-level instrumentation — DAGs stay clean.
  - DuckDB and PyIceberg are imported inside execute() so Airflow's DAG parser
    does not need them installed in the scheduler process.

Reuses patterns from catalog_sync's TpchIngestOperator and TpchTransformOperator
(https://github.com/techbitsvsk/catalog_sync).
"""

from __future__ import annotations

import logging
import os
from typing import Any

import duckdb
import pyarrow as pa
from airflow.models import BaseOperator

log = logging.getLogger(__name__)


# ── Namespace helpers ─────────────────────────────────────────────────────────

def _s3_namespace() -> str:
    """Return the S3 dataset namespace used in OpenLineage events.

    The namespace identifies where Iceberg data files live.  Format:
      s3://<bucket>   (e.g. s3://stratum)

    This value is embedded in every Dataset node in the Neo4j lineage graph
    so you can trace from an OL event back to the physical storage location.
    """
    bucket = os.environ.get("MINIO_BUCKET", "stratum")
    return f"s3://{bucket}"


# ── TpchIngestOperator ────────────────────────────────────────────────────────

class TpchIngestOperator(BaseOperator):
    """Airflow operator: generate one TPC-H table and write it to bronze Iceberg.

    Execution steps:
      1. Spin up an in-process DuckDB connection.
      2. Install + load the tpch extension (requires internet on first run).
      3. Call dbgen(sf=scale_factor) to generate all TPC-H tables in memory.
      4. Export the requested table as an Arrow batch (zero-copy).
      5. Write/overwrite the corresponding bronze Iceberg table via PyIceberg.

    OpenLineage lineage:
      INPUT:  duckdb://memory / tpch.<table_name>
      OUTPUT: s3://<bucket>  / bronze/<table_name>  (with rowCount facet)
    """

    template_fields = ("table_name", "scale_factor")

    def __init__(self, table_name: str, scale_factor: float = 0.1, **kwargs):
        """Initialise the operator.

        Args:
            table_name:   TPC-H table name (orders, lineitem, customer, …).
            scale_factor: DuckDB TPC-H scale factor.  0.1 ≈ 100 MB of raw data.
        """
        super().__init__(**kwargs)
        self.table_name = table_name
        self.scale_factor = scale_factor

    def execute(self, context: dict) -> dict:
        """Generate TPC-H data and persist it as a bronze Iceberg table.

        Args:
            context: Airflow task context (provides task_instance for XCom).

        Returns:
            Dict with keys: table (str), row_count (int), byte_size (int).
        """
        from iceberg.catalog import get_catalog, ensure_namespace
        from iceberg.schemas import bronze as bronze_schemas

        # Step 1 — Generate TPC-H data via in-process DuckDB
        log.info("Generating TPC-H table '%s' at SF=%.2f", self.table_name, self.scale_factor)
        conn = duckdb.connect()
        conn.execute("INSTALL tpch; LOAD tpch;")
        conn.execute(f"CALL dbgen(sf={self.scale_factor})")
        arrow_table: pa.Table = conn.execute(f"SELECT * FROM {self.table_name}").arrow()
        conn.close()

        row_count = len(arrow_table)
        log.info("Generated %d rows for '%s'", row_count, self.table_name)

        # Step 2 — Write to bronze Iceberg table (create or overwrite)
        catalog = get_catalog()
        ensure_namespace("bronze")
        identifier = f"bronze.{self.table_name}"
        schema = bronze_schemas.ALL[self.table_name]

        try:
            table = catalog.load_table(identifier)
            table.overwrite(arrow_table)
        except Exception:
            # Table missing or schema incompatible — drop (if exists) and recreate
            try:
                catalog.drop_table(identifier)
            except Exception:
                pass
            table = catalog.create_table(identifier=identifier, schema=schema)
            table.append(arrow_table)

        byte_size = arrow_table.nbytes
        log.info("Wrote %d bytes to %s", byte_size, identifier)

        # Push metrics to XCom so get_openlineage_facets_on_complete can read them
        ti = context["task_instance"]
        ti.xcom_push(key="row_count", value=row_count)
        ti.xcom_push(key="byte_size", value=byte_size)

        return {"table": identifier, "row_count": row_count, "byte_size": byte_size}

    def get_openlineage_facets_on_start(self) -> Any:
        """Declare the DuckDB in-memory TPC-H table as the input dataset.

        Called by the openlineage-airflow provider before the task runs.
        The namespace 'duckdb://memory' identifies the source as ephemeral
        in-process data, not a persistent store.
        """
        from airflow.providers.openlineage.extractors.base import OperatorLineage
        from openlineage.client.run import Dataset
        return OperatorLineage(
            inputs=[Dataset(namespace="duckdb://memory", name=f"tpch.{self.table_name}")],
        )

    def get_openlineage_facets_on_complete(self, task_instance: Any) -> Any:
        """Declare the bronze Iceberg table as the output dataset with row count.

        Called by the openlineage-airflow provider after the task succeeds.
        The outputStatistics facet carries rowCount, which the ol-consumer
        stores on the Dataset node in Neo4j.
        """
        from airflow.providers.openlineage.extractors.base import OperatorLineage
        from openlineage.client.run import Dataset
        row_count = task_instance.xcom_pull(key="row_count") or 0
        return OperatorLineage(
            outputs=[
                Dataset(
                    namespace=_s3_namespace(),
                    name=f"bronze/{self.table_name}",
                    facets={
                        "outputStatistics": {
                            "_producer": "tpch-ingest",
                            "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/OutputStatisticsOutputDatasetFacet.json",
                            "rowCount": row_count,
                        }
                    },
                )
            ],
        )


# ── TpchTransformOperator ─────────────────────────────────────────────────────

class TpchTransformOperator(BaseOperator):
    """Airflow operator: apply a DuckDB SQL transform between two Iceberg layers.

    Generic transform operator used by both the silver (cleansing) and gold
    (dimensional model) DAGs.  The caller supplies the SQL as a string; the
    operator handles read → transform → write.

    Execution steps:
      1. Scan the source Iceberg table into an Arrow batch.
      2. Register the Arrow batch as 'source_table' in DuckDB.
      3. Execute the caller-provided SQL against 'source_table'.
      4. Write the result Arrow batch to the target Iceberg table.

    OpenLineage lineage:
      INPUT:  s3://<bucket> / <source_layer>/<table_name>
      OUTPUT: s3://<bucket> / <target_layer>/<table_name>  (with rowCount facet)
    """

    template_fields = ("table_name",)

    def __init__(
        self,
        table_name: str,
        source_layer: str,
        target_layer: str,
        transform_sql: str,
        target_schema: Any,
        **kwargs,
    ):
        """Initialise the operator.

        Args:
            table_name:    Iceberg table name (without layer prefix).
            source_layer:  Source Iceberg namespace: 'bronze' or 'silver'.
            target_layer:  Target Iceberg namespace: 'silver' or 'gold'.
            transform_sql: DuckDB SQL that reads from the alias 'source_table'
                           and returns the desired output columns.
            target_schema: PyIceberg Schema object for the output table.
        """
        super().__init__(**kwargs)
        self.table_name = table_name
        self.source_layer = source_layer
        self.target_layer = target_layer
        self.transform_sql = transform_sql
        self.target_schema = target_schema

    def execute(self, context: dict) -> dict:
        """Read from source Iceberg, transform via DuckDB, write to target Iceberg.

        Args:
            context: Airflow task context (provides task_instance for XCom).

        Returns:
            Dict with keys: table (str), row_count (int), byte_size (int).
        """
        from iceberg.catalog import get_catalog, ensure_namespace

        catalog = get_catalog()

        # Step 1 — Scan the source Iceberg table as an Arrow batch (zero-copy)
        source_id = f"{self.source_layer}.{self.table_name}"
        log.info("Reading source table: %s", source_id)
        source_iceberg = catalog.load_table(source_id)
        arrow_in: pa.Table = source_iceberg.scan().to_arrow()

        # Step 2 — Apply the transform SQL via DuckDB
        conn = duckdb.connect()
        conn.register("source_table", arrow_in)   # Arrow → DuckDB virtual table
        arrow_out: pa.Table = conn.execute(self.transform_sql).arrow()
        conn.close()

        row_count = len(arrow_out)
        log.info(
            "Transform produced %d rows → %s.%s",
            row_count, self.target_layer, self.table_name,
        )

        # Step 3 — Write result to target Iceberg table (create or overwrite)
        ensure_namespace(self.target_layer)
        target_id = f"{self.target_layer}.{self.table_name}"

        try:
            table = catalog.load_table(target_id)
            table.overwrite(arrow_out)
        except Exception:
            table = catalog.create_table(identifier=target_id, schema=self.target_schema)
            table.append(arrow_out)

        byte_size = arrow_out.nbytes
        ti = context["task_instance"]
        ti.xcom_push(key="row_count", value=row_count)
        ti.xcom_push(key="byte_size", value=byte_size)

        return {"table": target_id, "row_count": row_count, "byte_size": byte_size}

    def get_openlineage_facets_on_start(self) -> Any:
        """Declare the source Iceberg table as the input dataset.

        Called before the task runs — the input table already exists at this
        point (written by the upstream layer's operator).
        """
        from airflow.providers.openlineage.extractors.base import OperatorLineage
        from openlineage.client.run import Dataset
        ns = _s3_namespace()
        return OperatorLineage(
            inputs=[Dataset(namespace=ns, name=f"{self.source_layer}/{self.table_name}")],
        )

    def get_openlineage_facets_on_complete(self, task_instance: Any) -> Any:
        """Declare the output Iceberg table with row count statistics.

        Called after the task succeeds.  The rowCount facet is read from XCom
        so it reflects the actual rows written in this execution.
        """
        from airflow.providers.openlineage.extractors.base import OperatorLineage
        from openlineage.client.run import Dataset
        ns = _s3_namespace()
        row_count = task_instance.xcom_pull(key="row_count") or 0
        return OperatorLineage(
            outputs=[
                Dataset(
                    namespace=ns,
                    name=f"{self.target_layer}/{self.table_name}",
                    facets={
                        "outputStatistics": {
                            "_producer": f"tpch-{self.target_layer}",
                            "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/OutputStatisticsOutputDatasetFacet.json",
                            "rowCount": row_count,
                        }
                    },
                )
            ],
        )
