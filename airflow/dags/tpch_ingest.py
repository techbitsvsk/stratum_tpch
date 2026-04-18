"""
DAG: tpch_ingest
Layer: generate raw Parquet → bronze Iceberg

Execution order:
  generate_tpch (TpchGenerateOperator)
    └─► bronze_ingest_* × 8  (SparkJobOperator, parallel)

Step 1 — generate_tpch:
  Runs scripts/generate_tpch.py via TpchGenerateOperator.
  DuckDB tpch extension generates all 8 tables and uploads Parquet to:
    s3://stratum/raw/tpch/<table>/part-0.parquet

Step 2 — bronze_ingest_*:
  Each SparkJobOperator calls spark/jobs/bronze_ingest.run(spark, table).
  Spark reads the Parquet from MinIO, enforces DDL schema in Nessie, and
  writes to nessie.bronze.<table> via INSERT OVERWRITE.
  ColumnLineageDatasetFacet is emitted on completion (direct 1:1 column mapping).
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.utils.task_group import TaskGroup

from spark_operators import TpchGenerateOperator, SparkJobOperator

TPCH_TABLES = [
    "orders", "lineitem", "customer", "part",
    "supplier", "nation", "region", "partsupp",
]

default_args = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

scale_factor = float(os.environ.get("TPCH_SCALE_FACTOR", "0.1"))

with DAG(
    dag_id="tpch_ingest",
    description="TPC-H generate Parquet → bronze Iceberg (Spark + Nessie)",
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["tpch", "bronze", "iceberg", "spark", "lineage"],
) as dag:

    generate = TpchGenerateOperator(
        task_id="generate_tpch",
        scale_factor=scale_factor,
    )

    with TaskGroup("bronze_ingest") as ingest_group:
        for table in TPCH_TABLES:
            SparkJobOperator(
                task_id=f"bronze_{table}",
                table_name=table,
                job_module="bronze_ingest",
                lineage_const="BRONZE_COLUMN_LINEAGE",
                input_datasets=[("raw/tpch", table)],
                output_layer="bronze",
                run_kwargs={"scale_factor": scale_factor},
            )

    generate >> ingest_group
