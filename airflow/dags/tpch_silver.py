"""
DAG: tpch_silver
Layer: bronze Iceberg → silver Iceberg (Spark SQL cleansing)

All three transforms run in parallel inside a TaskGroup.

Key transformation: silver.lineitem adds:
  revenue = ROUND(l_extendedprice * (1 - l_discount), 2)
This derived column is the central lineage demonstration — it flows from
bronze.lineitem through silver → gold.fact_lineitem → analytics aggregates.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.utils.task_group import TaskGroup

from spark_operators import SparkJobOperator

SILVER_TABLES = {
    "orders":   [("bronze", "orders")],
    "lineitem": [("bronze", "lineitem")],
    "customer": [("bronze", "customer")],
}

default_args = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

with DAG(
    dag_id="tpch_silver",
    description="bronze → silver Iceberg cleansing (Spark SQL)",
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["tpch", "silver", "iceberg", "spark", "lineage"],
) as dag:

    with TaskGroup("silver_transforms"):
        for table, inputs in SILVER_TABLES.items():
            SparkJobOperator(
                task_id=f"silver_{table}",
                table_name=table,
                job_module="silver_transform",
                lineage_const="SILVER_COLUMN_LINEAGE",
                input_datasets=inputs,
                output_layer="silver",
            )
