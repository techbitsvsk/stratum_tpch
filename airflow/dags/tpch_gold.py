"""
DAG: tpch_gold
Layer: silver → gold Iceberg (Spark SQL star schema)

TaskGroup dependency:
  gold_dims (parallel) >> gold_facts (parallel)

Dims first because fact tables JOIN on surrogate keys from dim tables.

Gold tables:
  Dimensions (from silver + bronze):
    dim_customer  ← silver.customer
    dim_part      ← bronze.part
    dim_supplier  ← bronze.supplier
    dim_date      ← silver.orders (distinct dates)

  Facts (from silver + gold dims):
    fact_orders   ← silver.orders JOIN gold.dim_customer
    fact_lineitem ← silver.lineitem JOIN gold.dim_part, dim_supplier
                    revenue flows through from silver.lineitem.revenue
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.utils.task_group import TaskGroup

from spark_operators import SparkJobOperator

default_args = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

DIM_TABLES = {
    "dim_customer": [("silver", "customer")],
    "dim_part":     [("bronze", "part")],
    "dim_supplier": [("bronze", "supplier")],
    "dim_date":     [("silver", "orders")],
}

FACT_TABLES = {
    "fact_orders": [
        ("silver", "orders"),
        ("gold", "dim_customer"),
    ],
    "fact_lineitem": [
        ("silver", "lineitem"),
        ("gold", "dim_part"),
        ("gold", "dim_supplier"),
    ],
}

with DAG(
    dag_id="tpch_gold",
    description="silver → gold star schema dimensional model (Spark SQL)",
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["tpch", "gold", "iceberg", "spark", "lineage"],
) as dag:

    with TaskGroup("gold_dims") as dims_group:
        for table, inputs in DIM_TABLES.items():
            SparkJobOperator(
                task_id=f"build_{table}",
                table_name=table,
                job_module="gold_build",
                lineage_const="GOLD_COLUMN_LINEAGE",
                input_datasets=inputs,
                output_layer="gold",
            )

    with TaskGroup("gold_facts") as facts_group:
        for table, inputs in FACT_TABLES.items():
            SparkJobOperator(
                task_id=f"build_{table}",
                table_name=table,
                job_module="gold_build",
                lineage_const="GOLD_COLUMN_LINEAGE",
                input_datasets=inputs,
                output_layer="gold",
            )

    dims_group >> facts_group
