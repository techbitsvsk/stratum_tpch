"""
DAG: tpch_analytics
Layer: gold Iceberg → analytics Iceberg  (cross-data-product)

OpenLineage namespace: analytics-data-product
  This is intentionally DIFFERENT from tpch-data-product (used by all other DAGs).
  The namespace difference creates cross-product CONSUMES edges in Neo4j:
    (analytics-data-product) -[:CONSUMES]-> (gold datasets owned by tpch-data-product)

All 3 analytics tasks run in parallel — they read from independent gold tables.

Analytics tables:
  revenue_by_segment   ← gold.fact_lineitem + gold.fact_orders + gold.dim_customer
  supplier_performance ← gold.fact_lineitem + gold.dim_supplier
  order_trends         ← gold.fact_orders + gold.fact_lineitem + gold.dim_date
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.utils.task_group import TaskGroup

from spark_operators import SparkJobOperator

ANALYTICS_NAMESPACE = "analytics-data-product"

default_args = {
    "owner": "analytics-team",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

ANALYTICS_TABLES = {
    "revenue_by_segment": [
        ("gold", "fact_lineitem"),
        ("gold", "fact_orders"),
        ("gold", "dim_customer"),
    ],
    "supplier_performance": [
        ("gold", "fact_lineitem"),
        ("gold", "dim_supplier"),
    ],
    "order_trends": [
        ("gold", "fact_orders"),
        ("gold", "fact_lineitem"),
        ("gold", "dim_date"),
    ],
}

with DAG(
    dag_id="tpch_analytics",
    description="gold → analytics aggregates (analytics-data-product namespace)",
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["analytics", "iceberg", "spark", "lineage", "cross-product"],
) as dag:

    with TaskGroup("analytics_builds"):
        for table, inputs in ANALYTICS_TABLES.items():
            SparkJobOperator(
                task_id=f"build_{table}",
                table_name=table,
                job_module="analytics_build",
                lineage_const="ANALYTICS_COLUMN_LINEAGE",
                input_datasets=inputs,
                output_layer="analytics",
                data_product_ns=ANALYTICS_NAMESPACE,
            )
