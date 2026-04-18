"""
Analytics build job: gold Iceberg → Spark SQL → analytics Iceberg.

This job belongs to the ANALYTICS data product (namespace: analytics-data-product),
which CONSUMES tables owned by the TPCH data product (namespace: tpch-data-product).
This cross-product dependency is the key lineage demonstration in the knowledge graph:

  tpch-data-product  →  nessie.gold.fact_lineitem   ─┐
  tpch-data-product  →  nessie.gold.fact_orders      ├─► analytics-data-product
  tpch-data-product  →  nessie.gold.dim_customer     ─┘
  tpch-data-product  →  nessie.gold.dim_supplier

In Neo4j this creates:
  (analytics-data-product)-[:CONSUMES]->(tpch-data-product Dataset nodes)

Column lineage flows from gold through to analytics aggregations.
`total_revenue` in every analytics table ultimately traces back to
  bronze.lineitem.l_extendedprice × (1 − bronze.lineitem.l_discount).

Called by: SparkJobOperator via analytics_build.run(spark, table_name)
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

log = logging.getLogger(__name__)

# OpenLineage namespace for this data product — different from tpch-data-product
ANALYTICS_NAMESPACE = "analytics-data-product"


# ── Column lineage declarations ───────────────────────────────────────────────

ANALYTICS_COLUMN_LINEAGE: dict[str, dict] = {
    "revenue_by_segment": {
        "c_mktsegment":    [("nessie.gold.dim_customer",  "c_mktsegment")],
        # total_revenue traces: analytics ← gold.fact_lineitem.revenue
        #   ← silver.lineitem.revenue ← bronze.lineitem.l_extendedprice*(1-l_discount)
        "total_revenue":   [("nessie.gold.fact_lineitem", "revenue")],
        "order_count":     [("nessie.gold.fact_orders",   "o_orderkey")],
        "avg_order_value": [("nessie.gold.fact_orders",   "o_totalprice")],
        "report_date":     [],  # injected at runtime (CURRENT_DATE)
    },
    "supplier_performance": {
        "supplier_sk":    [("nessie.gold.dim_supplier",  "supplier_sk")],
        "s_name":         [("nessie.gold.dim_supplier",  "s_name")],
        "total_revenue":  [("nessie.gold.fact_lineitem", "revenue")],
        "total_quantity": [("nessie.gold.fact_lineitem", "l_quantity")],
        "num_orders":     [("nessie.gold.fact_lineitem", "l_orderkey")],
        "report_date":    [],
    },
    "order_trends": {
        "order_year":    [("nessie.gold.fact_orders", "date_sk")],
        "order_month":   [("nessie.gold.fact_orders", "date_sk")],
        "order_count":   [("nessie.gold.fact_orders", "o_orderkey")],
        "total_revenue": [("nessie.gold.fact_lineitem", "revenue")],
        "avg_revenue":   [("nessie.gold.fact_lineitem", "revenue")],
        "report_date":   [],
    },
}

# ── SQL transforms ────────────────────────────────────────────────────────────

ANALYTICS_TRANSFORMS: dict[str, str] = {
    "revenue_by_segment": """
        SELECT
            dc.c_mktsegment,
            CAST(SUM(fl.revenue)       AS DECIMAL(20,2)) AS total_revenue,
            COUNT(DISTINCT fo.o_orderkey)                AS order_count,
            CAST(AVG(fo.o_totalprice)  AS DECIMAL(15,2)) AS avg_order_value,
            CURRENT_DATE                                  AS report_date
        FROM {gold}.fact_lineitem fl
        JOIN {gold}.fact_orders   fo ON fo.o_orderkey  = fl.l_orderkey
        JOIN {gold}.dim_customer  dc ON dc.customer_sk = fo.customer_sk
        GROUP BY dc.c_mktsegment
    """,

    "supplier_performance": """
        SELECT
            ds.supplier_sk,
            ds.s_name,
            CAST(SUM(fl.revenue)    AS DECIMAL(20,2)) AS total_revenue,
            CAST(SUM(fl.l_quantity) AS DECIMAL(15,2)) AS total_quantity,
            COUNT(DISTINCT fl.l_orderkey)             AS num_orders,
            CURRENT_DATE                              AS report_date
        FROM {gold}.fact_lineitem fl
        JOIN {gold}.dim_supplier  ds ON ds.supplier_sk = fl.supplier_sk
        GROUP BY ds.supplier_sk, ds.s_name
    """,

    "order_trends": """
        SELECT
            dd.year                                   AS order_year,
            dd.month                                  AS order_month,
            COUNT(DISTINCT fo.o_orderkey)             AS order_count,
            CAST(SUM(fl.revenue)   AS DECIMAL(20,2))  AS total_revenue,
            CAST(AVG(fl.revenue)   AS DECIMAL(15,2))  AS avg_revenue,
            CURRENT_DATE                              AS report_date
        FROM {gold}.fact_orders   fo
        JOIN {gold}.fact_lineitem fl ON fl.l_orderkey = fo.o_orderkey
        JOIN {gold}.dim_date      dd ON dd.date_sk    = fo.date_sk
        GROUP BY dd.year, dd.month
        ORDER BY dd.year, dd.month
    """,
}


def run(spark: "SparkSession", table_name: str) -> int:
    """Build one analytics aggregate from gold tables.

    Args:
        spark:      Active SparkSession with Nessie catalog configured.
        table_name: Analytics table name — must be a key in ANALYTICS_TRANSFORMS.

    Returns:
        Row count written.
    """
    from spark.config import get_config
    from spark.schemas.ddl import ANALYTICS_ALL

    cfg = get_config()

    log.info("Analytics build: table=%s  namespace=%s", table_name, ANALYTICS_NAMESPACE)

    # ── Ensure analytics namespace + DDL schema in Nessie ─────────────────────
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {cfg.iceberg_catalog}.analytics")
    ddl = ANALYTICS_ALL[table_name].format(db=cfg.analytics_db)
    spark.sql(ddl)

    # ── Run the transform SQL and INSERT OVERWRITE ─────────────────────────────
    select_sql = ANALYTICS_TRANSFORMS[table_name].format(gold=cfg.gold_db)
    df = spark.sql(select_sql)
    df.createOrReplaceTempView(f"_analytics_{table_name}")
    spark.sql(f"""
        INSERT OVERWRITE {cfg.analytics_db}.{table_name}
        SELECT * FROM _analytics_{table_name}
    """)

    row_count = spark.sql(f"SELECT COUNT(*) FROM {cfg.analytics_db}.{table_name}").collect()[0][0]
    log.info("Written %d rows to %s.%s", row_count, cfg.analytics_db, table_name)
    return row_count
