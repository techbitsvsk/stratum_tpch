"""
Gold build job: silver Iceberg → Spark SQL → gold Iceberg (star schema).

Data flow:
  nessie.silver.{orders,lineitem,customer}
    → Spark SQL (surrogate keys, date dimension, denormalisation)
    → INSERT OVERWRITE nessie.gold.{dim_customer,dim_part,dim_supplier,
                                    dim_date,fact_orders,fact_lineitem}

Surrogate key strategy:
  monotonically_increasing_id() is stable within a single job run.
  The gold layer is fully rebuilt on each run (INSERT OVERWRITE), so
  surrogate keys do NOT carry across runs — downstream joins must re-derive.

Column lineage:
  All gold columns trace back to their silver (or bronze-passthrough) sources.
  The key revenue passthrough: fact_lineitem.revenue ← silver.lineitem.revenue
  ← bronze.lineitem.l_extendedprice + l_discount.

Called by: SparkJobOperator via gold_build.run(spark, table_name)
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

log = logging.getLogger(__name__)


# ── Column lineage declarations ───────────────────────────────────────────────

GOLD_COLUMN_LINEAGE: dict[str, dict] = {
    "dim_customer": {
        "customer_sk":  [("nessie.silver.customer", "c_custkey")],   # surrogate
        "c_custkey":    [("nessie.silver.customer", "c_custkey")],
        "c_name":       [("nessie.silver.customer", "c_name")],
        "c_mktsegment": [("nessie.silver.customer", "c_mktsegment")],
        "c_nationkey":  [("nessie.silver.customer", "c_nationkey")],
        "c_acctbal":    [("nessie.silver.customer", "c_acctbal")],
    },
    "dim_part": {
        "part_sk":  [("nessie.bronze.part", "p_partkey")],
        "p_partkey":[("nessie.bronze.part", "p_partkey")],
        "p_name":   [("nessie.bronze.part", "p_name")],
        "p_brand":  [("nessie.bronze.part", "p_brand")],
        "p_type":   [("nessie.bronze.part", "p_type")],
        "p_size":   [("nessie.bronze.part", "p_size")],
        "p_mfgr":   [("nessie.bronze.part", "p_mfgr")],
    },
    "dim_supplier": {
        "supplier_sk": [("nessie.bronze.supplier", "s_suppkey")],
        "s_suppkey":   [("nessie.bronze.supplier", "s_suppkey")],
        "s_name":      [("nessie.bronze.supplier", "s_name")],
        "s_nationkey": [("nessie.bronze.supplier", "s_nationkey")],
        "s_acctbal":   [("nessie.bronze.supplier", "s_acctbal")],
    },
    "dim_date": {
        "date_sk":     [("nessie.silver.orders", "o_orderdate")],
        "full_date":   [("nessie.silver.orders", "o_orderdate")],
        "year":        [("nessie.silver.orders", "order_year")],
        "month":       [("nessie.silver.orders", "order_month")],
        "day":         [("nessie.silver.orders", "o_orderdate")],
        "quarter":     [("nessie.silver.orders", "o_orderdate")],
        "day_of_week": [("nessie.silver.orders", "o_orderdate")],
        "is_weekend":  [("nessie.silver.orders", "o_orderdate")],
    },
    "fact_orders": {
        "order_sk":       [("nessie.silver.orders", "o_orderkey")],
        "o_orderkey":     [("nessie.silver.orders", "o_orderkey")],
        "customer_sk":    [("nessie.silver.orders", "o_custkey")],
        "date_sk":        [("nessie.silver.orders", "o_orderdate")],
        "o_orderstatus":  [("nessie.silver.orders", "o_orderstatus")],
        "o_totalprice":   [("nessie.silver.orders", "o_totalprice")],
        "o_orderpriority":[("nessie.silver.orders", "o_orderpriority")],
        "o_shippriority": [("nessie.silver.orders", "o_shippriority")],
        "lineitem_count": [("nessie.silver.lineitem", "l_orderkey")],
    },
    "fact_lineitem": {
        "lineitem_sk":     [("nessie.silver.lineitem", "l_orderkey"),
                            ("nessie.silver.lineitem", "l_linenumber")],
        "l_orderkey":      [("nessie.silver.lineitem", "l_orderkey")],
        "l_linenumber":    [("nessie.silver.lineitem", "l_linenumber")],
        "part_sk":         [("nessie.silver.lineitem", "l_partkey")],
        "supplier_sk":     [("nessie.silver.lineitem", "l_suppkey")],
        "ship_date_sk":    [("nessie.silver.lineitem", "l_shipdate")],
        "l_quantity":      [("nessie.silver.lineitem", "l_quantity")],
        "l_extendedprice": [("nessie.silver.lineitem", "l_extendedprice")],
        "l_discount":      [("nessie.silver.lineitem", "l_discount")],
        "l_tax":           [("nessie.silver.lineitem", "l_tax")],
        # Key lineage: revenue flows from silver.lineitem.revenue
        # which itself derives from bronze.lineitem.l_extendedprice * (1-l_discount)
        "revenue":         [("nessie.silver.lineitem", "revenue")],
        "l_returnflag":    [("nessie.silver.lineitem", "l_returnflag")],
        "l_linestatus":    [("nessie.silver.lineitem", "l_linestatus")],
    },
}

# ── SQL transforms ────────────────────────────────────────────────────────────

GOLD_TRANSFORMS: dict[str, str] = {
    "dim_customer": """
        SELECT
            monotonically_increasing_id() AS customer_sk,
            c_custkey,
            c_name,
            c_mktsegment,
            c_nationkey,
            c_acctbal
        FROM {silver}.customer
    """,

    "dim_part": """
        SELECT
            monotonically_increasing_id() AS part_sk,
            p_partkey,
            p_name,
            p_brand,
            p_type,
            p_size,
            p_mfgr
        FROM {bronze}.part
        WHERE p_partkey IS NOT NULL
    """,

    "dim_supplier": """
        SELECT
            monotonically_increasing_id() AS supplier_sk,
            s_suppkey,
            s_name,
            s_nationkey,
            s_acctbal
        FROM {bronze}.supplier
        WHERE s_suppkey IS NOT NULL
    """,

    "dim_date": """
        SELECT DISTINCT
            CAST(DATE_FORMAT(o_orderdate, 'yyyyMMdd') AS INT) AS date_sk,
            o_orderdate                                        AS full_date,
            order_year                                         AS year,
            order_month                                        AS month,
            DAY(o_orderdate)                                   AS day,
            QUARTER(o_orderdate)                               AS quarter,
            DAYOFWEEK(o_orderdate)                             AS day_of_week,
            CASE WHEN DAYOFWEEK(o_orderdate) IN (1,7)
                 THEN 'Y' ELSE 'N'
            END                                                AS is_weekend
        FROM {silver}.orders
    """,

    "fact_orders": """
        WITH li_counts AS (
            SELECT l_orderkey, CAST(COUNT(*) AS INT) AS lineitem_count
            FROM {silver}.lineitem
            GROUP BY l_orderkey
        )
        SELECT
            monotonically_increasing_id()                       AS order_sk,
            o.o_orderkey,
            dc.customer_sk,
            CAST(DATE_FORMAT(o.o_orderdate, 'yyyyMMdd') AS INT) AS date_sk,
            o.o_orderstatus,
            o.o_totalprice,
            o.o_orderpriority,
            o.o_shippriority,
            COALESCE(lc.lineitem_count, 0)                      AS lineitem_count
        FROM {silver}.orders o
        JOIN {gold}.dim_customer dc ON dc.c_custkey = o.o_custkey
        LEFT JOIN li_counts lc ON lc.l_orderkey = o.o_orderkey
    """,

    "fact_lineitem": """
        SELECT
            monotonically_increasing_id()                       AS lineitem_sk,
            li.l_orderkey,
            li.l_linenumber,
            dp.part_sk,
            ds.supplier_sk,
            CAST(DATE_FORMAT(li.l_shipdate, 'yyyyMMdd') AS INT) AS ship_date_sk,
            li.l_quantity,
            li.l_extendedprice,
            li.l_discount,
            li.l_tax,
            li.revenue,
            li.l_returnflag,
            li.l_linestatus
        FROM {silver}.lineitem li
        JOIN {gold}.dim_part     dp ON dp.p_partkey = li.l_partkey
        JOIN {gold}.dim_supplier ds ON ds.s_suppkey = li.l_suppkey
    """,
}


def run(spark: "SparkSession", table_name: str) -> int:
    """Build one gold table from silver (and bronze for dimension tables).

    Args:
        spark:      Active SparkSession with Nessie catalog configured.
        table_name: Gold table name — must be a key in GOLD_TRANSFORMS.

    Returns:
        Row count written.
    """
    from spark.config import get_config
    from spark.schemas.ddl import GOLD_ALL

    cfg = get_config()

    log.info("Gold build: table=%s", table_name)

    # ── Ensure gold namespace + DDL schema in Nessie ──────────────────────────
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {cfg.iceberg_catalog}.gold")
    ddl = GOLD_ALL[table_name].format(db=cfg.gold_db)
    spark.sql(ddl)

    # ── Run the transform SQL and INSERT OVERWRITE ────────────────────────────
    select_sql = GOLD_TRANSFORMS[table_name].format(
        bronze=cfg.bronze_db,
        silver=cfg.silver_db,
        gold=cfg.gold_db,
    )

    # fact_orders: pre-materialize the lineitem aggregation so the 600K-row
    # scan is fully GC-able before the 3-way join + INSERT.  Without this,
    # Spark holds lineitem scan buffers alongside the join buffers, doubling
    # peak heap usage and triggering OOM on the INSERT write.
    if table_name == "fact_orders":
        spark.sql(f"""
            CREATE OR REPLACE TEMP VIEW _li_counts AS
            SELECT l_orderkey, CAST(COUNT(*) AS INT) AS lineitem_count
            FROM {cfg.silver_db}.lineitem
            GROUP BY l_orderkey
        """)
        spark.catalog.cacheTable("_li_counts")
        spark.sql("SELECT COUNT(*) FROM _li_counts").collect()  # force materialise now
        log.info("_li_counts materialised")
        # Use the pre-built select that references the cached view directly,
        # bypassing the CTE entirely (regex stripping nested parens is fragile).
        select_sql = """
            SELECT
                monotonically_increasing_id()                       AS order_sk,
                o.o_orderkey,
                dc.customer_sk,
                CAST(DATE_FORMAT(o.o_orderdate, 'yyyyMMdd') AS INT) AS date_sk,
                o.o_orderstatus,
                o.o_totalprice,
                o.o_orderpriority,
                o.o_shippriority,
                COALESCE(lc.lineitem_count, 0)                      AS lineitem_count
            FROM {silver}.orders o
            JOIN {gold}.dim_customer dc ON dc.c_custkey = o.o_custkey
            LEFT JOIN _li_counts lc ON lc.l_orderkey = o.o_orderkey
        """.format(silver=cfg.silver_db, gold=cfg.gold_db)

    df = spark.sql(select_sql)
    df.createOrReplaceTempView(f"_gold_{table_name}")
    spark.sql(f"""
        INSERT OVERWRITE {cfg.gold_db}.{table_name}
        SELECT * FROM _gold_{table_name}
    """)

    # Count from the written table, not from the source query
    row_count = spark.sql(f"SELECT COUNT(*) FROM {cfg.gold_db}.{table_name}").collect()[0][0]
    log.info("Written %d rows to %s.%s", row_count, cfg.gold_db, table_name)
    return row_count
