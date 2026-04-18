"""
Silver transform job: bronze Iceberg → Spark SQL → silver Iceberg.

Data flow:
  nessie.bronze.<table>
    → Spark SQL (cleanse, cast NOT NULL, derive columns)
    → INSERT OVERWRITE nessie.silver.<table>

Key derived column:
  silver.lineitem.revenue = ROUND(l_extendedprice * (1 - l_discount), 2)
  This is the primary column lineage demonstration: two source columns
  (l_extendedprice, l_discount) combine into one output column (revenue).

Schema sync:
  DDL strings from spark/schemas/ddl.py are executed before every write.

Column lineage:
  SILVER_COLUMN_LINEAGE declares the full derivation graph.  Columns that
  are direct pass-throughs list a single (bronze_table, column) source.
  The derived `revenue` column lists two sources with transformation metadata.

Called by: SparkJobOperator via silver_transform.run(spark, table_name)
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

log = logging.getLogger(__name__)


# ── Column lineage declarations ───────────────────────────────────────────────

SILVER_COLUMN_LINEAGE: dict[str, dict] = {
    "orders": {
        "o_orderkey":      [("nessie.bronze.orders", "o_orderkey")],
        "o_custkey":       [("nessie.bronze.orders", "o_custkey")],
        "o_orderstatus":   [("nessie.bronze.orders", "o_orderstatus")],
        "o_totalprice":    [("nessie.bronze.orders", "o_totalprice")],
        "o_orderdate":     [("nessie.bronze.orders", "o_orderdate")],
        "o_orderpriority": [("nessie.bronze.orders", "o_orderpriority")],
        "o_clerk":         [("nessie.bronze.orders", "o_clerk")],
        "o_shippriority":  [("nessie.bronze.orders", "o_shippriority")],
        # Derived: YEAR(o_orderdate)
        "order_year":      [("nessie.bronze.orders", "o_orderdate")],
        # Derived: MONTH(o_orderdate)
        "order_month":     [("nessie.bronze.orders", "o_orderdate")],
    },
    "lineitem": {
        "l_orderkey":      [("nessie.bronze.lineitem", "l_orderkey")],
        "l_partkey":       [("nessie.bronze.lineitem", "l_partkey")],
        "l_suppkey":       [("nessie.bronze.lineitem", "l_suppkey")],
        "l_linenumber":    [("nessie.bronze.lineitem", "l_linenumber")],
        "l_quantity":      [("nessie.bronze.lineitem", "l_quantity")],
        "l_extendedprice": [("nessie.bronze.lineitem", "l_extendedprice")],
        "l_discount":      [("nessie.bronze.lineitem", "l_discount")],
        "l_tax":           [("nessie.bronze.lineitem", "l_tax")],
        "l_returnflag":    [("nessie.bronze.lineitem", "l_returnflag")],
        "l_linestatus":    [("nessie.bronze.lineitem", "l_linestatus")],
        "l_shipdate":      [("nessie.bronze.lineitem", "l_shipdate")],
        # Key derived column: revenue = l_extendedprice * (1 - l_discount)
        "revenue":         [
            ("nessie.bronze.lineitem", "l_extendedprice"),
            ("nessie.bronze.lineitem", "l_discount"),
        ],
    },
    "customer": {
        "c_custkey":    [("nessie.bronze.customer", "c_custkey")],
        "c_name":       [("nessie.bronze.customer", "c_name")],
        "c_nationkey":  [("nessie.bronze.customer", "c_nationkey")],
        "c_phone":      [("nessie.bronze.customer", "c_phone")],
        "c_acctbal":    [("nessie.bronze.customer", "c_acctbal")],
        "c_mktsegment": [("nessie.bronze.customer", "c_mktsegment")],
    },
}

# ── SQL transform for each silver table ──────────────────────────────────────
# Keys match SILVER_ALL in ddl.py.  Each string is a SELECT that reads from
# the bronze table and produces the silver schema columns (incl. derived cols).

SILVER_TRANSFORMS: dict[str, str] = {
    "orders": """
        SELECT
            o_orderkey,
            o_custkey,
            o_orderstatus,
            o_totalprice,
            o_orderdate,
            o_orderpriority,
            o_clerk,
            o_shippriority,
            YEAR(o_orderdate)  AS order_year,
            MONTH(o_orderdate) AS order_month
        FROM {bronze}.orders
        WHERE o_orderkey    IS NOT NULL
          AND o_custkey      IS NOT NULL
          AND o_orderstatus  IS NOT NULL
          AND o_totalprice   IS NOT NULL
          AND o_orderdate    IS NOT NULL
          AND o_orderpriority IS NOT NULL
          AND o_clerk        IS NOT NULL
          AND o_shippriority IS NOT NULL
    """,

    "lineitem": """
        SELECT
            l_orderkey,
            l_partkey,
            l_suppkey,
            l_linenumber,
            l_quantity,
            l_extendedprice,
            l_discount,
            l_tax,
            l_returnflag,
            l_linestatus,
            l_shipdate,
            ROUND(CAST(l_extendedprice AS DECIMAL(15,2))
                  * (1 - CAST(l_discount AS DECIMAL(15,2))), 2) AS revenue
        FROM {bronze}.lineitem
        WHERE l_orderkey      IS NOT NULL
          AND l_partkey        IS NOT NULL
          AND l_suppkey        IS NOT NULL
          AND l_linenumber     IS NOT NULL
          AND l_quantity       IS NOT NULL
          AND l_extendedprice  IS NOT NULL
          AND l_discount       IS NOT NULL
          AND l_tax            IS NOT NULL
          AND l_returnflag     IS NOT NULL
          AND l_linestatus     IS NOT NULL
          AND l_shipdate       IS NOT NULL
    """,

    "customer": """
        SELECT
            c_custkey,
            c_name,
            c_nationkey,
            c_phone,
            c_acctbal,
            c_mktsegment
        FROM {bronze}.customer
        WHERE c_custkey    IS NOT NULL
          AND c_name       IS NOT NULL
          AND c_nationkey  IS NOT NULL
          AND c_phone      IS NOT NULL
          AND c_acctbal    IS NOT NULL
          AND c_mktsegment IS NOT NULL
    """,
}


def run(spark: "SparkSession", table_name: str) -> int:
    """Cleanse a bronze table and write it to the silver Iceberg namespace.

    Args:
        spark:      Active SparkSession with Nessie catalog configured.
        table_name: Table name — must be a key in SILVER_TRANSFORMS.

    Returns:
        Row count written.
    """
    from spark.config import get_config
    from spark.schemas.ddl import SILVER_ALL

    cfg = get_config()

    log.info("Silver transform: table=%s", table_name)

    # ── Ensure silver namespace + DDL schema in Nessie ────────────────────────
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {cfg.iceberg_catalog}.silver")
    ddl = SILVER_ALL[table_name].format(db=cfg.silver_db)
    spark.sql(ddl)

    # ── Run the transform SQL and INSERT OVERWRITE ────────────────────────────
    select_sql = SILVER_TRANSFORMS[table_name].format(bronze=cfg.bronze_db)
    df = spark.sql(select_sql)
    df.createOrReplaceTempView(f"_silver_{table_name}")
    spark.sql(f"""
        INSERT OVERWRITE {cfg.silver_db}.{table_name}
        SELECT * FROM _silver_{table_name}
    """)

    row_count = spark.sql(f"SELECT COUNT(*) FROM {cfg.silver_db}.{table_name}").collect()[0][0]
    log.info("Written %d rows to %s.%s", row_count, cfg.silver_db, table_name)
    return row_count
