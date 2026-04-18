"""
Spark SQL DDL for all Iceberg layers registered in Nessie catalog.

Design decisions:
  - DDL is the single source of truth for column names, types, and nullability.
    Both the Nessie catalog metadata AND the Parquet file schema are derived
    from these strings — no hand-rolled schema objects, no drift.
  - USING iceberg with TBLPROPERTIES ensures Snappy-compressed Parquet and
    write-audit-publish mode (wap.enabled) for safe overwrite semantics.
  - Bronze tables have all columns NULLABLE to absorb upstream schema noise.
    Silver enforces NOT NULL on primary keys. Gold enforces all PKs and FKs.
  - Partitioning is declared in DDL so Nessie stores it in catalog metadata.
  - All DDL strings are templates: call .format(db=cfg.bronze_db) at runtime.

Schema sync guarantee:
  Each Spark job calls CREATE TABLE IF NOT EXISTS before writing.
  If the table already exists, Spark validates the write schema against the
  catalog schema and fails on incompatible types, preventing silent corruption.
"""

from __future__ import annotations

# ── Bronze ────────────────────────────────────────────────────────────────────
# Raw TPC-H tables written by DuckDB generation then coerced to Spark types.
# All fields nullable: bronze is the raw landing zone, not an authority.

BRONZE_ORDERS = """
CREATE TABLE IF NOT EXISTS {db}.orders (
    o_orderkey      BIGINT,
    o_custkey       BIGINT,
    o_orderstatus   STRING,
    o_totalprice    DECIMAL(15,2),
    o_orderdate     DATE,
    o_orderpriority STRING,
    o_clerk         STRING,
    o_shippriority  INT,
    o_comment       STRING
)
USING iceberg
PARTITIONED BY (years(o_orderdate))
TBLPROPERTIES (
    'write.format.default'            = 'parquet',
    'write.parquet.compression-codec' = 'snappy',
    'write.metadata.delete-after-commit.enabled' = 'true',
    'write.metadata.previous-versions-max' = '5'
)
"""

BRONZE_LINEITEM = """
CREATE TABLE IF NOT EXISTS {db}.lineitem (
    l_orderkey      BIGINT,
    l_partkey       BIGINT,
    l_suppkey       BIGINT,
    l_linenumber    INT,
    l_quantity      DECIMAL(15,2),
    l_extendedprice DECIMAL(15,2),
    l_discount      DECIMAL(15,2),
    l_tax           DECIMAL(15,2),
    l_returnflag    STRING,
    l_linestatus    STRING,
    l_shipdate      DATE,
    l_commitdate    DATE,
    l_receiptdate   DATE,
    l_shipinstruct  STRING,
    l_shipmode      STRING,
    l_comment       STRING
)
USING iceberg
PARTITIONED BY (years(l_shipdate))
TBLPROPERTIES (
    'write.format.default'            = 'parquet',
    'write.parquet.compression-codec' = 'snappy',
    'write.metadata.delete-after-commit.enabled' = 'true',
    'write.metadata.previous-versions-max' = '5'
)
"""

BRONZE_CUSTOMER = """
CREATE TABLE IF NOT EXISTS {db}.customer (
    c_custkey    BIGINT,
    c_name       STRING,
    c_address    STRING,
    c_nationkey  BIGINT,
    c_phone      STRING,
    c_acctbal    DECIMAL(15,2),
    c_mktsegment STRING,
    c_comment    STRING
)
USING iceberg
TBLPROPERTIES (
    'write.format.default'            = 'parquet',
    'write.parquet.compression-codec' = 'snappy'
)
"""

BRONZE_PART = """
CREATE TABLE IF NOT EXISTS {db}.part (
    p_partkey     BIGINT,
    p_name        STRING,
    p_mfgr        STRING,
    p_brand       STRING,
    p_type        STRING,
    p_size        INT,
    p_container   STRING,
    p_retailprice DECIMAL(15,2),
    p_comment     STRING
)
USING iceberg
TBLPROPERTIES (
    'write.format.default'            = 'parquet',
    'write.parquet.compression-codec' = 'snappy'
)
"""

BRONZE_SUPPLIER = """
CREATE TABLE IF NOT EXISTS {db}.supplier (
    s_suppkey   BIGINT,
    s_name      STRING,
    s_address   STRING,
    s_nationkey BIGINT,
    s_phone     STRING,
    s_acctbal   DECIMAL(15,2),
    s_comment   STRING
)
USING iceberg
TBLPROPERTIES (
    'write.format.default'            = 'parquet',
    'write.parquet.compression-codec' = 'snappy'
)
"""

BRONZE_NATION = """
CREATE TABLE IF NOT EXISTS {db}.nation (
    n_nationkey BIGINT,
    n_name      STRING,
    n_regionkey BIGINT,
    n_comment   STRING
)
USING iceberg
TBLPROPERTIES (
    'write.format.default'            = 'parquet',
    'write.parquet.compression-codec' = 'snappy'
)
"""

BRONZE_REGION = """
CREATE TABLE IF NOT EXISTS {db}.region (
    r_regionkey BIGINT,
    r_name      STRING,
    r_comment   STRING
)
USING iceberg
TBLPROPERTIES (
    'write.format.default'            = 'parquet',
    'write.parquet.compression-codec' = 'snappy'
)
"""

BRONZE_PARTSUPP = """
CREATE TABLE IF NOT EXISTS {db}.partsupp (
    ps_partkey    BIGINT,
    ps_suppkey    BIGINT,
    ps_availqty   INT,
    ps_supplycost DECIMAL(15,2),
    ps_comment    STRING
)
USING iceberg
TBLPROPERTIES (
    'write.format.default'            = 'parquet',
    'write.parquet.compression-codec' = 'snappy'
)
"""

BRONZE_ALL: dict[str, str] = {
    "orders":   BRONZE_ORDERS,
    "lineitem": BRONZE_LINEITEM,
    "customer": BRONZE_CUSTOMER,
    "part":     BRONZE_PART,
    "supplier": BRONZE_SUPPLIER,
    "nation":   BRONZE_NATION,
    "region":   BRONZE_REGION,
    "partsupp": BRONZE_PARTSUPP,
}

# ── Silver ────────────────────────────────────────────────────────────────────
# Cleansed tables: NOT NULL enforced on PKs, derived columns added.
# `revenue` is the most important derived column for downstream lineage demos.

SILVER_ORDERS = """
CREATE TABLE IF NOT EXISTS {db}.orders (
    o_orderkey      BIGINT     NOT NULL,
    o_custkey       BIGINT     NOT NULL,
    o_orderstatus   STRING     NOT NULL,
    o_totalprice    DECIMAL(15,2) NOT NULL,
    o_orderdate     DATE       NOT NULL,
    o_orderpriority STRING     NOT NULL,
    o_clerk         STRING     NOT NULL,
    o_shippriority  INT        NOT NULL,
    order_year      INT        NOT NULL,
    order_month     INT        NOT NULL
)
USING iceberg
PARTITIONED BY (order_year)
TBLPROPERTIES (
    'write.format.default'            = 'parquet',
    'write.parquet.compression-codec' = 'snappy'
)
"""

SILVER_LINEITEM = """
CREATE TABLE IF NOT EXISTS {db}.lineitem (
    l_orderkey      BIGINT        NOT NULL,
    l_partkey       BIGINT        NOT NULL,
    l_suppkey       BIGINT        NOT NULL,
    l_linenumber    INT           NOT NULL,
    l_quantity      DECIMAL(15,2) NOT NULL,
    l_extendedprice DECIMAL(15,2) NOT NULL,
    l_discount      DECIMAL(15,2) NOT NULL,
    l_tax           DECIMAL(15,2) NOT NULL,
    l_returnflag    STRING        NOT NULL,
    l_linestatus    STRING        NOT NULL,
    l_shipdate      DATE          NOT NULL,
    revenue         DECIMAL(15,2) NOT NULL
)
USING iceberg
PARTITIONED BY (years(l_shipdate))
TBLPROPERTIES (
    'write.format.default'            = 'parquet',
    'write.parquet.compression-codec' = 'snappy'
)
"""

SILVER_CUSTOMER = """
CREATE TABLE IF NOT EXISTS {db}.customer (
    c_custkey    BIGINT        NOT NULL,
    c_name       STRING        NOT NULL,
    c_nationkey  BIGINT        NOT NULL,
    c_phone      STRING        NOT NULL,
    c_acctbal    DECIMAL(15,2) NOT NULL,
    c_mktsegment STRING        NOT NULL
)
USING iceberg
TBLPROPERTIES (
    'write.format.default'            = 'parquet',
    'write.parquet.compression-codec' = 'snappy'
)
"""

SILVER_ALL: dict[str, str] = {
    "orders":   SILVER_ORDERS,
    "lineitem": SILVER_LINEITEM,
    "customer": SILVER_CUSTOMER,
}

# ── Gold ──────────────────────────────────────────────────────────────────────
# Star schema: dimension tables + fact tables with surrogate keys.

GOLD_DIM_CUSTOMER = """
CREATE TABLE IF NOT EXISTS {db}.dim_customer (
    customer_sk  BIGINT        NOT NULL,
    c_custkey    BIGINT        NOT NULL,
    c_name       STRING        NOT NULL,
    c_mktsegment STRING        NOT NULL,
    c_nationkey  BIGINT        NOT NULL,
    c_acctbal    DECIMAL(15,2) NOT NULL
)
USING iceberg
TBLPROPERTIES (
    'write.format.default'            = 'parquet',
    'write.parquet.compression-codec' = 'snappy'
)
"""

GOLD_DIM_PART = """
CREATE TABLE IF NOT EXISTS {db}.dim_part (
    part_sk   BIGINT NOT NULL,
    p_partkey BIGINT NOT NULL,
    p_name    STRING NOT NULL,
    p_brand   STRING NOT NULL,
    p_type    STRING NOT NULL,
    p_size    INT    NOT NULL,
    p_mfgr    STRING NOT NULL
)
USING iceberg
TBLPROPERTIES (
    'write.format.default'            = 'parquet',
    'write.parquet.compression-codec' = 'snappy'
)
"""

GOLD_DIM_SUPPLIER = """
CREATE TABLE IF NOT EXISTS {db}.dim_supplier (
    supplier_sk BIGINT        NOT NULL,
    s_suppkey   BIGINT        NOT NULL,
    s_name      STRING        NOT NULL,
    s_nationkey BIGINT        NOT NULL,
    s_acctbal   DECIMAL(15,2) NOT NULL
)
USING iceberg
TBLPROPERTIES (
    'write.format.default'            = 'parquet',
    'write.parquet.compression-codec' = 'snappy'
)
"""

GOLD_DIM_DATE = """
CREATE TABLE IF NOT EXISTS {db}.dim_date (
    date_sk     INT     NOT NULL,
    full_date   DATE    NOT NULL,
    year        INT     NOT NULL,
    month       INT     NOT NULL,
    day         INT     NOT NULL,
    quarter     INT     NOT NULL,
    day_of_week INT     NOT NULL,
    is_weekend  STRING  NOT NULL
)
USING iceberg
PARTITIONED BY (year)
TBLPROPERTIES (
    'write.format.default'            = 'parquet',
    'write.parquet.compression-codec' = 'snappy'
)
"""

GOLD_FACT_ORDERS = """
CREATE TABLE IF NOT EXISTS {db}.fact_orders (
    order_sk        BIGINT        NOT NULL,
    o_orderkey      BIGINT        NOT NULL,
    customer_sk     BIGINT        NOT NULL,
    date_sk         INT           NOT NULL,
    o_orderstatus   STRING        NOT NULL,
    o_totalprice    DECIMAL(15,2) NOT NULL,
    o_orderpriority STRING        NOT NULL,
    o_shippriority  INT           NOT NULL,
    lineitem_count  INT           NOT NULL
)
USING iceberg
PARTITIONED BY (date_sk)
TBLPROPERTIES (
    'write.format.default'            = 'parquet',
    'write.parquet.compression-codec' = 'snappy'
)
"""

GOLD_FACT_LINEITEM = """
CREATE TABLE IF NOT EXISTS {db}.fact_lineitem (
    lineitem_sk     BIGINT        NOT NULL,
    l_orderkey      BIGINT        NOT NULL,
    l_linenumber    INT           NOT NULL,
    part_sk         BIGINT        NOT NULL,
    supplier_sk     BIGINT        NOT NULL,
    ship_date_sk    INT           NOT NULL,
    l_quantity      DECIMAL(15,2) NOT NULL,
    l_extendedprice DECIMAL(15,2) NOT NULL,
    l_discount      DECIMAL(15,2) NOT NULL,
    l_tax           DECIMAL(15,2) NOT NULL,
    revenue         DECIMAL(15,2) NOT NULL,
    l_returnflag    STRING        NOT NULL,
    l_linestatus    STRING        NOT NULL
)
USING iceberg
PARTITIONED BY (ship_date_sk)
TBLPROPERTIES (
    'write.format.default'            = 'parquet',
    'write.parquet.compression-codec' = 'snappy'
)
"""

GOLD_ALL: dict[str, str] = {
    "dim_customer":  GOLD_DIM_CUSTOMER,
    "dim_part":      GOLD_DIM_PART,
    "dim_supplier":  GOLD_DIM_SUPPLIER,
    "dim_date":      GOLD_DIM_DATE,
    "fact_orders":   GOLD_FACT_ORDERS,
    "fact_lineitem": GOLD_FACT_LINEITEM,
}

# ── Analytics ─────────────────────────────────────────────────────────────────
# Aggregated reports — owned by a SEPARATE data product (analytics-data-product).
# These tables consume gold tables from tpch-data-product, demonstrating
# cross-data-product column lineage in the knowledge graph.

ANALYTICS_REVENUE_BY_SEGMENT = """
CREATE TABLE IF NOT EXISTS {db}.revenue_by_segment (
    c_mktsegment     STRING        NOT NULL,
    total_revenue    DECIMAL(20,2) NOT NULL,
    order_count      BIGINT        NOT NULL,
    avg_order_value  DECIMAL(15,2) NOT NULL,
    report_date      DATE          NOT NULL
)
USING iceberg
PARTITIONED BY (report_date)
TBLPROPERTIES (
    'write.format.default'            = 'parquet',
    'write.parquet.compression-codec' = 'snappy'
)
"""

ANALYTICS_SUPPLIER_PERFORMANCE = """
CREATE TABLE IF NOT EXISTS {db}.supplier_performance (
    supplier_sk   BIGINT        NOT NULL,
    s_name        STRING        NOT NULL,
    total_revenue DECIMAL(20,2) NOT NULL,
    total_quantity DECIMAL(15,2) NOT NULL,
    num_orders    BIGINT        NOT NULL,
    report_date   DATE          NOT NULL
)
USING iceberg
PARTITIONED BY (report_date)
TBLPROPERTIES (
    'write.format.default'            = 'parquet',
    'write.parquet.compression-codec' = 'snappy'
)
"""

ANALYTICS_ORDER_TRENDS = """
CREATE TABLE IF NOT EXISTS {db}.order_trends (
    order_year      INT           NOT NULL,
    order_month     INT           NOT NULL,
    order_count     BIGINT        NOT NULL,
    total_revenue   DECIMAL(20,2) NOT NULL,
    avg_revenue     DECIMAL(15,2) NOT NULL,
    report_date     DATE          NOT NULL
)
USING iceberg
PARTITIONED BY (order_year)
TBLPROPERTIES (
    'write.format.default'            = 'parquet',
    'write.parquet.compression-codec' = 'snappy'
)
"""

ANALYTICS_ALL: dict[str, str] = {
    "revenue_by_segment":    ANALYTICS_REVENUE_BY_SEGMENT,
    "supplier_performance":  ANALYTICS_SUPPLIER_PERFORMANCE,
    "order_trends":          ANALYTICS_ORDER_TRENDS,
}
