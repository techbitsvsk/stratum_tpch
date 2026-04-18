"""
Bronze ingest job: MinIO Parquet → Spark → Nessie/Iceberg (bronze layer).

Data flow:
  s3://stratum/raw/tpch/<table>/part-0.parquet
    → spark.read.parquet()
    → CREATE TABLE IF NOT EXISTS (DDL sync)
    → INSERT OVERWRITE nessie.bronze.<table>

The raw Parquet files are produced by scripts/generate_tpch.py (DuckDB tpch
extension), which runs as a separate Airflow task BEFORE this job.
This job has zero DuckDB dependency.

Schema sync:
  DDL strings from spark/schemas/ddl.py are executed before every write.
  Spark validates the DataFrame schema against the Nessie catalog schema on
  write, guaranteeing catalog ↔ Parquet alignment without any separate step.

Column lineage:
  Bronze is a direct 1:1 mapping from the raw Parquet source — every output
  column maps directly to its source field.  The operator attaches a
  ColumnLineageDatasetFacet to each output dataset; the transformer stores
  this in Neo4j as Column + DERIVED_FROM edges.

Called by: TpchIngestOperator (spark_operators.py) via bronze_ingest.run(spark, table_name, sf)
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

log = logging.getLogger(__name__)


# ── Column lineage declarations ───────────────────────────────────────────────
# Each entry: output_column → list of (source_namespace, source_column) tuples.
# Bronze is a direct landing layer — all columns are DIRECT copies from source.

BRONZE_COLUMN_LINEAGE: dict[str, dict] = {
    "orders": {
        "o_orderkey":      [("tpch.orders", "o_orderkey")],
        "o_custkey":       [("tpch.orders", "o_custkey")],
        "o_orderstatus":   [("tpch.orders", "o_orderstatus")],
        "o_totalprice":    [("tpch.orders", "o_totalprice")],
        "o_orderdate":     [("tpch.orders", "o_orderdate")],
        "o_orderpriority": [("tpch.orders", "o_orderpriority")],
        "o_clerk":         [("tpch.orders", "o_clerk")],
        "o_shippriority":  [("tpch.orders", "o_shippriority")],
        "o_comment":       [("tpch.orders", "o_comment")],
    },
    "lineitem": {
        "l_orderkey":      [("tpch.lineitem", "l_orderkey")],
        "l_partkey":       [("tpch.lineitem", "l_partkey")],
        "l_suppkey":       [("tpch.lineitem", "l_suppkey")],
        "l_linenumber":    [("tpch.lineitem", "l_linenumber")],
        "l_quantity":      [("tpch.lineitem", "l_quantity")],
        "l_extendedprice": [("tpch.lineitem", "l_extendedprice")],
        "l_discount":      [("tpch.lineitem", "l_discount")],
        "l_tax":           [("tpch.lineitem", "l_tax")],
        "l_returnflag":    [("tpch.lineitem", "l_returnflag")],
        "l_linestatus":    [("tpch.lineitem", "l_linestatus")],
        "l_shipdate":      [("tpch.lineitem", "l_shipdate")],
        "l_commitdate":    [("tpch.lineitem", "l_commitdate")],
        "l_receiptdate":   [("tpch.lineitem", "l_receiptdate")],
        "l_shipinstruct":  [("tpch.lineitem", "l_shipinstruct")],
        "l_shipmode":      [("tpch.lineitem", "l_shipmode")],
        "l_comment":       [("tpch.lineitem", "l_comment")],
    },
    "customer": {
        "c_custkey":    [("tpch.customer", "c_custkey")],
        "c_name":       [("tpch.customer", "c_name")],
        "c_address":    [("tpch.customer", "c_address")],
        "c_nationkey":  [("tpch.customer", "c_nationkey")],
        "c_phone":      [("tpch.customer", "c_phone")],
        "c_acctbal":    [("tpch.customer", "c_acctbal")],
        "c_mktsegment": [("tpch.customer", "c_mktsegment")],
        "c_comment":    [("tpch.customer", "c_comment")],
    },
    "part": {
        "p_partkey":     [("tpch.part", "p_partkey")],
        "p_name":        [("tpch.part", "p_name")],
        "p_mfgr":        [("tpch.part", "p_mfgr")],
        "p_brand":       [("tpch.part", "p_brand")],
        "p_type":        [("tpch.part", "p_type")],
        "p_size":        [("tpch.part", "p_size")],
        "p_container":   [("tpch.part", "p_container")],
        "p_retailprice": [("tpch.part", "p_retailprice")],
        "p_comment":     [("tpch.part", "p_comment")],
    },
    "supplier": {
        "s_suppkey":   [("tpch.supplier", "s_suppkey")],
        "s_name":      [("tpch.supplier", "s_name")],
        "s_address":   [("tpch.supplier", "s_address")],
        "s_nationkey": [("tpch.supplier", "s_nationkey")],
        "s_phone":     [("tpch.supplier", "s_phone")],
        "s_acctbal":   [("tpch.supplier", "s_acctbal")],
        "s_comment":   [("tpch.supplier", "s_comment")],
    },
    "nation": {
        "n_nationkey": [("tpch.nation", "n_nationkey")],
        "n_name":      [("tpch.nation", "n_name")],
        "n_regionkey": [("tpch.nation", "n_regionkey")],
        "n_comment":   [("tpch.nation", "n_comment")],
    },
    "region": {
        "r_regionkey": [("tpch.region", "r_regionkey")],
        "r_name":      [("tpch.region", "r_name")],
        "r_comment":   [("tpch.region", "r_comment")],
    },
    "partsupp": {
        "ps_partkey":    [("tpch.partsupp", "ps_partkey")],
        "ps_suppkey":    [("tpch.partsupp", "ps_suppkey")],
        "ps_availqty":   [("tpch.partsupp", "ps_availqty")],
        "ps_supplycost": [("tpch.partsupp", "ps_supplycost")],
        "ps_comment":    [("tpch.partsupp", "ps_comment")],
    },
}


def run(spark: "SparkSession", table_name: str, scale_factor: float = 0.1) -> int:
    """Read raw TPC-H Parquet from MinIO and write to the bronze Iceberg namespace.

    The raw Parquet files must already exist at:
      s3://stratum/raw/tpch/<table_name>/part-0.parquet

    Run scripts/generate_tpch.py (via TpchGenerateOperator) before this job.

    Args:
        spark:        Active SparkSession with Nessie catalog + S3FileIO configured.
        table_name:   TPC-H table name (orders, lineitem, customer, …).
        scale_factor: Unused — kept for operator API compatibility. Scale factor
                      is controlled by the generate task upstream.

    Returns:
        Row count written.
    """
    from spark.config import get_config
    from spark.schemas.ddl import BRONZE_ALL

    import boto3

    cfg = get_config()
    db_prefix = cfg.bronze_db
    s3_key    = f"raw/tpch/{table_name}/part-0.parquet"
    local_path = f"/tmp/bronze_{table_name}.parquet"

    log.info("Bronze ingest: table=%s  s3=%s/%s", table_name, cfg.minio_bucket, s3_key)

    # ── Step 1: Download raw Parquet from MinIO to local /tmp ─────────────────
    # Using boto3 (AWS SDK v1) avoids adding hadoop-aws to the Spark classpath,
    # which would conflict with iceberg-aws-bundle's SDK v2.
    s3 = boto3.client(
        "s3",
        endpoint_url=cfg.minio_endpoint,
        aws_access_key_id=cfg.minio_access_key,
        aws_secret_access_key=cfg.minio_secret_key,
    )
    s3.download_file(cfg.minio_bucket, s3_key, local_path)
    log.info("Downloaded to %s", local_path)

    # ── Step 2: Ensure bronze namespace + table schema ────────────────────────
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {cfg.iceberg_catalog}.bronze")
    spark.sql(BRONZE_ALL[table_name].format(db=db_prefix))

    # ── Step 3: Read from local Parquet and INSERT OVERWRITE ─────────────────
    df = spark.read.parquet(local_path)
    df.createOrReplaceTempView(f"_src_{table_name}")
    spark.sql(f"INSERT OVERWRITE {db_prefix}.{table_name} SELECT * FROM _src_{table_name}")

    row_count = spark.sql(f"SELECT COUNT(*) FROM {db_prefix}.{table_name}").collect()[0][0]
    log.info("Written %d rows to %s.%s", row_count, db_prefix, table_name)
    return row_count
