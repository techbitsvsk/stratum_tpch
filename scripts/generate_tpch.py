"""
scripts/generate_tpch.py
========================
Generate all 8 TPC-H tables via DuckDB and upload them as Parquet to MinIO.

This is a STANDALONE data-preparation script — it is NOT a Spark job.
DuckDB is used here only for TPC-H generation (dbgen extension).
The Spark bronze ingest job reads the resulting Parquet files from MinIO;
it has no DuckDB dependency at all.

Output layout in MinIO (bucket=stratum):
  raw/tpch/orders/part-0.parquet
  raw/tpch/lineitem/part-0.parquet
  raw/tpch/customer/part-0.parquet
  raw/tpch/part/part-0.parquet
  raw/tpch/supplier/part-0.parquet
  raw/tpch/nation/part-0.parquet
  raw/tpch/region/part-0.parquet
  raw/tpch/partsupp/part-0.parquet

Usage:
  pip install duckdb pyarrow boto3
  python scripts/generate_tpch.py [--sf 0.1] [--tables orders,lineitem,...]

Called by: TpchGenerateOperator in airflow/plugins/spark_operators.py
"""

from __future__ import annotations

import argparse
import io
import logging
import os
import time

import boto3
import duckdb
import pyarrow.parquet as pq
from botocore.exceptions import ClientError

log = logging.getLogger(__name__)

TPCH_TABLES = [
    "orders", "lineitem", "customer",
    "part", "supplier", "nation", "region", "partsupp",
]

MINIO_ENDPOINT   = os.environ.get("MINIO_ENDPOINT",   "http://minio:9000")
MINIO_ACCESS_KEY = os.environ.get("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.environ.get("MINIO_SECRET_KEY", "minioadmin")
MINIO_BUCKET     = os.environ.get("MINIO_BUCKET",     "stratum")
RAW_PREFIX       = "raw/tpch"


def _s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        region_name="us-east-1",
    )


def _ensure_bucket(s3) -> None:
    try:
        s3.head_bucket(Bucket=MINIO_BUCKET)
    except ClientError:
        s3.create_bucket(Bucket=MINIO_BUCKET)
        log.info("Created bucket '%s'", MINIO_BUCKET)


def generate(scale_factor: float, tables: list[str]) -> dict[str, int]:
    """Generate TPC-H data with DuckDB and upload Parquet files to MinIO.

    Args:
        scale_factor: TPC-H scale factor. 0.1 ≈ 100 MB raw; 1.0 ≈ 1 GB.
        tables:       Subset of TPCH_TABLES to generate (default: all).

    Returns:
        Dict mapping table name → row count written.
    """
    log.info("Generating TPC-H data: sf=%.2f tables=%s", scale_factor, tables)
    t0 = time.time()

    s3 = _s3_client()
    _ensure_bucket(s3)

    conn = duckdb.connect()
    conn.execute("INSTALL tpch; LOAD tpch;")
    conn.execute(f"CALL dbgen(sf={scale_factor})")

    row_counts: dict[str, int] = {}

    for table in tables:
        arrow_table = conn.execute(f"SELECT * FROM {table}").fetch_arrow_table()
        row_counts[table] = len(arrow_table)

        # Serialize to in-memory Parquet (Snappy) then upload to MinIO
        buf = io.BytesIO()
        pq.write_table(
            arrow_table,
            buf,
            compression="snappy",
            row_group_size=100_000,
        )
        size_mb = buf.getbuffer().nbytes / 1_048_576
        buf.seek(0)

        s3_key = f"{RAW_PREFIX}/{table}/part-0.parquet"
        s3.upload_fileobj(buf, MINIO_BUCKET, s3_key)
        log.info(
            "Uploaded s3://%s/%s  (%d rows, %.1f MB)",
            MINIO_BUCKET, s3_key,
            row_counts[table],
            size_mb,
        )

    conn.close()
    elapsed = time.time() - t0
    log.info("TPC-H generation done in %.1fs  tables=%s", elapsed, list(row_counts))
    return row_counts


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")

    parser = argparse.ArgumentParser(description="Generate TPC-H Parquet files → MinIO.")
    parser.add_argument(
        "--sf", type=float, default=0.1,
        help="TPC-H scale factor (default: 0.1 ≈ 100 MB raw)",
    )
    parser.add_argument(
        "--tables",
        default=",".join(TPCH_TABLES),
        help=f"Comma-separated list of tables (default: all 8)",
    )
    args = parser.parse_args()

    tables = [t.strip() for t in args.tables.split(",")]
    unknown = set(tables) - set(TPCH_TABLES)
    if unknown:
        parser.error(f"Unknown tables: {unknown}. Valid: {', '.join(TPCH_TABLES)}")

    counts = generate(args.sf, tables)
    for tbl, n in counts.items():
        print(f"  {tbl:<12} {n:>10,} rows  →  s3://{MINIO_BUCKET}/{RAW_PREFIX}/{tbl}/part-0.parquet")


if __name__ == "__main__":
    main()
