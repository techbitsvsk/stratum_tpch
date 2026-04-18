"""
Tests for spark/jobs/bronze_ingest.py

Uses the session-scoped SparkSession from conftest.py (Hadoop catalog, no Nessie).
Parquet data is generated inline using spark.createDataFrame() rather than
reading from MinIO — the run() function is not called directly here since it
depends on S3 connectivity.  Instead we test the DDL and INSERT logic directly.
"""

from __future__ import annotations

import os

import pytest
from pyspark.sql import Row
from pyspark.sql import types as T

from spark.jobs.bronze_ingest import BRONZE_COLUMN_LINEAGE


# ── Helpers ────────────────────────────────────────────────────────────────────

def _bronze_db(spark):
    cat = os.environ.get("ICEBERG_CATALOG", "test_catalog")
    return f"{cat}.bronze"


def _ensure_bronze_ns(spark):
    cat = os.environ.get("ICEBERG_CATALOG", "test_catalog")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {cat}.bronze")


# ── Column lineage declaration tests ──────────────────────────────────────────

class TestBronzeColumnLineage:
    EXPECTED_TABLES = {
        "orders", "lineitem", "customer", "part",
        "supplier", "nation", "region", "partsupp",
    }

    def test_all_tables_declared(self):
        assert set(BRONZE_COLUMN_LINEAGE.keys()) == self.EXPECTED_TABLES

    def test_orders_all_columns_present(self):
        cols = set(BRONZE_COLUMN_LINEAGE["orders"].keys())
        assert "o_orderkey" in cols
        assert "o_totalprice" in cols
        assert "o_comment" in cols
        assert len(cols) == 9

    def test_lineitem_all_columns_present(self):
        cols = set(BRONZE_COLUMN_LINEAGE["lineitem"].keys())
        assert "l_extendedprice" in cols
        assert "l_discount" in cols
        assert len(cols) == 16

    def test_each_column_has_source(self):
        for table, cols in BRONZE_COLUMN_LINEAGE.items():
            for col, sources in cols.items():
                assert len(sources) >= 1, f"{table}.{col} has no sources"

    def test_source_format_is_tuple_pair(self):
        for table, cols in BRONZE_COLUMN_LINEAGE.items():
            for col, sources in cols.items():
                for src in sources:
                    assert len(src) == 2, f"{table}.{col} source {src} is not a 2-tuple"
                    assert isinstance(src[0], str)
                    assert isinstance(src[1], str)

    def test_bronze_sources_reference_tpch_namespace(self):
        # All bronze column sources should come from tpch.<table>
        for table, cols in BRONZE_COLUMN_LINEAGE.items():
            for col, sources in cols.items():
                for src_table, src_col in sources:
                    assert src_table.startswith("tpch."), (
                        f"{table}.{col}: expected tpch. source, got {src_table}"
                    )


# ── DDL + write tests ─────────────────────────────────────────────────────────

class TestBronzeDDL:

    def test_orders_ddl_creates_table(self, spark):
        from spark.schemas.ddl import BRONZE_ALL
        _ensure_bronze_ns(spark)
        db = _bronze_db(spark)
        spark.sql(BRONZE_ALL["orders"].format(db=db))
        tables = [r.tableName for r in spark.sql(f"SHOW TABLES IN {db}").collect()]
        assert "orders" in tables

    def test_orders_schema_has_correct_columns(self, spark):
        from spark.schemas.ddl import BRONZE_ALL
        _ensure_bronze_ns(spark)
        db = _bronze_db(spark)
        spark.sql(BRONZE_ALL["orders"].format(db=db))
        schema = spark.table(f"{db}.orders").schema
        col_names = {f.name for f in schema.fields}
        assert col_names == {
            "o_orderkey", "o_custkey", "o_orderstatus", "o_totalprice",
            "o_orderdate", "o_orderpriority", "o_clerk", "o_shippriority", "o_comment",
        }

    def test_lineitem_ddl_creates_table(self, spark):
        from spark.schemas.ddl import BRONZE_ALL
        _ensure_bronze_ns(spark)
        db = _bronze_db(spark)
        spark.sql(BRONZE_ALL["lineitem"].format(db=db))
        tables = [r.tableName for r in spark.sql(f"SHOW TABLES IN {db}").collect()]
        assert "lineitem" in tables

    def test_insert_overwrite_orders(self, spark):
        from spark.schemas.ddl import BRONZE_ALL
        _ensure_bronze_ns(spark)
        db = _bronze_db(spark)
        spark.sql(BRONZE_ALL["orders"].format(db=db))

        schema = T.StructType([
            T.StructField("o_orderkey",      T.LongType()),
            T.StructField("o_custkey",       T.LongType()),
            T.StructField("o_orderstatus",   T.StringType()),
            T.StructField("o_totalprice",    T.DecimalType(15, 2)),
            T.StructField("o_orderdate",     T.DateType()),
            T.StructField("o_orderpriority", T.StringType()),
            T.StructField("o_clerk",         T.StringType()),
            T.StructField("o_shippriority",  T.IntegerType()),
            T.StructField("o_comment",       T.StringType()),
        ])
        from datetime import date
        rows = [Row(1, 100, "O", None, date(2024, 1, 15), "1-URGENT", "Clerk#001", 0, "test")]
        df = spark.createDataFrame(rows, schema)
        df.createOrReplaceTempView("_src_orders")
        spark.sql(f"INSERT OVERWRITE {db}.orders SELECT * FROM _src_orders")

        count = spark.table(f"{db}.orders").count()
        assert count == 1

    def test_idempotent_create_table(self, spark):
        from spark.schemas.ddl import BRONZE_ALL
        _ensure_bronze_ns(spark)
        db = _bronze_db(spark)
        # Run twice — IF NOT EXISTS makes it idempotent
        spark.sql(BRONZE_ALL["customer"].format(db=db))
        spark.sql(BRONZE_ALL["customer"].format(db=db))  # should not raise
        tables = [r.tableName for r in spark.sql(f"SHOW TABLES IN {db}").collect()]
        assert "customer" in tables
