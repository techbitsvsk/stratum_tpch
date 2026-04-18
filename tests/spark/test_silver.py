"""
Tests for spark/jobs/silver_transform.py

Focuses on:
  - revenue derivation correctness (the key column lineage demo)
  - NOT NULL enforcement (silver enforces PKs)
  - Column lineage declarations
"""

from __future__ import annotations

import os
from datetime import date
from decimal import Decimal

import pytest
from pyspark.sql import Row
from pyspark.sql import types as T

from spark.jobs.silver_transform import SILVER_COLUMN_LINEAGE, SILVER_TRANSFORMS


def _db(spark, layer):
    cat = os.environ.get("ICEBERG_CATALOG", "test_catalog")
    return f"{cat}.{layer}"


def _setup_bronze_lineitem(spark):
    """Create bronze.lineitem with test data."""
    cat = os.environ.get("ICEBERG_CATALOG", "test_catalog")
    from spark.schemas.ddl import BRONZE_ALL
    bronze = _db(spark, "bronze")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {cat}.bronze")
    spark.sql(BRONZE_ALL["lineitem"].format(db=bronze))

    schema = T.StructType([
        T.StructField("l_orderkey",      T.LongType()),
        T.StructField("l_partkey",       T.LongType()),
        T.StructField("l_suppkey",       T.LongType()),
        T.StructField("l_linenumber",    T.IntegerType()),
        T.StructField("l_quantity",      T.DecimalType(15, 2)),
        T.StructField("l_extendedprice", T.DecimalType(15, 2)),
        T.StructField("l_discount",      T.DecimalType(15, 2)),
        T.StructField("l_tax",           T.DecimalType(15, 2)),
        T.StructField("l_returnflag",    T.StringType()),
        T.StructField("l_linestatus",    T.StringType()),
        T.StructField("l_shipdate",      T.DateType()),
        T.StructField("l_commitdate",    T.DateType()),
        T.StructField("l_receiptdate",   T.DateType()),
        T.StructField("l_shipinstruct",  T.StringType()),
        T.StructField("l_shipmode",      T.StringType()),
        T.StructField("l_comment",       T.StringType()),
    ])
    rows = [
        Row(1, 10, 20, 1, Decimal("5.00"),  Decimal("100.00"), Decimal("0.10"), Decimal("0.05"),
            "N", "O", date(2024, 1, 10), date(2024, 1, 15), date(2024, 1, 20),
            "DELIVER IN PERSON", "MAIL", "test"),
        Row(1, 11, 21, 2, Decimal("3.00"),  Decimal("200.00"), Decimal("0.05"), Decimal("0.02"),
            "R", "F", date(2024, 2, 10), date(2024, 2, 15), date(2024, 2, 20),
            "NONE", "SHIP", "test2"),
        # Row with NULL l_orderkey — should be filtered out by silver
        Row(None, 12, 22, 3, Decimal("1.00"), Decimal("50.00"), Decimal("0.00"), Decimal("0.01"),
            "A", "F", date(2024, 3, 1), date(2024, 3, 5), date(2024, 3, 10),
            "NONE", "AIR", "null_test"),
    ]
    df = spark.createDataFrame(rows, schema)
    df.createOrReplaceTempView("_src_lineitem")
    spark.sql(f"INSERT OVERWRITE {bronze}.lineitem SELECT * FROM _src_lineitem")


# ── Column lineage declaration tests ──────────────────────────────────────────

class TestSilverColumnLineage:

    def test_all_tables_declared(self):
        assert set(SILVER_COLUMN_LINEAGE.keys()) == {"orders", "lineitem", "customer"}

    def test_revenue_has_two_sources(self):
        sources = SILVER_COLUMN_LINEAGE["lineitem"]["revenue"]
        assert len(sources) == 2
        src_cols = {s[1] for s in sources}
        assert src_cols == {"l_extendedprice", "l_discount"}

    def test_revenue_sources_point_to_bronze_lineitem(self):
        for src_table, src_col in SILVER_COLUMN_LINEAGE["lineitem"]["revenue"]:
            assert "bronze" in src_table
            assert "lineitem" in src_table

    def test_derived_date_columns_point_to_orderdate(self):
        orders = SILVER_COLUMN_LINEAGE["orders"]
        assert orders["order_year"][0][1]  == "o_orderdate"
        assert orders["order_month"][0][1] == "o_orderdate"

    def test_passthrough_columns_have_single_source(self):
        for col, sources in SILVER_COLUMN_LINEAGE["lineitem"].items():
            if col != "revenue":
                assert len(sources) == 1, f"{col} should have 1 source"


# ── Revenue derivation correctness ────────────────────────────────────────────

class TestRevenueDerivation:

    def test_revenue_formula_is_correct(self, spark):
        """revenue = ROUND(l_extendedprice * (1 - l_discount), 2)"""
        _setup_bronze_lineitem(spark)
        cat = os.environ.get("ICEBERG_CATALOG", "test_catalog")
        bronze = _db(spark, "bronze")
        silver = _db(spark, "silver")
        from spark.schemas.ddl import SILVER_ALL
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {cat}.silver")
        spark.sql(SILVER_ALL["lineitem"].format(db=silver))

        sql = SILVER_TRANSFORMS["lineitem"].format(bronze=bronze)
        df = spark.sql(sql)
        rows = {r.l_orderkey: r for r in df.collect() if r.l_orderkey is not None}

        # Row 1: 100.00 * (1 - 0.10) = 90.00
        assert float(rows[1].revenue) == pytest.approx(90.00, abs=0.01) or \
               rows[1].l_linenumber == 1 and float(rows[1].revenue) == pytest.approx(90.00, abs=0.01)

    def test_null_orderkey_rows_filtered(self, spark):
        """Rows with NULL l_orderkey must be dropped in silver."""
        _setup_bronze_lineitem(spark)
        bronze = _db(spark, "bronze")
        sql = SILVER_TRANSFORMS["lineitem"].format(bronze=bronze)
        df = spark.sql(sql)
        null_count = df.filter(df.l_orderkey.isNull()).count()
        assert null_count == 0

    def test_silver_lineitem_row_count(self, spark):
        """Only the 2 non-null rows should pass through."""
        _setup_bronze_lineitem(spark)
        bronze = _db(spark, "bronze")
        sql = SILVER_TRANSFORMS["lineitem"].format(bronze=bronze)
        df = spark.sql(sql)
        assert df.count() == 2


# ── Orders derived columns ─────────────────────────────────────────────────────

class TestSilverOrdersDerivation:

    def test_order_year_and_month_extracted(self, spark):
        cat = os.environ.get("ICEBERG_CATALOG", "test_catalog")
        from spark.schemas.ddl import BRONZE_ALL
        bronze = _db(spark, "bronze")
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {cat}.bronze")
        spark.sql(BRONZE_ALL["orders"].format(db=bronze))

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
        rows = [Row(1, 10, "O", Decimal("500.00"), date(2024, 3, 15), "1-URGENT", "Clerk#001", 0, "test")]
        df = spark.createDataFrame(rows, schema)
        df.createOrReplaceTempView("_src_orders")
        spark.sql(f"INSERT OVERWRITE {bronze}.orders SELECT * FROM _src_orders")

        sql = SILVER_TRANSFORMS["orders"].format(bronze=bronze)
        result = spark.sql(sql).collect()
        assert len(result) == 1
        assert result[0].order_year  == 2024
        assert result[0].order_month == 3
