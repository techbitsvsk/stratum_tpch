"""
Tests for spark/jobs/gold_build.py

Verifies column lineage declarations and that the key revenue passthrough
exists: fact_lineitem.revenue ← silver.lineitem.revenue.
"""

from __future__ import annotations

from spark.jobs.gold_build import GOLD_COLUMN_LINEAGE, GOLD_TRANSFORMS


class TestGoldColumnLineage:

    def test_all_tables_declared(self):
        expected = {
            "dim_customer", "dim_part", "dim_supplier", "dim_date",
            "fact_orders", "fact_lineitem",
        }
        assert set(GOLD_COLUMN_LINEAGE.keys()) == expected

    def test_fact_lineitem_revenue_traces_to_silver(self):
        """revenue in fact_lineitem must point to silver.lineitem.revenue."""
        sources = GOLD_COLUMN_LINEAGE["fact_lineitem"]["revenue"]
        assert len(sources) == 1
        src_table, src_col = sources[0]
        assert "silver" in src_table
        assert "lineitem" in src_table
        assert src_col == "revenue"

    def test_fact_lineitem_has_all_expected_columns(self):
        cols = set(GOLD_COLUMN_LINEAGE["fact_lineitem"].keys())
        required = {
            "lineitem_sk", "l_orderkey", "l_linenumber",
            "part_sk", "supplier_sk", "ship_date_sk",
            "l_quantity", "l_extendedprice", "l_discount", "l_tax",
            "revenue", "l_returnflag", "l_linestatus",
        }
        assert required <= cols

    def test_surrogate_keys_trace_back_to_natural_keys(self):
        """Surrogate keys should still point to a source column, not be empty."""
        for table in ("dim_customer", "dim_part", "dim_supplier"):
            sk_col = {"dim_customer": "customer_sk", "dim_part": "part_sk",
                      "dim_supplier": "supplier_sk"}[table]
            sources = GOLD_COLUMN_LINEAGE[table][sk_col]
            assert len(sources) >= 1, f"{table}.{sk_col} has no lineage source"

    def test_fact_orders_customer_sk_traces_to_silver_orders(self):
        sources = GOLD_COLUMN_LINEAGE["fact_orders"]["customer_sk"]
        assert any("orders" in s[0] for s in sources)

    def test_dim_date_columns_trace_to_orders(self):
        for col in ("year", "month", "day", "quarter", "day_of_week", "is_weekend"):
            sources = GOLD_COLUMN_LINEAGE["dim_date"][col]
            assert len(sources) >= 1, f"dim_date.{col} has no source"


class TestGoldTransforms:

    def test_all_tables_have_transforms(self):
        expected = {
            "dim_customer", "dim_part", "dim_supplier", "dim_date",
            "fact_orders", "fact_lineitem",
        }
        assert set(GOLD_TRANSFORMS.keys()) == expected

    def test_dim_customer_sql_uses_silver(self):
        sql = GOLD_TRANSFORMS["dim_customer"]
        assert "{silver}" in sql
        assert "c_custkey" in sql
        assert "monotonically_increasing_id" in sql

    def test_fact_lineitem_sql_selects_revenue(self):
        sql = GOLD_TRANSFORMS["fact_lineitem"]
        assert "li.revenue" in sql

    def test_fact_orders_sql_joins_dim_customer(self):
        sql = GOLD_TRANSFORMS["fact_orders"]
        assert "dim_customer" in sql
        assert "customer_sk" in sql
