"""
Tests for spark/jobs/analytics_build.py

Verifies:
  - ANALYTICS_NAMESPACE is 'analytics-data-product' (cross-product boundary)
  - total_revenue traces to gold.fact_lineitem.revenue (not raw columns)
  - All 3 analytics tables are declared
  - SQL templates reference the {gold} placeholder (consume gold, not silver)
"""

from __future__ import annotations

from spark.jobs.analytics_build import (
    ANALYTICS_COLUMN_LINEAGE,
    ANALYTICS_NAMESPACE,
    ANALYTICS_TRANSFORMS,
)


class TestAnalyticsNamespace:

    def test_namespace_is_analytics_data_product(self):
        """The analytics job must use a DIFFERENT namespace from tpch-data-product."""
        assert ANALYTICS_NAMESPACE == "analytics-data-product"

    def test_namespace_differs_from_tpch(self):
        assert ANALYTICS_NAMESPACE != "tpch-data-product"


class TestAnalyticsColumnLineage:

    def test_all_tables_declared(self):
        assert set(ANALYTICS_COLUMN_LINEAGE.keys()) == {
            "revenue_by_segment", "supplier_performance", "order_trends"
        }

    def test_revenue_by_segment_total_revenue_traces_to_gold(self):
        """total_revenue must point to gold.fact_lineitem.revenue, not bronze columns."""
        sources = ANALYTICS_COLUMN_LINEAGE["revenue_by_segment"]["total_revenue"]
        assert len(sources) >= 1
        src_table, src_col = sources[0]
        assert "gold" in src_table
        assert "fact_lineitem" in src_table
        assert src_col == "revenue"

    def test_supplier_performance_total_revenue_traces_to_gold(self):
        sources = ANALYTICS_COLUMN_LINEAGE["supplier_performance"]["total_revenue"]
        assert any("fact_lineitem" in s[0] and s[1] == "revenue" for s in sources)

    def test_order_trends_total_revenue_traces_to_gold(self):
        sources = ANALYTICS_COLUMN_LINEAGE["order_trends"]["total_revenue"]
        assert any("fact_lineitem" in s[0] for s in sources)

    def test_mktsegment_traces_to_dim_customer(self):
        sources = ANALYTICS_COLUMN_LINEAGE["revenue_by_segment"]["c_mktsegment"]
        assert any("dim_customer" in s[0] for s in sources)

    def test_report_date_has_no_column_sources(self):
        """report_date is injected at runtime (CURRENT_DATE) — no upstream column."""
        sources = ANALYTICS_COLUMN_LINEAGE["revenue_by_segment"]["report_date"]
        assert sources == []


class TestAnalyticsTransforms:

    def test_all_tables_have_transforms(self):
        assert set(ANALYTICS_TRANSFORMS.keys()) == {
            "revenue_by_segment", "supplier_performance", "order_trends"
        }

    def test_all_transforms_reference_gold_not_silver(self):
        """Analytics jobs must consume gold tables, not silver."""
        for table, sql in ANALYTICS_TRANSFORMS.items():
            assert "{gold}" in sql, f"{table} SQL does not reference {{gold}}"
            assert "{silver}" not in sql, f"{table} SQL references silver directly"

    def test_revenue_by_segment_groups_by_mktsegment(self):
        sql = ANALYTICS_TRANSFORMS["revenue_by_segment"]
        assert "c_mktsegment" in sql
        assert "GROUP BY" in sql.upper()

    def test_supplier_performance_sums_revenue(self):
        sql = ANALYTICS_TRANSFORMS["supplier_performance"]
        assert "SUM" in sql.upper()
        assert "revenue" in sql

    def test_order_trends_orders_by_year_month(self):
        sql = ANALYTICS_TRANSFORMS["order_trends"]
        assert "year" in sql.lower()
        assert "month" in sql.lower()
