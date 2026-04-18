"""
Tests for lineage/ol_consumer/transformer.py

Verifies:
  - data_product_id derived from event.job.namespace (not hardcoded)
  - ColumnLineageDatasetFacet produces Column nodes + DERIVED_FROM edges
  - revenue lineage produces correct DERIVED_FROM chain
  - analytics-data-product events produce correct data_product_id
  - UPSTREAM_OF edges are generated for each (input, output) pair
"""

from __future__ import annotations

import sys
import os

import pytest

# transformer imports from its own package directory
sys.path.insert(0, str(
    os.path.join(os.path.dirname(__file__), "../../lineage/ol_consumer")
))

from models import (
    ColumnLineageDatasetFacet, ColumnLineageField, ColumnLineageInputField,
    Dataset, Job, Run, RunEvent, RunState,
)
from transformer import event_to_statements, _infer_job_type


# ── Fixtures ──────────────────────────────────────────────────────────────────

def _make_event(
    job_namespace: str,
    job_name: str,
    inputs: list[Dataset],
    outputs: list[Dataset],
    state: RunState = RunState.COMPLETE,
) -> RunEvent:
    from datetime import datetime, timezone
    return RunEvent(
        eventType=state,
        eventTime=datetime(2024, 6, 1, 12, 0, 0, tzinfo=timezone.utc),
        run=Run(runId="test-run-001"),
        job=Job(namespace=job_namespace, name=job_name),
        inputs=inputs,
        outputs=outputs,
    )


def _revenue_lineage_facet() -> dict:
    """ColumnLineageDatasetFacet for silver.lineitem with revenue derived column."""
    return {
        "columnLineage": {
            "_producer": "tpch-data-product",
            "_schemaURL": "https://openlineage.io/spec/facets/1-0-3/ColumnLineageDatasetFacet.json",
            "fields": {
                "revenue": {
                    "inputFields": [
                        {
                            "namespace": "s3://stratum",
                            "name": "bronze/lineitem",
                            "field": "l_extendedprice",
                        },
                        {
                            "namespace": "s3://stratum",
                            "name": "bronze/lineitem",
                            "field": "l_discount",
                        },
                    ]
                }
            },
        }
    }


# ── Job type inference ─────────────────────────────────────────────────────────

class TestInferJobType:

    def test_bronze_ingest(self):
        assert _infer_job_type("tpch_ingest.bronze_orders") == "ingestion"

    def test_generate_task(self):
        assert _infer_job_type("tpch_ingest.generate_tpch") == "ingestion"

    def test_silver_transform(self):
        assert _infer_job_type("tpch_silver.silver_lineitem") == "transformation"

    def test_gold_build(self):
        assert _infer_job_type("tpch_gold.build_fact_orders") == "aggregation"

    def test_analytics_build(self):
        assert _infer_job_type("tpch_analytics.build_revenue_by_segment") == "aggregation"

    def test_unknown(self):
        assert _infer_job_type("something.weird") == "unknown"


# ── data_product_id from namespace ────────────────────────────────────────────

class TestDataProductFromNamespace:

    def test_tpch_product_id_in_job_stmt(self):
        event = _make_event(
            job_namespace="tpch-data-product",
            job_name="tpch_silver.silver_lineitem",
            inputs=[Dataset(namespace="s3://stratum", name="bronze/lineitem")],
            outputs=[Dataset(namespace="s3://stratum", name="silver/lineitem")],
        )
        stmts = event_to_statements(event)
        job_stmt = next(s for s in stmts if "Job" in s and "MERGE" in s and "SET" in s)
        assert "tpch-data-product" in job_stmt

    def test_analytics_product_id_in_job_stmt(self):
        event = _make_event(
            job_namespace="analytics-data-product",
            job_name="tpch_analytics.build_revenue_by_segment",
            inputs=[Dataset(namespace="s3://stratum", name="gold/fact_lineitem")],
            outputs=[Dataset(namespace="s3://stratum", name="analytics/revenue_by_segment")],
        )
        stmts = event_to_statements(event)
        job_stmt = next(s for s in stmts if "Job" in s and "MERGE" in s and "SET" in s)
        assert "analytics-data-product" in job_stmt
        assert "tpch-data-product" not in job_stmt

    def test_output_dataset_gets_correct_product_id(self):
        event = _make_event(
            job_namespace="analytics-data-product",
            job_name="tpch_analytics.build_revenue_by_segment",
            inputs=[Dataset(namespace="s3://stratum", name="gold/fact_lineitem")],
            outputs=[Dataset(namespace="s3://stratum", name="analytics/revenue_by_segment")],
        )
        stmts = event_to_statements(event)
        ds_stmts = [s for s in stmts if "Dataset" in s and "analytics/revenue_by_segment" in s]
        assert any("analytics-data-product" in s for s in ds_stmts)


# ── Column lineage → Cypher ────────────────────────────────────────────────────

class TestColumnLineageCypher:

    def test_column_nodes_generated(self):
        out_ds = Dataset(
            namespace="s3://stratum",
            name="silver/lineitem",
            facets=_revenue_lineage_facet(),
        )
        event = _make_event(
            job_namespace="tpch-data-product",
            job_name="tpch_silver.silver_lineitem",
            inputs=[Dataset(namespace="s3://stratum", name="bronze/lineitem")],
            outputs=[out_ds],
        )
        stmts = event_to_statements(event)
        col_stmts = [s for s in stmts if "Column" in s and "MERGE" in s]
        assert len(col_stmts) >= 3  # revenue output + 2 input columns

    def test_derived_from_edges_generated(self):
        out_ds = Dataset(
            namespace="s3://stratum",
            name="silver/lineitem",
            facets=_revenue_lineage_facet(),
        )
        event = _make_event(
            job_namespace="tpch-data-product",
            job_name="tpch_silver.silver_lineitem",
            inputs=[Dataset(namespace="s3://stratum", name="bronze/lineitem")],
            outputs=[out_ds],
        )
        stmts = event_to_statements(event)
        derived_stmts = [s for s in stmts if "DERIVED_FROM" in s]
        assert len(derived_stmts) == 2  # one per input field (extendedprice, discount)

    def test_revenue_derived_from_extendedprice(self):
        out_ds = Dataset(
            namespace="s3://stratum",
            name="silver/lineitem",
            facets=_revenue_lineage_facet(),
        )
        event = _make_event(
            job_namespace="tpch-data-product",
            job_name="tpch_silver.silver_lineitem",
            inputs=[Dataset(namespace="s3://stratum", name="bronze/lineitem")],
            outputs=[out_ds],
        )
        stmts = event_to_statements(event)
        derived_stmts = [s for s in stmts if "DERIVED_FROM" in s]
        combined = " ".join(derived_stmts)
        assert "l_extendedprice" in combined
        assert "l_discount" in combined

    def test_field_of_edges_generated(self):
        out_ds = Dataset(
            namespace="s3://stratum",
            name="silver/lineitem",
            facets=_revenue_lineage_facet(),
        )
        event = _make_event(
            job_namespace="tpch-data-product",
            job_name="tpch_silver.silver_lineitem",
            inputs=[Dataset(namespace="s3://stratum", name="bronze/lineitem")],
            outputs=[out_ds],
        )
        stmts = event_to_statements(event)
        field_of_stmts = [s for s in stmts if "FIELD_OF" in s]
        assert len(field_of_stmts) >= 3

    def test_no_column_stmts_without_facet(self):
        """Events without ColumnLineageDatasetFacet should produce no Column nodes."""
        out_ds = Dataset(namespace="s3://stratum", name="bronze/orders")
        event = _make_event(
            job_namespace="tpch-data-product",
            job_name="tpch_ingest.bronze_orders",
            inputs=[Dataset(namespace="tpch://raw", name="tpch/orders")],
            outputs=[out_ds],
        )
        stmts = event_to_statements(event)
        col_stmts = [s for s in stmts if "Column" in s]
        assert len(col_stmts) == 0


# ── UPSTREAM_OF edges ─────────────────────────────────────────────────────────

class TestUpstreamOf:

    def test_upstream_of_generated_per_pair(self):
        in1 = Dataset(namespace="s3://stratum", name="bronze/lineitem")
        in2 = Dataset(namespace="s3://stratum", name="bronze/orders")
        out = Dataset(namespace="s3://stratum", name="silver/lineitem")
        event = _make_event(
            job_namespace="tpch-data-product",
            job_name="tpch_silver.silver_lineitem",
            inputs=[in1, in2],
            outputs=[out],
        )
        stmts = event_to_statements(event)
        upstream_stmts = [s for s in stmts if "UPSTREAM_OF" in s]
        assert len(upstream_stmts) == 2

    def test_upstream_of_correct_direction(self):
        inp = Dataset(namespace="s3://stratum", name="bronze/orders")
        out = Dataset(namespace="s3://stratum", name="silver/orders")
        event = _make_event(
            job_namespace="tpch-data-product",
            job_name="tpch_silver.silver_orders",
            inputs=[inp],
            outputs=[out],
        )
        stmts = event_to_statements(event)
        upstream_stmt = next(s for s in stmts if "UPSTREAM_OF" in s)
        # src should appear before dst in the MATCH clause
        src_pos = upstream_stmt.find("bronze/orders")
        dst_pos = upstream_stmt.find("silver/orders")
        assert src_pos < dst_pos
