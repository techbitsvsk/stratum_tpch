"""
Data product registration and lineage contract endpoints.

Marketplace integration flow:
  1. Marketplace calls GET /lineage/data-product to discover available products.
  2. User calls POST /lineage/query with a natural language question.
  3. The platform calls GET /lineage/dataset/{name} and GET /lineage/impact/{name}
     to build cross-product lineage views.
  4. Column-level endpoints: GET /lineage/column/{dataset}/{column} traces
     a specific column's upstream derivation path.
"""

from __future__ import annotations

import os

from fastapi import APIRouter
from neo4j import GraphDatabase

router = APIRouter(prefix="/lineage", tags=["data-product"])


def _neo4j():
    return GraphDatabase.driver(
        os.environ["NEO4J_URI"],
        auth=(os.environ["NEO4J_USER"], os.environ["NEO4J_PASSWORD"]),
    )


def _query(cypher: str, params: dict | None = None) -> list[dict]:
    driver = _neo4j()
    with driver.session() as s:
        result = s.run(cypher, params or {})
        records = [dict(r) for r in result]
    driver.close()
    return records


# ── Product discovery ──────────────────────────────────────────────────────────

@router.get("/data-product")
async def get_data_product_card():
    """Return registration cards for all known data products.

    The marketplace calls this to discover what this service exposes.
    """
    products = _query("MATCH (dp:DataProduct) RETURN dp ORDER BY dp.id")
    datasets = _query(
        """
        MATCH (d:Dataset)-[:BELONGS_TO]->(dp:DataProduct)
        RETURN d.name AS name, d.layer AS layer, d.row_count AS row_count,
               dp.id AS data_product
        ORDER BY dp.id, d.layer, d.name
        """
    )
    return {
        "data_products":   [dict(r["dp"]) for r in products],
        "datasets":        datasets,
        "lineage_api":     f"http://nlp-api:{os.environ.get('PORT', 8001)}",
        "query_endpoint":  "/lineage/query",
    }


# ── Natural language query ─────────────────────────────────────────────────────

@router.post("/query")
async def lineage_query(body: dict):
    """Run a natural language lineage question via Text2Cypher.

    Request: { "question": "Where does total_revenue come from?" }
    Returns: { answer, cypher, records, error }
    """
    from cypher_gen import query_lineage
    question = body.get("question", "")
    if not question:
        return {"error": "question is required"}
    return query_lineage(question)


# ── Dataset lineage ────────────────────────────────────────────────────────────

@router.get("/dataset/{dataset_name}")
async def dataset_lineage(dataset_name: str):
    """Upstream + downstream trace for a dataset (matched by ENDS WITH)."""
    upstream = _query(
        """
        MATCH path = (src:Dataset)-[:UPSTREAM_OF*1..]->(target:Dataset)
        WHERE target.name ENDS WITH $name
        RETURN src.name AS source, src.layer AS layer,
               src.data_product_id AS data_product, length(path) AS hops
        ORDER BY hops
        """,
        {"name": dataset_name},
    )
    downstream = _query(
        """
        MATCH path = (target:Dataset)-[:UPSTREAM_OF*1..]->(dst:Dataset)
        WHERE target.name ENDS WITH $name
        RETURN dst.name AS destination, dst.layer AS layer,
               dst.data_product_id AS data_product, length(path) AS hops
        ORDER BY hops
        """,
        {"name": dataset_name},
    )
    return {"dataset": dataset_name, "upstream": upstream, "downstream": downstream}


@router.get("/impact/{dataset_name}")
async def impact_analysis(dataset_name: str):
    """Impact analysis: which datasets and jobs break if this dataset changes."""
    affected = _query(
        """
        MATCH (src:Dataset)-[:UPSTREAM_OF*1..]->(affected:Dataset)
        WHERE src.name ENDS WITH $name
        MATCH (j:Job)-[:CONSUMES]->(affected)
        RETURN DISTINCT affected.name AS dataset, affected.layer AS layer,
               affected.data_product_id AS data_product,
               collect(DISTINCT j.name) AS consuming_jobs
        ORDER BY affected.layer
        """,
        {"name": dataset_name},
    )
    return {
        "source_dataset":    dataset_name,
        "affected_datasets": len(affected),
        "impact":            affected,
    }


# ── Column lineage ─────────────────────────────────────────────────────────────

@router.get("/column/{dataset_name}/{column_name}")
async def column_lineage(dataset_name: str, column_name: str):
    """Trace a column's full upstream derivation path via DERIVED_FROM edges.

    Example:
      GET /lineage/column/silver.lineitem/revenue
      → shows bronze.lineitem.l_extendedprice and bronze.lineitem.l_discount

    Args:
        dataset_name: Dataset name fragment (matched by CONTAINS).
        column_name:  Column name (exact match).
    """
    upstream = _query(
        """
        MATCH path = (out_c:Column)-[:DERIVED_FROM*1..10]->(in_c:Column)
        WHERE out_c.id CONTAINS $dataset AND out_c.name = $col
        RETURN in_c.id AS source_column, in_c.dataset_id AS source_dataset,
               length(path) AS hops
        ORDER BY hops
        """,
        {"dataset": dataset_name, "col": column_name},
    )
    return {
        "column":   f"{dataset_name}/{column_name}",
        "upstream": upstream,
    }


@router.get("/impact/column/{dataset_name}/{column_name}")
async def column_impact(dataset_name: str, column_name: str):
    """Impact analysis: which downstream columns depend on this source column.

    Useful for understanding the blast radius of changing a source column.

    Example:
      GET /lineage/impact/column/bronze.lineitem/l_extendedprice
      → shows silver.lineitem.revenue, gold.fact_lineitem.revenue,
              analytics.revenue_by_segment.total_revenue
    """
    affected = _query(
        """
        MATCH path = (out_c:Column)-[:DERIVED_FROM*1..10]->(src_c:Column)
        WHERE src_c.id CONTAINS $dataset AND src_c.name = $col
        RETURN out_c.id AS affected_column, out_c.dataset_id AS affected_dataset,
               length(path) AS hops
        ORDER BY hops
        """,
        {"dataset": dataset_name, "col": column_name},
    )
    return {
        "source_column":    f"{dataset_name}/{column_name}",
        "affected_columns": len(affected),
        "impact":           affected,
    }
