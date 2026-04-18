"""
OpenLineage RunEvent → Neo4j MERGE statements.

Key changes from v1:
  - data_product_id derived from event.job.namespace (not hardcoded).
    'tpch-data-product' and 'analytics-data-product' both handled correctly.
  - ColumnLineageDatasetFacet parsed into Column nodes + DERIVED_FROM edges.
    Column id = '<dataset_id>/<column_name>' (globally unique).

Graph additions (column lineage):
  (:Column { id, name, dataset_id, data_type })
  (:Column)-[:FIELD_OF]->(:Dataset)
  (:Column)-[:DERIVED_FROM]->(:Column)    // output col ← input col(s)

UPSTREAM_OF and DERIVED_FROM are both materialised at write time for
O(hops) traversal without JOIN-equivalent computation at query time.
"""

from __future__ import annotations

from models import RunEvent, RunState, Dataset, Job, ColumnLineageDatasetFacet


def _escape(s: str) -> str:
    return s.replace("\\", "\\\\").replace("'", "\\'")


def _job_id(job: Job) -> str:
    return f"{job.namespace}/{job.name}"


def _infer_job_type(job_name: str) -> str:
    name = job_name.lower()
    if "ingest" in name or "generate" in name or "bronze" in name:
        return "ingestion"
    if "silver" in name:
        return "transformation"
    if "gold" in name or "build" in name or "dim" in name or "fact" in name:
        return "aggregation"
    if "analytics" in name:
        return "aggregation"
    return "unknown"


def _column_statements(
    dataset: Dataset,
    col_lineage: ColumnLineageDatasetFacet,
    data_product_id: str,
    event_time: str,
) -> list[str]:
    """Generate Cypher for Column nodes, FIELD_OF, and DERIVED_FROM edges.

    For each output column:
      1. MERGE Column node with id = '<dataset_id>/<col_name>'
      2. MERGE (Column)-[:FIELD_OF]->(Dataset)
      3. For each input field:
           MERGE input Column node
           MERGE (output Column)-[:DERIVED_FROM]->(input Column)
    """
    stmts: list[str] = []
    out_ds_id = _escape(dataset.id)

    for out_col, field_info in col_lineage.fields.items():
        out_col_name = _escape(out_col)
        out_col_id   = _escape(f"{dataset.id}/{out_col}")

        # Output Column node
        stmts.append(f"""
MERGE (c:Column {{id: '{out_col_id}'}})
SET c.name            = '{out_col_name}',
    c.dataset_id      = '{out_ds_id}',
    c.data_product_id = '{_escape(data_product_id)}',
    c.updated_at      = '{event_time}'
""".strip())

        # (Column)-[:FIELD_OF]->(Dataset)
        stmts.append(f"""
MATCH (c:Column {{id: '{out_col_id}'}}), (d:Dataset {{id: '{out_ds_id}'}})
MERGE (c)-[:FIELD_OF]->(d)
""".strip())

        # For each input field → DERIVED_FROM edge
        for inp in field_info.inputFields:
            inp_ds_id    = _escape(f"{inp.namespace}/{inp.name}")
            inp_col_id   = _escape(f"{inp.namespace}/{inp.name}/{inp.field}")
            inp_col_name = _escape(inp.field)

            # Ensure input Dataset node exists (may not have been written yet)
            inp_layer = inp.name.split("/")[0] if "/" in inp.name else "unknown"
            stmts.append(f"""
MERGE (d:Dataset {{id: '{inp_ds_id}'}})
SET d.name      = '{_escape(inp.name)}',
    d.namespace = '{_escape(inp.namespace)}',
    d.layer     = '{inp_layer}'
""".strip())

            # Input Column node
            stmts.append(f"""
MERGE (c:Column {{id: '{inp_col_id}'}})
SET c.name       = '{inp_col_name}',
    c.dataset_id = '{inp_ds_id}'
""".strip())

            stmts.append(f"""
MATCH (ic:Column {{id: '{inp_col_id}'}}), (d:Dataset {{id: '{inp_ds_id}'}})
MERGE (ic)-[:FIELD_OF]->(d)
""".strip())

            # DERIVED_FROM: output column ← input column
            stmts.append(f"""
MATCH (out_c:Column {{id: '{out_col_id}'}}), (in_c:Column {{id: '{inp_col_id}'}})
MERGE (out_c)-[:DERIVED_FROM]->(in_c)
""".strip())

    return stmts


def event_to_statements(event: RunEvent) -> list[str]:
    """Convert one RunEvent into a list of idempotent Cypher MERGE statements.

    Produced statements:
      1. Job node (data_product_id from event.job.namespace)
      2. Run node (state + timestamps)
      3. (Job)-[:PART_OF_RUN]->(Run)
      4. (Job)-[:OWNED_BY]->(DataProduct)
      5. Input datasets + CONSUMES edges
      6. Output datasets + PRODUCED_BY + BELONGS_TO + UPSTREAM_OF edges
      7. Column nodes + FIELD_OF + DERIVED_FROM edges (from ColumnLineageDatasetFacet)
    """
    stmts: list[str] = []

    # data_product_id comes from the job namespace — supports multi-product lineage
    data_product_id = _escape(event.job.namespace)
    job_id          = _escape(_job_id(event.job))
    run_id          = _escape(event.run.runId)
    dag_id          = _escape(event.job.namespace)
    job_name        = _escape(event.job.name)
    job_type        = _infer_job_type(event.job.name)
    event_time      = event.eventTime.isoformat()

    # ── 1. Job node ───────────────────────────────────────────────────────────
    stmts.append(f"""
MERGE (j:Job {{id: '{job_id}'}})
SET j.name            = '{job_name}',
    j.dag_id          = '{dag_id}',
    j.job_type        = '{job_type}',
    j.data_product_id = '{data_product_id}'
""".strip())

    # ── 2. Run node ───────────────────────────────────────────────────────────
    state      = event.eventType.value
    started_at = event_time if event.eventType == RunState.START else ""
    ended_at   = event_time if event.eventType in (RunState.COMPLETE, RunState.FAIL) else ""

    stmts.append(f"""
MERGE (r:Run {{id: '{run_id}'}})
SET r.state = '{state}'{f", r.started_at = '{started_at}'" if started_at else ""}{f", r.ended_at = '{ended_at}'" if ended_at else ""}
""".strip())

    # ── 3. Job → Run ─────────────────────────────────────────────────────────
    stmts.append(f"""
MATCH (j:Job {{id: '{job_id}'}}), (r:Run {{id: '{run_id}'}})
MERGE (j)-[:PART_OF_RUN]->(r)
""".strip())

    # ── 4. Job → DataProduct ──────────────────────────────────────────────────
    stmts.append(f"""
MATCH (j:Job {{id: '{job_id}'}}), (dp:DataProduct {{id: '{data_product_id}'}})
MERGE (j)-[:OWNED_BY]->(dp)
""".strip())

    # ── 5. Input datasets ─────────────────────────────────────────────────────
    for ds in event.inputs:
        ds_id   = _escape(ds.id)
        ds_name = _escape(ds.name)
        ds_ns   = _escape(ds.namespace)
        layer   = _escape(ds.layer)

        stmts.append(f"""
MERGE (d:Dataset {{id: '{ds_id}'}})
SET d.name            = '{ds_name}',
    d.namespace       = '{ds_ns}',
    d.layer           = '{layer}',
    d.data_product_id = '{data_product_id}'
""".strip())

        stmts.append(f"""
MATCH (j:Job {{id: '{job_id}'}}), (d:Dataset {{id: '{ds_id}'}})
MERGE (j)-[:CONSUMES {{run_id: '{run_id}'}}]->(d)
""".strip())

    # ── 6. Output datasets ────────────────────────────────────────────────────
    for out_ds in event.outputs:
        out_id    = _escape(out_ds.id)
        out_name  = _escape(out_ds.name)
        out_ns    = _escape(out_ds.namespace)
        out_layer = _escape(out_ds.layer)
        row_count = out_ds.row_count or 0

        stmts.append(f"""
MERGE (d:Dataset {{id: '{out_id}'}})
SET d.name            = '{out_name}',
    d.namespace       = '{out_ns}',
    d.layer           = '{out_layer}',
    d.data_product_id = '{data_product_id}',
    d.row_count       = {row_count},
    d.updated_at      = '{event_time}'
""".strip())

        stmts.append(f"""
MATCH (d:Dataset {{id: '{out_id}'}}), (j:Job {{id: '{job_id}'}})
MERGE (d)-[:PRODUCED_BY {{run_id: '{run_id}'}}]->(j)
""".strip())

        stmts.append(f"""
MATCH (d:Dataset {{id: '{out_id}'}}), (dp:DataProduct {{id: '{data_product_id}'}})
MERGE (d)-[:BELONGS_TO]->(dp)
""".strip())

        # UPSTREAM_OF: materialise direct edges at write time
        for in_ds in event.inputs:
            in_id = _escape(in_ds.id)
            stmts.append(f"""
MATCH (src:Dataset {{id: '{in_id}'}}), (dst:Dataset {{id: '{out_id}'}})
MERGE (src)-[:UPSTREAM_OF]->(dst)
""".strip())

        # ── 7. Column lineage (ColumnLineageDatasetFacet) ──────────────────
        col_lineage = out_ds.column_lineage
        if col_lineage:
            stmts.extend(
                _column_statements(out_ds, col_lineage, event.job.namespace, event_time)
            )

    return [s for s in stmts if s.strip()]
