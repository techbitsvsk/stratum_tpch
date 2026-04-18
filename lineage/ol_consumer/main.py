"""
OpenLineage consumer — FastAPI service.

Receives RunEvents from the Airflow openlineage provider and writes the
lineage graph to Neo4j.  The endpoint path /api/v1/lineage matches the
OpenLineage HTTP transport spec so Airflow needs no custom configuration
beyond pointing AIRFLOW__OPENLINEAGE__TRANSPORT at this service.
"""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, status
from fastapi.responses import JSONResponse

from models import RunEvent, RunState
from transformer import event_to_statements
from neo4j_writer import execute_statements, close_driver

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    log.info("OL consumer starting — Neo4j driver initialised on first write")
    yield
    close_driver()
    log.info("OL consumer shut down")


app = FastAPI(
    title="Stratum OL Consumer",
    description="Receives OpenLineage events and writes lineage to Neo4j",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.post("/api/v1/lineage", status_code=status.HTTP_201_CREATED)
async def receive_lineage(request: Request):
    """
    OpenLineage HTTP transport endpoint.
    Accepts RunEvent JSON from the Airflow provider and persists to Neo4j.
    """
    body = await request.json()

    try:
        event = RunEvent.model_validate(body)
    except Exception as exc:
        log.warning("Invalid OL event payload: %s", exc)
        return JSONResponse(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            content={"error": str(exc)},
        )

    log.info(
        "Event %s | job=%s/%s | run=%s | in=%d out=%d",
        event.eventType.value,
        event.job.namespace,
        event.job.name,
        event.run.runId[:8],
        len(event.inputs),
        len(event.outputs),
    )

    # Only write graph on meaningful state transitions
    if event.eventType not in (RunState.START, RunState.COMPLETE, RunState.FAIL):
        return {"accepted": True, "written": False, "reason": "non-terminal event skipped"}

    statements = event_to_statements(event)

    try:
        execute_statements(statements)
    except Exception as exc:
        log.error("Neo4j write failed: %s", exc, exc_info=True)
        return JSONResponse(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            content={"error": "graph write failed", "detail": str(exc)},
        )

    return {"accepted": True, "written": True, "statements": len(statements)}


@app.get("/lineage/jobs")
async def list_jobs():
    """List all jobs in the lineage graph."""
    from neo4j_writer import run_query
    rows = run_query("MATCH (j:Job) RETURN j.id AS id, j.name AS name, j.job_type AS type ORDER BY j.name")
    return {"jobs": rows}


@app.get("/lineage/datasets")
async def list_datasets(layer: str | None = None):
    """List datasets, optionally filtered by layer."""
    from neo4j_writer import run_query
    if layer:
        rows = run_query(
            "MATCH (d:Dataset {layer: $layer}) RETURN d.id AS id, d.name AS name, d.layer AS layer, d.row_count AS row_count ORDER BY d.name",
            {"layer": layer},
        )
    else:
        rows = run_query("MATCH (d:Dataset) RETURN d.id AS id, d.name AS name, d.layer AS layer, d.row_count AS row_count ORDER BY d.layer, d.name")
    return {"datasets": rows}
