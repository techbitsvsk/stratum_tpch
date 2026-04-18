"""
NLP Lineage API — FastAPI entry point.

Mounts:
  GET  /health
  POST /query                   — free-form NL lineage question
  GET  /lineage/data-product    — data product registration card
  POST /lineage/query           — data product NL query endpoint
  GET  /lineage/dataset/{name}  — upstream/downstream trace
  GET  /lineage/impact/{name}   — impact analysis
"""

from __future__ import annotations

import logging
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware

from data_product import router as lineage_router

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
log = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    import os
    log.info(
        "NLP API starting | NEO4J_URI=%s GROQ_MODEL=%s API_KEY_SET=%s",
        os.environ.get("NEO4J_URI", "(not set)"),
        os.environ.get("GROQ_MODEL", "llama-3.1-8b-instant"),
        bool(os.environ.get("GROQ_API_KEY")),
    )
    yield
    log.info("NLP API shut down")


app = FastAPI(
    title="Stratum Lineage NLP API",
    description="Natural language lineage queries over the Neo4j knowledge graph",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.middleware("http")
async def log_requests(request: Request, call_next):
    start = time.perf_counter()
    log.info("→ %s %s", request.method, request.url.path)
    response = await call_next(request)
    elapsed = (time.perf_counter() - start) * 1000
    log.info("← %s %s %d (%.0fms)", request.method, request.url.path, response.status_code, elapsed)
    return response


app.include_router(lineage_router)


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.post("/query")
async def query(body: dict):
    """Convenience alias for /lineage/query."""
    from cypher_gen import query_lineage
    question = body.get("question", "")
    if not question:
        return {"error": "question is required"}
    return query_lineage(question)
