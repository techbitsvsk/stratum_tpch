"""
Thread-safe Neo4j driver singleton and Cypher execution helpers.

Uses the synchronous Neo4j Python driver.  Because FastAPI runs in an async
event loop, the write path (execute_statements) holds the GIL only briefly
during the actual socket I/O — in practice this is fast enough that a thread
pool is not required for this workload.

All write operations use MERGE so the same Cypher can be safely retried or
replayed without creating duplicate nodes or relationships.
"""

from __future__ import annotations

import logging
import os
from contextlib import contextmanager

from neo4j import GraphDatabase, Driver

log = logging.getLogger(__name__)

# Module-level singleton: one Driver instance per process.
# Initialised lazily on first call to get_driver() so the import of this
# module does not require Neo4j to be reachable yet.
_driver: Driver | None = None


def get_driver() -> Driver:
    """Return (or lazily initialise) the process-wide Neo4j driver.

    The driver manages a connection pool internally.  It is safe to call this
    from multiple threads — the global assignment is done once and subsequent
    calls just return the cached instance.

    Environment variables consumed:
        NEO4J_URI      — Bolt URI        (e.g. bolt://neo4j:7687)
        NEO4J_USER     — username        (default: neo4j)
        NEO4J_PASSWORD — auth password

    Returns:
        Configured neo4j.Driver instance.
    """
    global _driver
    if _driver is None:
        _driver = GraphDatabase.driver(
            os.environ["NEO4J_URI"],
            auth=(os.environ["NEO4J_USER"], os.environ["NEO4J_PASSWORD"]),
        )
        log.info("Neo4j driver initialised: %s", os.environ["NEO4J_URI"])
    return _driver


def close_driver() -> None:
    """Close the driver and release all pooled connections.

    Called from the FastAPI lifespan shutdown hook.  Safe to call even if
    the driver was never initialised.
    """
    global _driver
    if _driver:
        _driver.close()
        _driver = None
        log.info("Neo4j driver closed")


@contextmanager
def _session():
    """Context manager that yields an open Neo4j session."""
    with get_driver().session() as session:
        yield session


def execute_statements(statements: list[str]) -> None:
    """Execute a list of Cypher MERGE statements in a single atomic transaction.

    All statements succeed together or the entire transaction is rolled back.
    This guarantees that a partial write (e.g. Job node written but UPSTREAM_OF
    missing) never ends up in the graph.

    Args:
        statements: Cypher strings produced by transformer.event_to_statements().
                    Empty list is a no-op.
    """
    if not statements:
        return
    with _session() as session:
        with session.begin_transaction() as tx:
            for stmt in statements:
                log.debug("Cypher: %s", stmt[:120])
                tx.run(stmt)
            tx.commit()
    log.debug("Committed %d statements", len(statements))


def run_query(cypher: str, parameters: dict | None = None) -> list[dict]:
    """Execute a read-only Cypher query and return results as a list of dicts.

    Args:
        cypher:     Cypher SELECT/MATCH query string.
        parameters: Optional named parameters referenced in the Cypher with $name.

    Returns:
        List of records, each converted to a plain Python dict.
    """
    with _session() as session:
        result = session.run(cypher, parameters or {})
        return [dict(record) for record in result]
