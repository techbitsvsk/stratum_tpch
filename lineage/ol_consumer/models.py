"""
Pydantic models for the OpenLineage RunEvent spec v1 + ColumnLineageDatasetFacet.

Only the fields consumed by the graph writer are modelled here.  Unknown keys
in the JSON payload are silently discarded via model_config = {"extra": "ignore"}.

Reference: https://openlineage.io/spec/1-0-5/OpenLineage.json
Column lineage spec: https://openlineage.io/spec/facets/1-0-3/ColumnLineageDatasetFacet.json
"""

from __future__ import annotations

from datetime import datetime
from enum import Enum
from typing import Any, Optional

from pydantic import BaseModel, Field


class RunState(str, Enum):
    START    = "START"
    RUNNING  = "RUNNING"
    COMPLETE = "COMPLETE"
    ABORT    = "ABORT"
    FAIL     = "FAIL"
    OTHER    = "OTHER"


class Run(BaseModel):
    runId: str
    facets: dict[str, Any] = Field(default_factory=dict)


class Job(BaseModel):
    """Identifies the Airflow task that produced or consumed datasets.

    namespace = OpenLineage job namespace = data product identifier.
    E.g. 'tpch-data-product' or 'analytics-data-product'.
    name = DAG-qualified task identifier: '<dag_id>.<task_id>'
    """
    namespace: str
    name: str
    facets: dict[str, Any] = Field(default_factory=dict)


# ── Column lineage models ──────────────────────────────────────────────────────

class ColumnLineageInputField(BaseModel):
    """One upstream column that contributes to a derived output column."""
    namespace: str
    name: str                # Dataset name (e.g. 'bronze/lineitem')
    field: str               # Column name (e.g. 'l_extendedprice')

    model_config = {"extra": "ignore"}


class ColumnLineageField(BaseModel):
    """Column lineage for one output column: list of contributing input columns."""
    inputFields: list[ColumnLineageInputField] = Field(default_factory=list)
    transformationType: Optional[str] = None
    transformationDescription: Optional[str] = None

    model_config = {"extra": "ignore"}


class ColumnLineageDatasetFacet(BaseModel):
    """OpenLineage ColumnLineageDatasetFacet: output column → input columns mapping."""
    fields: dict[str, ColumnLineageField] = Field(default_factory=dict)

    model_config = {"extra": "ignore"}


# ── Dataset model ──────────────────────────────────────────────────────────────

class Dataset(BaseModel):
    namespace: str
    name: str
    facets: dict[str, Any] = Field(default_factory=dict)

    model_config = {"extra": "ignore"}

    @property
    def id(self) -> str:
        return f"{self.namespace}/{self.name}"

    @property
    def layer(self) -> str:
        parts = self.name.split("/")
        if parts[0] in ("bronze", "silver", "gold", "analytics", "raw"):
            return parts[0]
        return "unknown"

    @property
    def table_name(self) -> str:
        parts = self.name.split("/")
        return parts[-1] if len(parts) > 1 else self.name

    @property
    def row_count(self) -> Optional[int]:
        stats = self.facets.get("outputStatistics") or self.facets.get("dataQualityMetrics")
        if stats:
            return stats.get("rowCount")
        return None

    @property
    def column_lineage(self) -> Optional[ColumnLineageDatasetFacet]:
        """Extract the ColumnLineageDatasetFacet from the dataset facets, if present."""
        raw = self.facets.get("columnLineage")
        if raw and isinstance(raw, dict) and "fields" in raw:
            return ColumnLineageDatasetFacet(**raw)
        return None


class RunEvent(BaseModel):
    eventType:  RunState
    eventTime:  datetime
    run:        Run
    job:        Job
    inputs:     list[Dataset] = Field(default_factory=list)
    outputs:    list[Dataset] = Field(default_factory=list)
    producer:   str = ""
    schemaURL:  str = ""

    model_config = {"extra": "ignore"}
