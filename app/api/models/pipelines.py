"""Request/response models for /api/v1/pipelines: preview, creation, lifecycle and monitoring."""

import uuid
from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from app.api.models.common import StrictModel


class ColumnMappingIn(StrictModel):
    source_name: str
    selected: bool = True
    target_name: str | None = None
    target_type: str | None = None


class TableMappingIn(StrictModel):
    source_schema: str
    source_table: str
    target_table_name: str | None = Field(default=None, description="Destination table suffix; namespace and schema are always prefixed")
    columns: list[ColumnMappingIn] | None = Field(default=None, description="Explicit projection; omitted columns are not selected")


class SelectionIn(StrictModel):
    include_schemas: list[str] | None = None
    include_tables: list[str] | None = Field(default=None, description="Exact SCHEMA.TABLE names")
    exclude_schemas: list[str] | None = None
    exclude_tables: list[str] | None = None
    table_mappings: list[TableMappingIn] | None = None


class PipelineCreate(SelectionIn):
    name: str = Field(min_length=1, max_length=100)
    source_id: uuid.UUID
    prefix: str = Field(min_length=1, max_length=30)
    snapshot_mode: Literal["initial", "no_data"] = "initial"
    schema_evolution: Literal["safe_changes", "manual"] = "safe_changes"
    batch_size: int = Field(default=10_000, ge=1, le=100_000)
    flush_interval_seconds: float = Field(default=1.0, ge=0.1, le=60)

    model_config = ConfigDict(extra="forbid", json_schema_extra={"examples": [
        {"name": "full_replication", "source_id": "6f1c4c55-0000-4000-8000-000000000001", "prefix": "analytics"},
        {
            "name": "employee_analytics", "source_id": "6f1c4c55-0000-4000-8000-000000000001", "prefix": "analytics_hr",
            "include_schemas": ["HR"], "include_tables": ["HR.EMPLOYEES", "HR.DEPARTMENTS"], "exclude_tables": [],
            "table_mappings": [{
                "source_schema": "HR", "source_table": "EMPLOYEES", "target_table_name": "staff",
                "columns": [
                    {"source_name": "ID", "selected": True, "target_name": "employee_id", "target_type": "Int64"},
                    {"source_name": "NAME", "selected": True, "target_name": "first_name", "target_type": "Nullable(String)"},
                    {"source_name": "SALARY", "selected": True, "target_name": "salary_amount", "target_type": "Nullable(Decimal(18,2))"},
                    {"source_name": "UPDATED_AT", "selected": False},
                ],
            }],
            "snapshot_mode": "initial", "schema_evolution": "safe_changes", "batch_size": 10000, "flush_interval_seconds": 1,
        },
    ]})


class PipelineUpdate(SelectionIn):
    name: str | None = Field(default=None, min_length=1, max_length=100)
    snapshot_mode: Literal["initial", "no_data"] | None = None
    schema_evolution: Literal["safe_changes", "manual"] | None = None
    batch_size: int | None = Field(default=None, ge=1, le=100_000)
    flush_interval_seconds: float | None = Field(default=None, ge=0.1, le=60)


class ResyncRequest(SelectionIn):
    """Optionally replace the selection/mappings as part of the resync."""


class Conflict(BaseModel):
    kind: str
    name: str
    reason: str | None = None


class PlannedColumn(BaseModel):
    source_name: str
    oracle_type: str
    selected: bool
    target_name: str
    recommended_type: str | None
    target_type: str | None


class PlannedTable(BaseModel):
    source_schema: str
    source_table: str
    supported: bool
    reason: str | None
    target_view: str
    target_table: str
    topic: str
    primary_keys: list[str]
    hidden_key_columns: list[str]
    columns: list[PlannedColumn]
    warnings: list[str]
    errors: list[str]
    ddl: list[str]


class PipelinePreview(BaseModel):
    valid: bool
    namespace: str | None
    connector_name: str | None
    clickhouse_database: str
    topics: dict[str, str]
    tables: list[PlannedTable]
    blocked_tables: list[dict]
    conflicts: list[Conflict]
    errors: list[str]
    warnings: list[str]


class PipelineOut(BaseModel):
    id: uuid.UUID
    name: str
    source_id: uuid.UUID
    source_name: str
    prefix: str
    namespace: str
    connector_name: str
    selection: dict
    settings: dict
    desired_status: str
    status: str
    status_detail: str | None
    snapshot_status: str | None
    connector_state: dict
    generation: int
    table_count: int
    blocked_table_count: int
    created_at: datetime
    updated_at: datetime


class PipelineList(BaseModel):
    items: list[PipelineOut]
    total: int
    limit: int
    offset: int


class PipelineTable(BaseModel):
    source_schema: str
    source_table: str
    status: str
    status_reason: str | None
    target_view: str
    target_table: str
    topic: str
    schema_version: int
    primary_keys: list[str]
    explicit_projection: bool
    columns: list[dict]
    metrics: dict


class ErrorItem(BaseModel):
    kind: str
    table: str | None
    message: str
    topic: str
    partition: int
    offset: int
    occurrences: int
    first_seen_at: datetime
    last_seen_at: datetime


class ErrorList(BaseModel):
    items: list[ErrorItem]
    total: int
