"""Request/response models for /api/v1/sources: registration, testing and discovery."""

import uuid
from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, SecretStr

from app.api.models.common import StrictModel


class SourceCreate(StrictModel):
    name: str = Field(min_length=1, max_length=40, description="User-defined label for this Oracle database")
    db_name: str = Field(min_length=1, max_length=40, description="Oracle service name of the PDB or non-CDB database")
    host: str = Field(min_length=1, max_length=255)
    port: int = Field(default=1521, ge=1, le=65535)
    username: str = Field(min_length=1, max_length=128)
    password: SecretStr

    model_config = ConfigDict(extra="forbid", json_schema_extra={"examples": [{
        "name": "customer_oracle", "db_name": "ORCLPDB1", "host": "192.168.1.100", "port": 1521,
        "username": "c##dbzuser", "password": "example_password",
    }]})


class SourceUpdate(StrictModel):
    name: str | None = Field(default=None, min_length=1, max_length=40)
    db_name: str | None = Field(default=None, min_length=1, max_length=40)
    host: str | None = Field(default=None, min_length=1, max_length=255)
    port: int | None = Field(default=None, ge=1, le=65535)
    username: str | None = Field(default=None, min_length=1, max_length=128)
    password: SecretStr | None = None


class PipelineSummary(BaseModel):
    id: uuid.UUID
    name: str
    prefix: str
    namespace: str
    status: str
    desired_status: str


class SourceOut(BaseModel):
    id: uuid.UUID
    name: str
    db_name: str
    host: str
    port: int
    username: str
    password: str = Field(default="********", description="Always masked")
    status: str
    connection_mode: str | None
    oracle_version: str | None
    last_error: str | None
    last_checked_at: datetime | None
    created_at: datetime
    updated_at: datetime
    pipeline_count: int
    pipelines: list[PipelineSummary]


class PrerequisiteCheck(BaseModel):
    name: str
    status: Literal["ok", "warning", "error"]
    message: str | None
    observed: str | None = None


class SourceTestResult(BaseModel):
    source_id: uuid.UUID
    status: str
    connection_mode: str | None
    checked_at: datetime
    error: str | None
    checks: list[PrerequisiteCheck]


# ---------------------------------------------------------------- discovery

class SchemaItem(BaseModel):
    name: str
    table_count: int


class SchemaList(BaseModel):
    items: list[SchemaItem]


class TableItem(BaseModel):
    name: str
    estimated_rows: int | None
    has_primary_key: bool
    replication_supported: bool
    reason: str | None


class TableList(BaseModel):
    items: list[TableItem]
    total: int
    limit: int
    offset: int


class ColumnInfo(BaseModel):
    source_name: str
    oracle_type: str
    precision: int | None
    scale: int | None
    length: int | None
    nullable: bool
    primary_key: bool
    position: int
    selected: bool
    recommended_target_name: str
    recommended_target_type: str | None
    allowed_target_types: list[str]
    supported: bool
    warning: str | None


class TableDetail(BaseModel):
    source_schema: str
    source_table: str
    selected: bool
    recommended_target_table: str
    primary_keys: list[str]
    replication_supported: bool
    reason: str | None
    warnings: list[str]
    columns: list[ColumnInfo]


class ColumnList(BaseModel):
    source_schema: str
    source_table: str
    columns: list[ColumnInfo]
