"""SQLAlchemy metadata models. The schema is managed exclusively by Alembic migrations."""

import uuid
from datetime import datetime

from sqlalchemy import BigInteger, DateTime, ForeignKey, Index, Integer, String, Text, UniqueConstraint, func, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.database import Base


def _uuid_pk() -> Mapped[uuid.UUID]:
    return mapped_column(primary_key=True, default=uuid.uuid4)


def _created() -> Mapped[datetime]:
    return mapped_column(DateTime(timezone=True), server_default=func.now())


def _updated() -> Mapped[datetime]:
    return mapped_column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now())


class Tenant(Base):
    __tablename__ = "tenants"
    id: Mapped[uuid.UUID] = _uuid_pk()
    name: Mapped[str] = mapped_column(String(100), unique=True)
    created_at: Mapped[datetime] = _created()


class ApiKey(Base):
    __tablename__ = "api_keys"
    id: Mapped[uuid.UUID] = _uuid_pk()
    tenant_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("tenants.id", ondelete="CASCADE"))
    key_hash: Mapped[str] = mapped_column(String(64), unique=True)
    created_at: Mapped[datetime] = _created()


class Source(Base):
    __tablename__ = "sources"
    __table_args__ = (UniqueConstraint("tenant_id", "name"),)
    id: Mapped[uuid.UUID] = _uuid_pk()
    tenant_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("tenants.id"))
    name: Mapped[str] = mapped_column(String(64))
    db_name: Mapped[str] = mapped_column(String(128))
    host: Mapped[str] = mapped_column(String(255))
    port: Mapped[int] = mapped_column(Integer)
    username: Mapped[str] = mapped_column(String(128))
    password_encrypted: Mapped[str] = mapped_column(Text)
    # Discovered internally: mode (pdb|non_cdb), cdb_name, pdb_name, root_service, version.
    connection_info: Mapped[dict] = mapped_column(JSONB, default=dict)
    status: Mapped[str] = mapped_column(String(20), default="unchecked")
    last_error: Mapped[str | None] = mapped_column(Text)
    last_checked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = _created()
    updated_at: Mapped[datetime] = _updated()

    pipelines: Mapped[list["Pipeline"]] = relationship(back_populates="source")


class Pipeline(Base):
    __tablename__ = "pipelines"
    __table_args__ = (
        Index("uq_pipeline_tenant_name_active", "tenant_id", "name", unique=True, postgresql_where=text("deleted_at IS NULL")),
    )
    id: Mapped[uuid.UUID] = _uuid_pk()
    tenant_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("tenants.id"))
    source_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("sources.id"))
    name: Mapped[str] = mapped_column(String(100))
    prefix: Mapped[str] = mapped_column(String(64))
    # Globally unique: inserting the row is the namespace reservation. Kept after delete (tombstone).
    namespace: Mapped[str] = mapped_column(String(128), unique=True)
    connector_name: Mapped[str] = mapped_column(String(160), unique=True)
    selection: Mapped[dict] = mapped_column(JSONB)
    settings: Mapped[dict] = mapped_column(JSONB)
    desired_status: Mapped[str] = mapped_column(String(20), default="STOPPED")
    status: Mapped[str] = mapped_column(String(20), default="CREATED")
    status_detail: Mapped[str | None] = mapped_column(Text)
    snapshot_status: Mapped[str | None] = mapped_column(String(20))
    connector_state: Mapped[dict] = mapped_column(JSONB, default=dict)
    # Kafka topics this pipeline created (or is about to create); used to prove ownership on restart.
    owned_topics: Mapped[list] = mapped_column(JSONB, default=list)
    generation: Mapped[int] = mapped_column(Integer, default=1)
    status_checked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = _created()
    updated_at: Mapped[datetime] = _updated()
    deleted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    source: Mapped[Source] = relationship(back_populates="pipelines")
    tables: Mapped[list["TableMapping"]] = relationship(
        back_populates="pipeline", cascade="all, delete-orphan", order_by="TableMapping.source_schema, TableMapping.source_table"
    )


class TableMapping(Base):
    __tablename__ = "table_mappings"
    __table_args__ = (UniqueConstraint("pipeline_id", "source_schema", "source_table"),)
    id: Mapped[uuid.UUID] = _uuid_pk()
    pipeline_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("pipelines.id", ondelete="CASCADE"))
    source_schema: Mapped[str] = mapped_column(String(128))
    source_table: Mapped[str] = mapped_column(String(128))
    target_suffix: Mapped[str] = mapped_column(String(128))
    # Unique: a physical ClickHouse table is owned by exactly one pipeline.
    target_view: Mapped[str] = mapped_column(String(255), unique=True)
    target_table: Mapped[str] = mapped_column(String(255), unique=True)
    topic: Mapped[str] = mapped_column(String(249), unique=True)
    primary_keys: Mapped[list] = mapped_column(JSONB, default=list)
    # [{source_name, selected, target_name, target_type, since_version}]
    columns: Mapped[list] = mapped_column(JSONB, default=list)
    explicit_projection: Mapped[bool] = mapped_column(default=False)
    # pending | active | blocked | unsupported | source_dropped
    status: Mapped[str] = mapped_column(String(20), default="pending")
    status_reason: Mapped[str | None] = mapped_column(Text)
    schema_version: Mapped[int] = mapped_column(Integer, default=1)
    created_at: Mapped[datetime] = _created()
    updated_at: Mapped[datetime] = _updated()

    pipeline: Mapped[Pipeline] = relationship(back_populates="tables")


class SchemaVersion(Base):
    __tablename__ = "schema_versions"
    __table_args__ = (UniqueConstraint("table_mapping_id", "version"),)
    id: Mapped[uuid.UUID] = _uuid_pk()
    table_mapping_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("table_mappings.id", ondelete="CASCADE"))
    version: Mapped[int] = mapped_column(Integer)
    source_schema: Mapped[dict] = mapped_column(JSONB)
    mapped_schema: Mapped[list] = mapped_column(JSONB)
    schema_hash: Mapped[str] = mapped_column(String(64))
    source_position: Mapped[str | None] = mapped_column(String(64))
    created_at: Mapped[datetime] = _created()


class ReplicationError(Base):
    __tablename__ = "replication_errors"
    __table_args__ = (UniqueConstraint("pipeline_id", "kind", "topic", "partition", "kafka_offset", name="uq_replication_error"),)
    id: Mapped[uuid.UUID] = _uuid_pk()
    pipeline_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("pipelines.id", ondelete="CASCADE"))
    table_mapping_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("table_mappings.id", ondelete="SET NULL"))
    kind: Mapped[str] = mapped_column(String(40))
    message: Mapped[str] = mapped_column(Text)
    topic: Mapped[str] = mapped_column(String(249), default="")
    partition: Mapped[int] = mapped_column(Integer, default=-1)
    kafka_offset: Mapped[int] = mapped_column(BigInteger, default=-1)
    occurrences: Mapped[int] = mapped_column(Integer, default=1)
    first_seen_at: Mapped[datetime] = _created()
    last_seen_at: Mapped[datetime] = _created()


class TableMetrics(Base):
    """Counters aggregated across consumer replicas; one UPDATE per flushed batch."""

    __tablename__ = "table_metrics"
    table_mapping_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("table_mappings.id", ondelete="CASCADE"), primary_key=True)
    events_applied: Mapped[int] = mapped_column(BigInteger, default=0)
    batches_written: Mapped[int] = mapped_column(BigInteger, default=0)
    failed_batches: Mapped[int] = mapped_column(BigInteger, default=0)
    last_event_source_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_insert_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    window_started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    window_events: Mapped[int] = mapped_column(BigInteger, default=0)
    last_window_rate: Mapped[float | None] = mapped_column()
