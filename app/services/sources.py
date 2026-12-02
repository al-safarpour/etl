"""Oracle source registration, validation and discovery."""

import logging
import uuid
from datetime import UTC, datetime

from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.connectors import oracle
from app.errors import ApiError
from app.models import Pipeline, Source
from app.schema_management.projection import build_table_plan, column_view
from app.api.models.sources import SourceCreate, SourceUpdate
from app.security import decrypt, encrypt
from app.services import naming

logger = logging.getLogger(__name__)


def target_for(source: Source) -> oracle.OracleTarget:
    return oracle.OracleTarget(source.host, source.port, source.db_name, source.username, decrypt(source.password_encrypted))


def get_source(db: Session, tenant_id: uuid.UUID, source_id: uuid.UUID) -> Source:
    source = db.get(Source, source_id)
    if source is None or source.tenant_id != tenant_id:
        raise ApiError(404, "Source not found")
    return source


def active_pipelines(source: Source) -> list[Pipeline]:
    return [p for p in source.pipelines if p.deleted_at is None]


def to_out(source: Source) -> dict:
    pipelines = active_pipelines(source)
    return {
        "id": source.id, "name": source.name, "db_name": source.db_name, "host": source.host, "port": source.port,
        "username": source.username, "password": "********", "status": source.status, "connection_mode": source.connection_info.get("mode"),
        "oracle_version": source.connection_info.get("version"), "last_error": source.last_error,
        "last_checked_at": source.last_checked_at, "created_at": source.created_at, "updated_at": source.updated_at,
        "pipeline_count": len(pipelines),
        "pipelines": [{"id": p.id, "name": p.name, "prefix": p.prefix, "namespace": p.namespace, "status": p.status,
                       "desired_status": p.desired_status} for p in pipelines],
    }


def _validate_names(name: str, db_name: str) -> None:
    try:
        naming.namespace_token(name, "name")
        naming.namespace_token(db_name, "db_name")
    except ValueError as exc:
        raise ApiError(422, str(exc)) from exc


def test_source(db: Session, source: Source) -> dict:
    """Connect, resolve the internal CDB/PDB connection mode and check CDC prerequisites."""
    checks: list[dict] = []
    try:
        inspection = oracle.inspect_source(target_for(source))
        source.connection_info, checks = inspection.connection_info, inspection.checks
        source.status = "ready" if inspection.ok else "prerequisites_missing"
        failed = [c["message"] for c in checks if c["status"] == "error"]
        source.last_error = "; ".join(failed) or None
    except ApiError as exc:
        source.status = "unreachable" if exc.status == 503 else "invalid"
        source.last_error = exc.detail
    source.last_checked_at = datetime.now(UTC)
    db.commit()
    logger.info("Source %s (%s) checked: %s", source.name, source.id, source.status)
    return {"source_id": source.id, "status": source.status, "connection_mode": source.connection_info.get("mode"),
            "checked_at": source.last_checked_at, "error": source.last_error, "checks": checks}


def create_source(db: Session, tenant_id: uuid.UUID, body: SourceCreate) -> Source:
    _validate_names(body.name, body.db_name)
    source = Source(
        tenant_id=tenant_id, name=body.name, db_name=body.db_name, host=body.host, port=body.port,
        username=body.username, password_encrypted=encrypt(body.password.get_secret_value()), connection_info={},
    )
    db.add(source)
    try:
        db.commit()
    except IntegrityError as exc:
        db.rollback()
        raise ApiError(409, f"A source named '{body.name}' already exists") from exc
    test_source(db, source)  # stores status; a failing source is kept so it can be fixed with PATCH
    return source


def update_source(db: Session, source: Source, body: SourceUpdate) -> Source:
    changes = body.model_dump(exclude_unset=True)
    if {"name", "db_name"} & changes.keys() and active_pipelines(source):
        raise ApiError(409, "name and db_name cannot change while pipelines exist (they are part of pipeline namespaces)")
    if "name" in changes or "db_name" in changes:
        _validate_names(changes.get("name", source.name), changes.get("db_name", source.db_name))
    if "password" in changes:
        source.password_encrypted = encrypt(body.password.get_secret_value())
        changes.pop("password")
    for key, value in changes.items():
        setattr(source, key, value)
    try:
        db.commit()
    except IntegrityError as exc:
        db.rollback()
        raise ApiError(409, f"A source named '{body.name}' already exists") from exc
    test_source(db, source)
    # Running connectors pick up new host/credentials on the next reconcile (config update + restart).
    for pipeline in active_pipelines(source):
        pipeline.connector_state = pipeline.connector_state | {"config_stale": True}
    db.commit()
    return source


def delete_source(db: Session, source: Source) -> None:
    if active_pipelines(source):
        raise ApiError(409, "Source has pipelines; delete them first")
    if db.scalar(select(func.count()).select_from(Pipeline).where(Pipeline.source_id == source.id)):
        raise ApiError(409, "Source is referenced by deleted pipelines that still own retained resources")
    db.delete(source)
    db.commit()


# ---------------------------------------------------------------- discovery

def list_schemas(source: Source) -> list[dict]:
    with oracle.connect(target_for(source)) as conn:
        return oracle.list_schemas(conn)


def list_tables(source: Source, schema: str, search: str | None, limit: int, offset: int) -> tuple[list[dict], int]:
    with oracle.connect(target_for(source)) as conn:
        rows, total = oracle.list_tables(conn, schema, search, limit, offset)
    for row in rows:
        row["replication_supported"] = row["has_primary_key"]
        row["reason"] = None if row["has_primary_key"] else "no primary key"
    return rows, total


def table_detail(source: Source, schema: str, table: str) -> dict:
    with oracle.connect(target_for(source)) as conn:
        tables, logged = oracle.load_tables(conn, [schema])
    found = next((t for t in tables if t.table_name == table), None)
    if found is None:
        raise ApiError(404, f"{schema}.{table} is not an eligible application table")
    supplemental = source.connection_info.get("supplemental_log_all") or (schema, table) in logged
    # The namespace only affects names, not recommendations; a placeholder keeps one code path.
    plan = build_table_plan("preview", found, None, supplemental)
    return {
        "source_schema": schema, "source_table": table, "selected": plan.supported,
        "recommended_target_table": plan.target_suffix, "primary_keys": found.primary_keys,
        "replication_supported": plan.supported, "reason": plan.reason, "warnings": plan.warnings,
        "columns": column_view(found, plan),
    }
