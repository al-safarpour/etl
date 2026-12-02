import uuid
from datetime import UTC, datetime

from fastapi import APIRouter, BackgroundTasks, Depends, Query, Response
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.connectors import kafka
from app.connectors.clickhouse import database
from app.database import get_db
from app.errors import ApiError
from app.models import ReplicationError, TableMapping, TableMetrics
from app.api.models.pipelines import (
    ErrorList, PipelineCreate, PipelineList, PipelineOut, PipelinePreview, PipelineTable, PipelineUpdate, ResyncRequest,
)
from app.security import current_tenant
from app.services import metrics
from app.services import pipelines as service
from app.services.sources import get_source

router = APIRouter(prefix="/pipelines", tags=["pipelines"])


@router.post("/preview", response_model=PipelinePreview, summary="Validate a pipeline without creating anything")
def preview(body: PipelineCreate, db: Session = Depends(get_db), tenant: uuid.UUID = Depends(current_tenant)):
    """Resolves the selection, column projections, recommended and chosen types, full destination names,
    connector and topic names, conflicts and planned DDL. No resources are created or reserved."""
    source = get_source(db, tenant, body.source_id)
    result = service.plan_pipeline(db, source, body.prefix, service.selection_of(body.model_dump()))
    return service.preview_response(result)


@router.post("", response_model=PipelineOut, status_code=201, summary="Create a pipeline (reserves its namespace)")
def create(body: PipelineCreate, db: Session = Depends(get_db), tenant: uuid.UUID = Depends(current_tenant)):
    source = get_source(db, tenant, body.source_id)
    return service.to_out(service.create_pipeline(db, source, body.model_dump()))


@router.get("", response_model=PipelineList)
def list_all(
    source_id: uuid.UUID | None = None,
    status: str | None = Query(default=None, description="Filter by lifecycle status, e.g. RUNNING"),
    limit: int = Query(default=50, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
    db: Session = Depends(get_db),
    tenant: uuid.UUID = Depends(current_tenant),
):
    items, total = service.list_pipelines(db, tenant, source_id, status, limit, offset)
    return {"items": [service.to_out(p) for p in items], "total": total, "limit": limit, "offset": offset}


@router.get("/{pipeline_id}", response_model=PipelineOut)
def get(pipeline_id: uuid.UUID, db: Session = Depends(get_db), tenant: uuid.UUID = Depends(current_tenant)):
    return service.to_out(service.get_pipeline(db, tenant, pipeline_id))


@router.patch("/{pipeline_id}", response_model=PipelineOut, summary="Update settings; selection changes only before first start")
def update(pipeline_id: uuid.UUID, body: PipelineUpdate, db: Session = Depends(get_db), tenant: uuid.UUID = Depends(current_tenant)):
    pipeline = service.get_pipeline(db, tenant, pipeline_id)
    return service.to_out(service.update_pipeline(db, pipeline, body.model_dump(exclude_unset=True)))


@router.delete("/{pipeline_id}", status_code=204, response_class=Response,
               summary="Stop and delete; topics, tables and the namespace are retained")
def remove(pipeline_id: uuid.UUID, db: Session = Depends(get_db), tenant: uuid.UUID = Depends(current_tenant)):
    service.delete_pipeline(db, service.get_pipeline(db, tenant, pipeline_id))


def _lifecycle(action: str, pipeline_id: uuid.UUID, db: Session, tenant: uuid.UUID, tasks: BackgroundTasks, body: dict | None = None):
    pipeline = service.get_pipeline(db, tenant, pipeline_id)
    service.set_desired(db, pipeline, action, body)
    tasks.add_task(service.reconcile, pipeline.id)
    return service.to_out(pipeline)


@router.post("/{pipeline_id}/start", response_model=PipelineOut, status_code=202,
             summary="Provision tables, topics and connector (idempotent), then snapshot and stream")
def start(pipeline_id: uuid.UUID, tasks: BackgroundTasks, db: Session = Depends(get_db), tenant: uuid.UUID = Depends(current_tenant)):
    return _lifecycle("start", pipeline_id, db, tenant, tasks)


@router.post("/{pipeline_id}/pause", response_model=PipelineOut, status_code=202,
             summary="Pause the connector and stop writes; changes stay buffered in Kafka/Oracle redo")
def pause(pipeline_id: uuid.UUID, tasks: BackgroundTasks, db: Session = Depends(get_db), tenant: uuid.UUID = Depends(current_tenant)):
    return _lifecycle("pause", pipeline_id, db, tenant, tasks)


@router.post("/{pipeline_id}/resume", response_model=PipelineOut, status_code=202)
def resume(pipeline_id: uuid.UUID, tasks: BackgroundTasks, db: Session = Depends(get_db), tenant: uuid.UUID = Depends(current_tenant)):
    return _lifecycle("resume", pipeline_id, db, tenant, tasks)


@router.post("/{pipeline_id}/restart", response_model=PipelineOut, status_code=202,
             summary="Restart the connector and tasks, preserving identity and offsets")
def restart(pipeline_id: uuid.UUID, tasks: BackgroundTasks, db: Session = Depends(get_db), tenant: uuid.UUID = Depends(current_tenant)):
    return _lifecycle("restart", pipeline_id, db, tenant, tasks)


@router.post("/{pipeline_id}/resync", response_model=PipelineOut, status_code=202,
             summary="Rebuild owned ClickHouse tables from a fresh snapshot (optionally with a new selection)")
def resync(pipeline_id: uuid.UUID, tasks: BackgroundTasks, body: ResyncRequest | None = None,
           db: Session = Depends(get_db), tenant: uuid.UUID = Depends(current_tenant)):
    """The pipeline's views are unavailable (dropped) until the new snapshot has been applied."""
    return _lifecycle("resync", pipeline_id, db, tenant, tasks, body.model_dump() if body else None)


def _lag_or_none(topics: list[str]) -> dict | None:
    try:
        return kafka.consumer_lag(topics)
    except ApiError:
        return None


@router.get("/{pipeline_id}/status", summary="Lifecycle, connector/task and replication status")
def status(pipeline_id: uuid.UUID, db: Session = Depends(get_db), tenant: uuid.UUID = Depends(current_tenant)):
    pipeline = service.get_pipeline(db, tenant, pipeline_id)
    counts: dict[str, int] = {}
    for t in pipeline.tables:
        counts[t.status] = counts.get(t.status, 0) + 1
    return {
        "pipeline_id": pipeline.id, "namespace": pipeline.namespace, "desired_status": pipeline.desired_status,
        "status": pipeline.status, "status_detail": pipeline.status_detail, "snapshot_status": pipeline.snapshot_status,
        "replication_status": service.replication_status(pipeline),
        "connector": {"name": pipeline.connector_name, **{k: v for k, v in pipeline.connector_state.items()
                                                           if k in ("connector", "tasks", "checked_at")}},
        "tables_by_status": counts, "checked_at": pipeline.status_checked_at,
        "note": "a RUNNING connector does not prove the destination is synchronized; see /metrics for lag and last insert",
    }


@router.get("/{pipeline_id}/tables", response_model=list[PipelineTable], summary="Selected tables, mappings and per-table metrics")
def tables(pipeline_id: uuid.UUID, db: Session = Depends(get_db), tenant: uuid.UUID = Depends(current_tenant)):
    pipeline = service.get_pipeline(db, tenant, pipeline_id)
    lag = _lag_or_none([t.topic for t in pipeline.tables])
    rows = db.execute(select(TableMapping, TableMetrics).outerjoin(TableMetrics).where(TableMapping.pipeline_id == pipeline.id)
                      .order_by(TableMapping.source_schema, TableMapping.source_table)).all()
    return [{
        "source_schema": m.source_schema, "source_table": m.source_table, "status": m.status, "status_reason": m.status_reason,
        "target_view": f"{database()}.{m.target_view}", "target_table": f"{database()}.{m.target_table}", "topic": m.topic,
        "schema_version": m.schema_version, "primary_keys": [k["source_name"] for k in m.primary_keys],
        "explicit_projection": m.explicit_projection, "columns": m.columns,
        "metrics": metrics.table_metrics(mt, (lag or {}).get(m.topic), datetime.now(UTC)),
    } for m, mt in rows]


@router.get("/{pipeline_id}/metrics", summary="Pipeline and table metrics (units and measurement time included)")
def pipeline_metrics(pipeline_id: uuid.UUID, db: Session = Depends(get_db), tenant: uuid.UUID = Depends(current_tenant)):
    pipeline = service.get_pipeline(db, tenant, pipeline_id)
    return metrics.pipeline_metrics(db, pipeline, _lag_or_none([t.topic for t in pipeline.tables]))


@router.get("/{pipeline_id}/errors", response_model=ErrorList, summary="Recorded replication errors (sanitized, deduplicated)")
def errors(pipeline_id: uuid.UUID, limit: int = Query(default=50, ge=1, le=500), offset: int = Query(default=0, ge=0),
           db: Session = Depends(get_db), tenant: uuid.UUID = Depends(current_tenant)):
    pipeline = service.get_pipeline(db, tenant, pipeline_id)
    query = select(ReplicationError, TableMapping).outerjoin(TableMapping).where(ReplicationError.pipeline_id == pipeline.id)
    total = db.scalar(select(func.count()).select_from(ReplicationError).where(ReplicationError.pipeline_id == pipeline.id))
    rows = db.execute(query.order_by(ReplicationError.last_seen_at.desc()).limit(limit).offset(offset)).all()
    return {"total": total, "items": [{
        "kind": e.kind, "table": f"{m.source_schema}.{m.source_table}" if m else None, "message": e.message, "topic": e.topic,
        "partition": e.partition, "offset": e.kafka_offset, "occurrences": e.occurrences,
        "first_seen_at": e.first_seen_at, "last_seen_at": e.last_seen_at,
    } for e, m in rows]}
