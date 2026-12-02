import uuid

from fastapi import APIRouter, Depends, Query
from prometheus_client import CONTENT_TYPE_LATEST, REGISTRY, generate_latest
from sqlalchemy import select, text
from sqlalchemy.orm import Session
from starlette.responses import JSONResponse, Response

from app.connectors import clickhouse, kafka
from app.database import get_db
from app.errors import ApiError
from app.models import Source
from app.security import current_tenant
from app.services import debezium, metrics
from app.services import pipelines as pipeline_service
from app.services import sources as source_service

router = APIRouter(tags=["dashboard"])
health_router = APIRouter(tags=["health"])


@router.get("/dashboard/overview", summary="Sources (masked), their pipelines and live metrics")
def overview(
    source_id: uuid.UUID | None = None,
    status: str | None = Query(default=None, description="Filter pipelines by lifecycle status"),
    limit: int = Query(default=20, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    db: Session = Depends(get_db),
    tenant: uuid.UUID = Depends(current_tenant),
):
    query = select(Source).where(Source.tenant_id == tenant).order_by(Source.name)
    if source_id:
        query = query.where(Source.id == source_id)
    sources = db.scalars(query.limit(limit).offset(offset)).all()
    pipelines = [p for s in sources for p in source_service.active_pipelines(s) if not status or p.status == status.upper()]
    try:
        lag = kafka.consumer_lag([t.topic for p in pipelines for t in p.tables])
    except ApiError:
        lag = None
    items = []
    for source in sources:
        out = source_service.to_out(source)
        out["pipelines"] = [
            pipeline_service.to_out(p) | {
                "replication_status": pipeline_service.replication_status(p),
                "tables": [{"source": f"{t.source_schema}.{t.source_table}", "status": t.status, "reason": t.status_reason,
                            "view": f"{clickhouse.database()}.{t.target_view}", "topic": t.topic} for t in p.tables],
                "metrics": {k: v for k, v in metrics.pipeline_metrics(db, p, lag).items() if k != "tables"},
            }
            for p in source_service.active_pipelines(source) if p in pipelines
        ]
        items.append(out)
    return {"items": items, "limit": limit, "offset": offset, "kafka_lag_available": lag is not None}


@health_router.get("/health", summary="Liveness")
def health():
    return {"status": "ok"}


@health_router.get("/ready", summary="Readiness of PostgreSQL, Kafka, Kafka Connect and ClickHouse")
def ready(db: Session = Depends(get_db)):
    checks = {}
    for name, probe in (
        ("postgres", lambda: db.execute(text("SELECT 1"))),
        ("kafka", kafka.list_topics),
        ("kafka_connect", debezium.list_connectors),
        ("clickhouse", lambda: clickhouse.client().command("SELECT 1")),
    ):
        try:
            probe()
            checks[name] = "ok"
        except Exception as exc:  # readiness reports every dependency instead of failing on the first
            checks[name] = f"unavailable: {str(exc).splitlines()[0][:200] if str(exc) else type(exc).__name__}"
    ok = all(v == "ok" for v in checks.values())
    return JSONResponse({"status": "ready" if ok else "not_ready", "checks": checks}, status_code=200 if ok else 503)


@health_router.get("/metrics", summary="Prometheus metrics", include_in_schema=True)
def prometheus_metrics():
    return Response(generate_latest(REGISTRY), media_type=CONTENT_TYPE_LATEST)

