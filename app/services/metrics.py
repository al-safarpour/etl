"""Replication counters, error records and dashboard metric aggregation.

Counters are updated once per flushed batch (never per row) and aggregate across consumer replicas.
`events_applied` counts delivered change events written to ClickHouse; after a crash, replayed events
are counted again, so it is a delivery counter, not a count of unique logical rows.
"""

import uuid
from datetime import UTC, datetime

from prometheus_client.core import GaugeMetricFamily
from sqlalchemy import case, func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

from app.models import Pipeline, ReplicationError, TableMapping, TableMetrics

WINDOW_SECONDS = 60


def record_error(
    session: Session, pipeline_id: uuid.UUID, mapping_id: uuid.UUID | None, kind: str, message: str,
    topic: str = "", partition: int = -1, offset: int = -1,
) -> None:
    """Upsert one error; repeats of the same event/kind only bump the occurrence counter."""
    stmt = insert(ReplicationError).values(
        id=uuid.uuid4(), pipeline_id=pipeline_id, table_mapping_id=mapping_id, kind=kind, message=message[:2000],
        topic=topic, partition=partition, kafka_offset=offset,
    )
    session.execute(stmt.on_conflict_do_update(
        constraint="uq_replication_error",
        set_={"occurrences": ReplicationError.occurrences + 1, "last_seen_at": func.now(), "message": stmt.excluded.message},
    ))
    session.commit()


def record_batch(session: Session, mapping_id: uuid.UUID, events: int, source_ts_ms: int | None, failed: bool = False) -> None:
    now = datetime.now(UTC)
    session.execute(insert(TableMetrics).values(table_mapping_id=mapping_id).on_conflict_do_nothing())
    m = TableMetrics
    window_expired = (m.window_started_at.is_(None)) | (m.window_started_at < func.now() - func.make_interval(0, 0, 0, 0, 0, 0, WINDOW_SECONDS))
    values = {"failed_batches": m.failed_batches + 1} if failed else {
        "events_applied": m.events_applied + events,
        "batches_written": m.batches_written + 1,
        "last_insert_at": now,
        "last_event_source_at": func.greatest(m.last_event_source_at, datetime.fromtimestamp(source_ts_ms / 1000, UTC))
        if source_ts_ms else m.last_event_source_at,
        "last_window_rate": case(
            (window_expired & m.window_started_at.is_not(None),
             m.window_events / func.greatest(func.extract("epoch", func.now() - m.window_started_at), 1)),
            else_=m.last_window_rate,
        ),
        "window_events": case((window_expired, events), else_=m.window_events + events),
        "window_started_at": case((window_expired, func.now()), else_=m.window_started_at),
    }
    session.execute(update(m).where(m.table_mapping_id == mapping_id).values(**values))
    session.commit()


def _throughput(metrics: TableMetrics | None, now: datetime) -> float | None:
    if metrics is None or metrics.window_started_at is None:
        return None
    elapsed = (now - metrics.window_started_at).total_seconds()
    if elapsed > 2 * WINDOW_SECONDS:
        return 0.0
    if elapsed >= 5:
        return round(metrics.window_events / elapsed, 2)
    return metrics.last_window_rate


def table_metrics(metrics: TableMetrics | None, lag: dict | None, now: datetime) -> dict:
    return {
        "events_applied": metrics.events_applied if metrics else 0,
        "batches_written": metrics.batches_written if metrics else 0,
        "failed_batches": metrics.failed_batches if metrics else 0,
        "last_insert_at": metrics.last_insert_at if metrics else None,
        "last_event_source_at": metrics.last_event_source_at if metrics else None,
        "throughput_events_per_second": _throughput(metrics, now),
        "consumer_lag_events": lag["lag_events"] if lag else None,
        "committed_offset": lag["committed_offset"] if lag else None,
        "end_offset": lag["end_offset"] if lag else None,
    }


def pipeline_metrics(db: Session, pipeline: Pipeline, lag: dict[str, dict] | None) -> dict:
    """Aggregated metrics; `lag` maps topic -> consumer lag (None when Kafka is unreachable)."""
    now = datetime.now(UTC)
    rows = db.execute(
        select(TableMapping, TableMetrics).outerjoin(TableMetrics, TableMetrics.table_mapping_id == TableMapping.id)
        .where(TableMapping.pipeline_id == pipeline.id)
    ).all()
    tables = {}
    for mapping, metrics in rows:
        tables[f"{mapping.source_schema}.{mapping.source_table}"] = table_metrics(metrics, (lag or {}).get(mapping.topic), now) | {
            "status": mapping.status}
    last_error = db.scalar(select(ReplicationError).where(ReplicationError.pipeline_id == pipeline.id)
                           .order_by(ReplicationError.last_seen_at.desc()).limit(1))
    values = list(tables.values())
    inserts = [v["last_insert_at"] for v in values if v["last_insert_at"]]
    sources = [v["last_event_source_at"] for v in values if v["last_event_source_at"]]
    rates = [v["throughput_events_per_second"] for v in values if v["throughput_events_per_second"] is not None]
    lags = [v["consumer_lag_events"] for v in values if v["consumer_lag_events"] is not None]
    return {
        "measured_at": now,
        "units": {"lag": "events", "throughput": "events/second", "timestamps": "UTC"},
        "events_applied": sum(v["events_applied"] for v in values),
        "failed_batches": sum(v["failed_batches"] for v in values),
        "last_insert_at": max(inserts, default=None),
        "last_event_source_at": max(sources, default=None),
        "throughput_events_per_second": round(sum(rates), 2) if rates else None,
        "consumer_lag_events": sum(lags) if lags else None,
        "last_error": {"kind": last_error.kind, "message": last_error.message, "at": last_error.last_seen_at} if last_error else None,
        "note": "events_applied counts delivered change events (replays after recovery are counted again); "
                "consumer lag does not measure Oracle-to-Kafka (source) lag",
        "tables": tables,
    }


class ReplicationCollector:
    """Prometheus collector reading aggregated counters from PostgreSQL at scrape time."""

    def __init__(self, session_factory) -> None:
        self.session_factory = session_factory

    def collect(self):
        events = GaugeMetricFamily("cdc_events_applied", "Change events written to ClickHouse", labels=["namespace"])
        failed = GaugeMetricFamily("cdc_failed_batches", "Failed ClickHouse batch inserts", labels=["namespace"])
        blocked = GaugeMetricFamily("cdc_blocked_tables", "Tables blocked by schema or data errors", labels=["namespace"])
        with self.session_factory() as db:
            rows = db.execute(
                select(Pipeline.namespace, func.coalesce(func.sum(TableMetrics.events_applied), 0),
                       func.coalesce(func.sum(TableMetrics.failed_batches), 0),
                       func.count().filter(TableMapping.status == "blocked"))
                .join(TableMapping, TableMapping.pipeline_id == Pipeline.id)
                .outerjoin(TableMetrics, TableMetrics.table_mapping_id == TableMapping.id)
                .where(Pipeline.deleted_at.is_(None)).group_by(Pipeline.namespace)
            ).all()
        for ns, ev, fb, bl in rows:
            events.add_metric([ns], ev)
            failed.add_metric([ns], fb)
            blocked.add_metric([ns], bl)
        yield from (events, failed, blocked)
