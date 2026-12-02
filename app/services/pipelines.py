"""Pipeline planning, creation, lifecycle and reconciliation.

Lifecycle endpoints only record the desired state; `reconcile()` converges the external resources
(ClickHouse tables, Kafka topics, the Debezium connector) idempotently. It runs right after each
request and periodically from the API process, guarded by a per-pipeline advisory lock, so a
partially completed start is simply finished by the next pass.
"""

import logging
import time
import uuid
from datetime import UTC, datetime, timedelta

from sqlalchemy import delete, func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.config import get_settings
from app.connectors import clickhouse, kafka, oracle
from app.database import held_lock, new_session
from app.errors import ApiError
from app.models import Pipeline, SchemaVersion, Source, TableMapping
from app.schema_management import ddl
from app.schema_management.type_mapping import oracle_type_label, recommended_type, unsupported_reason
from app.schema_management.projection import (
    TablePlan, build_table_plan, duplicate_name_conflicts, layout_for, mark_case_collisions, resolve_selection,
)
from app.services import debezium, metrics, naming
from app.services.sources import target_for

logger = logging.getLogger(__name__)

SELECTION_KEYS = ("include_schemas", "include_tables", "exclude_schemas", "exclude_tables", "table_mappings")
DISCOVERY_INTERVAL = timedelta(minutes=5)
CLEANUP_INTERVAL = timedelta(minutes=10)
WRITING_STATUSES = ("STARTING", "SNAPSHOTTING", "RUNNING")
CONSUMER_REFRESH_SECONDS = 10  # must match the consumer's metadata refresh interval


# ---------------------------------------------------------------- planning

def _plan_tables(source: Source, namespace: str, selection: dict) -> tuple[list[TablePlan], list[str]]:
    with oracle.connect(target_for(source)) as conn:
        eligible = oracle.eligible_schema_names(conn)
        owners = [s for s in (selection.get("include_schemas") or eligible) if s in eligible]
        tables, logged = oracle.load_tables(conn, owners)
    selected, errors = resolve_selection(eligible, tables, selection)
    mappings = {(m["source_schema"], m["source_table"]): m for m in selection.get("table_mappings") or []}
    db_logged = bool(source.connection_info.get("supplemental_log_all"))
    plans = [
        build_table_plan(namespace, t, mappings.get((t.schema_name, t.table_name)), db_logged or (t.schema_name, t.table_name) in logged)
        for t in selected
    ]
    mark_case_collisions(plans)
    return plans, errors


def external_conflicts(db: Session, namespace: str, plans: list[TablePlan], owner: Pipeline | None) -> list[dict]:
    """Objects in PostgreSQL, Kafka, Kafka Connect or ClickHouse that collide with the namespace and are not owned."""
    conflicts = []
    existing = db.scalar(select(Pipeline).where(Pipeline.namespace == namespace))
    if existing is not None and (owner is None or existing.id != owner.id):
        state = "deleted pipeline (namespace retained)" if existing.deleted_at else "existing pipeline"
        conflicts.append({"kind": "namespace", "name": namespace, "reason": f"reserved by {state} '{existing.name}'"})
    names = [p.table for p in plans] + [p.view for p in plans]
    taken = db.scalars(select(TableMapping.target_table).where(
        TableMapping.target_table.in_(names) | TableMapping.target_view.in_(names) | TableMapping.topic.in_([p.topic for p in plans]),
        TableMapping.pipeline_id != (owner.id if owner else uuid.uuid4()),
    )).all()
    conflicts += [{"kind": "destination_mapping", "name": n, "reason": "owned by another pipeline"} for n in taken]

    owned_topics = set(owner.owned_topics) if owner else set()
    for topic in sorted(kafka.list_topics()):
        if (topic == namespace or topic.startswith(namespace + ".")) and topic not in owned_topics:
            conflicts.append({"kind": "kafka_topic", "name": topic, "reason": "exists and is not owned by this pipeline"})
    connector = naming.connector_name(namespace)
    if connector in debezium.list_connectors() and not (owner and owner.connector_state.get("provisioning")):
        conflicts.append({"kind": "kafka_connect_connector", "name": connector, "reason": "exists and is not owned by this pipeline"})
    comment = ddl.owner_comment(owner.id) if owner else None
    for name, info in clickhouse.objects_with_prefix(clickhouse.client(), namespace + "__").items():
        if info["comment"] != comment:
            conflicts.append({"kind": "clickhouse_object", "name": f"{clickhouse.database()}.{name}",
                              "reason": "exists and is not owned by this pipeline"})
    return conflicts


def plan_pipeline(db: Session, source: Source, prefix: str, selection: dict, owner: Pipeline | None = None) -> dict:
    """Full validation used by preview, create and resync. Creates nothing."""
    errors, warnings = [], []
    try:
        namespace = naming.build_namespace(prefix, source.name, source.db_name)
    except ValueError as exc:
        return {"valid": False, "namespace": None, "errors": [str(exc)], "plans": [], "conflicts": [], "warnings": []}
    if source.status != "ready":
        errors.append(f"source status is '{source.status}': {source.last_error or 'run POST /sources/{id}/test'}")
    plans, selection_errors = _plan_tables(source, namespace, selection)
    errors += selection_errors
    explicit = {naming_key for naming_key in (selection.get("include_tables") or [])}
    explicit |= {f"{m['source_schema']}.{m['source_table']}" for m in selection.get("table_mappings") or []}
    for p in plans:
        if not p.supported and p.qualified_name in explicit:
            errors.append(f"{p.qualified_name} cannot be replicated: {p.reason}")
        if p.supported:
            errors += [f"{p.qualified_name}: {e}" for e in p.errors]
            warnings += [f"{p.qualified_name}: {w}" for w in p.warnings]
    if not any(p.supported for p in plans):
        errors.append("the selection contains no replicable tables")
    conflicts = duplicate_name_conflicts([p for p in plans if p.supported])
    conflicts += external_conflicts(db, namespace, plans, owner)
    return {"valid": not errors and not conflicts, "namespace": namespace, "plans": plans, "errors": errors,
            "warnings": warnings, "conflicts": conflicts}


def preview_response(result: dict) -> dict:
    ns = result["namespace"]
    database = clickhouse.database()
    tables, blocked = [], []
    for p in result["plans"]:
        if not p.supported:
            blocked.append({"table": p.qualified_name, "reason": p.reason})
            continue
        layout = layout_for(database, p.view, p.table, p.primary_keys, p.columns)
        by_name = {c.name: c for c in p.schema.columns}
        tables.append({
            "source_schema": p.schema.schema_name, "source_table": p.schema.table_name, "supported": True, "reason": None,
            "target_view": f"{database}.{p.view}", "target_table": f"{database}.{p.table}", "topic": p.topic,
            "primary_keys": p.schema.primary_keys,
            "hidden_key_columns": [ddl.key_column(i) for i in range(len(p.primary_keys))],
            "columns": [{
                "source_name": c["source_name"], "oracle_type": oracle_type_label(by_name[c["source_name"]]),
                "selected": c["selected"], "target_name": c["target_name"],
                "recommended_type": None if unsupported_reason(by_name[c["source_name"]]) else recommended_type(by_name[c["source_name"]]),
                "target_type": c["target_type"],
            } for c in p.columns],
            "warnings": p.warnings, "errors": p.errors,
            "ddl": [ddl.create_table_sql(layout, "cdc-pipeline:<id>"), ddl.create_view_sql(layout, "cdc-pipeline:<id>")]
            if not p.errors else [],
        })
    return {
        "valid": result["valid"], "namespace": ns, "connector_name": naming.connector_name(ns) if ns else None,
        "clickhouse_database": database,
        "topics": {"schema_changes": ns, "schema_history": naming.history_topic(ns), "signal": naming.signal_topic(ns)} if ns else {},
        "tables": tables, "blocked_tables": blocked, "conflicts": result["conflicts"], "errors": result["errors"],
        "warnings": result["warnings"],
    }


def _mapping_rows(pipeline_id: uuid.UUID, plans: list[TablePlan]) -> list[TableMapping]:
    rows = []
    for p in plans:
        m = TableMapping(
            id=uuid.uuid4(), pipeline_id=pipeline_id, source_schema=p.schema.schema_name, source_table=p.schema.table_name,
            target_suffix=p.target_suffix, target_view=p.view, target_table=p.table, topic=p.topic,
            primary_keys=p.primary_keys, columns=p.columns, explicit_projection=p.explicit_projection,
            status="pending" if p.supported else "unsupported", status_reason=p.reason, schema_version=1,
        )
        rows.append(m)
    return rows


def _schema_version_rows(mappings: list[TableMapping], plans: list[TablePlan]) -> list[SchemaVersion]:
    return [
        SchemaVersion(table_mapping_id=m.id, version=1, source_schema=p.schema.to_dict(), mapped_schema=p.columns,
                      schema_hash=p.schema.semantic_hash())
        for m, p in zip(mappings, plans)
        if p.supported
    ]


def _raise_invalid(result: dict) -> None:
    if result["conflicts"]:
        raise ApiError(409, "Namespace or destination conflict", conflicts=result["conflicts"], errors=result["errors"])
    if not result["valid"]:
        raise ApiError(422, "Pipeline validation failed", errors=result["errors"], warnings=result["warnings"])


def selection_of(body: dict) -> dict:
    return {k: body.get(k) for k in SELECTION_KEYS if body.get(k)}


def create_pipeline(db: Session, source: Source, body: dict) -> Pipeline:
    selection = selection_of(body)
    result = plan_pipeline(db, source, body["prefix"], selection)  # repeated here: never trust a prior preview
    _raise_invalid(result)
    ns = result["namespace"]
    pipeline = Pipeline(
        id=uuid.uuid4(), tenant_id=source.tenant_id, source_id=source.id, name=body["name"], prefix=body["prefix"],
        namespace=ns, connector_name=naming.connector_name(ns), selection=selection,
        settings={k: body[k] for k in ("snapshot_mode", "schema_evolution", "batch_size", "flush_interval_seconds")},
        desired_status="STOPPED", status="CREATED", connector_state={}, owned_topics=[],
    )
    mappings = _mapping_rows(pipeline.id, result["plans"])
    try:
        db.add(pipeline)
        db.flush()  # the unique namespace insert is the atomic reservation
        db.add_all(mappings)
        db.flush()
        db.add_all(_schema_version_rows(mappings, result["plans"]))
        db.commit()
    except IntegrityError as exc:
        db.rollback()
        raise ApiError(409, "Pipeline name or namespace already in use", conflicts=[
            {"kind": "pipeline_name", "name": body["name"], "reason": "names are unique per tenant"},
            {"kind": "namespace", "name": ns, "reason": "may have been reserved concurrently"},
        ]) from exc
    logger.info("Pipeline %s created with namespace %s (%d tables)", pipeline.id, ns, len(mappings))
    return pipeline


def update_pipeline(db: Session, pipeline: Pipeline, changes: dict) -> Pipeline:
    identity = {k for k in changes if k in SELECTION_KEYS or k == "snapshot_mode"}
    if identity and pipeline.status != "CREATED":
        raise ApiError(409, "Selection and mapping changes on a started pipeline require POST /resync")
    if identity:
        selection = {k: v for k, v in (pipeline.selection | {k: changes[k] for k in SELECTION_KEYS if k in changes}).items() if v}
        result = plan_pipeline(db, pipeline.source, pipeline.prefix, selection, owner=pipeline)
        _raise_invalid(result)
        _replace_mappings(db, pipeline, result["plans"])
        pipeline.selection = selection
    if "name" in changes and changes["name"]:
        pipeline.name = changes["name"]
    settings = dict(pipeline.settings)
    for key in ("snapshot_mode", "schema_evolution", "batch_size", "flush_interval_seconds"):
        if changes.get(key) is not None:
            settings[key] = changes[key]
    pipeline.settings = settings
    try:
        db.commit()
    except IntegrityError as exc:
        db.rollback()
        raise ApiError(409, "Pipeline name already in use") from exc
    return pipeline


def _replace_mappings(db: Session, pipeline: Pipeline, plans: list[TablePlan]) -> None:
    db.execute(delete(TableMapping).where(TableMapping.pipeline_id == pipeline.id))
    db.flush()
    mappings = _mapping_rows(pipeline.id, plans)
    db.add_all(mappings)
    db.flush()
    db.add_all(_schema_version_rows(mappings, plans))
    db.expire(pipeline, ["tables"])


# ---------------------------------------------------------------- lifecycle requests

def set_desired(db: Session, pipeline: Pipeline, action: str, body: dict | None = None) -> None:
    if pipeline.deleted_at:
        raise ApiError(404, "Pipeline not found")
    if action == "start":
        if pipeline.status == "RESYNCING":
            raise ApiError(409, "Pipeline is resynchronizing")
        pipeline.desired_status = "RUNNING"
        # Starting again is idempotent and also triggers an immediate discovery of new tables (all-mode).
        pipeline.connector_state = {k: v for k, v in pipeline.connector_state.items() if k != "discovered_at"}
        if pipeline.status in ("FAILED", "BLOCKED", "STOPPED"):
            pipeline.status, pipeline.status_detail = "STARTING", None
    elif action == "pause":
        if pipeline.status == "CREATED":
            raise ApiError(409, "Pipeline has not been started")
        pipeline.desired_status = "PAUSED"
    elif action == "resume":
        if pipeline.desired_status != "PAUSED":
            raise ApiError(409, "Pipeline is not paused")
        pipeline.desired_status = "RUNNING"
    elif action == "restart":
        if pipeline.status == "CREATED":
            raise ApiError(409, "Pipeline has not been started")
        pipeline.desired_status = "RUNNING"
        pipeline.connector_state = pipeline.connector_state | {"restart_requested": True}
        if pipeline.status in ("FAILED", "BLOCKED"):
            pipeline.status, pipeline.status_detail = "STARTING", None
    elif action == "resync":
        if pipeline.status == "CREATED":
            raise ApiError(409, "Pipeline has not been started; use PATCH and start instead")
        selection = pipeline.selection
        if body and any(body.get(k) is not None for k in SELECTION_KEYS):
            selection = selection_of(body)
        result = plan_pipeline(db, pipeline.source, pipeline.prefix, selection, owner=pipeline)
        _raise_invalid(result)
        pipeline.selection = selection
        pipeline.desired_status = "RESYNC"
        pipeline.status, pipeline.status_detail = "RESYNCING", "waiting for consumers to stop writing"
        pipeline.connector_state = pipeline.connector_state | {"resync_requested_at": datetime.now(UTC).isoformat()}
    db.commit()
    logger.info("Pipeline %s: %s requested (desired=%s)", pipeline.id, action, pipeline.desired_status)


def delete_pipeline(db: Session, pipeline: Pipeline) -> None:
    """Stop capture and processing; keep topics, tables and the namespace reservation (tombstone)."""
    debezium.delete(pipeline.connector_name)
    debezium.remove_secret(pipeline.connector_name)
    pipeline.deleted_at = datetime.now(UTC)
    pipeline.desired_status, pipeline.status = "STOPPED", "STOPPED"
    pipeline.status_detail = "deleted; Kafka topics, ClickHouse tables and the namespace are retained"
    db.commit()
    logger.info("Pipeline %s deleted (resources retained, namespace %s reserved)", pipeline.id, pipeline.namespace)


# ---------------------------------------------------------------- reconciliation

def reconcile_all() -> None:
    with new_session() as db:
        ids = db.scalars(select(Pipeline.id).where(Pipeline.deleted_at.is_(None), Pipeline.status != "CREATED")).all()
    for pipeline_id in ids:
        try:
            reconcile(pipeline_id)
        except Exception:
            logger.exception("Reconciliation of pipeline %s failed", pipeline_id)


def reconcile(pipeline_id: uuid.UUID) -> None:
    with held_lock(f"pipeline:{pipeline_id}") as acquired, new_session() as db:
        if not acquired:
            return  # another API worker is reconciling this pipeline
        pipeline = db.get(Pipeline, pipeline_id)
        if pipeline is None or pipeline.deleted_at is not None:
            return
        try:
            _reconcile(db, pipeline)
        except ApiError as exc:
            # 503 = transient infrastructure failure (retried by the loop); others need user action.
            db.rollback()
            pipeline.status = "FAILED" if exc.status == 503 else "BLOCKED"
            pipeline.status_detail = exc.detail + (f" {exc.extra}" if exc.extra else "")
            pipeline.connector_state = pipeline.connector_state | {"retry": exc.status == 503}
            db.commit()
            logger.error("Pipeline %s %s: %s", pipeline.namespace, pipeline.status, pipeline.status_detail)
        except debezium.ConnectError as exc:
            db.rollback()
            pipeline.status, pipeline.status_detail = "BLOCKED", str(exc)
            db.commit()
            logger.error("Pipeline %s connector error: %s", pipeline.namespace, exc)


def _reconcile(db: Session, pipeline: Pipeline) -> None:
    desired = pipeline.desired_status
    if pipeline.status == "BLOCKED":
        return  # needs user action (start/restart/resync resets it)
    if desired == "RESYNC":
        _resync(db, pipeline)
        return
    if desired == "PAUSED":
        if pipeline.status != "PAUSED":
            if debezium.get_status(pipeline.connector_name):
                debezium.pause(pipeline.connector_name)
            pipeline.status, pipeline.status_detail = "PAUSED", "connector paused; consumer writes stopped"
            pipeline.connector_state = pipeline.connector_state | {"connector": "PAUSED"}
            db.commit()
        return
    if desired != "RUNNING":
        return
    state = pipeline.connector_state
    needs_provision = (
        pipeline.status in ("CREATED", "STARTING", "STOPPED", "PAUSED")
        or (pipeline.status == "FAILED" and state.get("retry"))
        or state.get("config_stale")
        or any(t.status == "pending" for t in pipeline.tables)
    )
    if not needs_provision and _all_mode(pipeline) and _discovery_due(pipeline):
        needs_provision = _discover_new_tables(db, pipeline)
    if needs_provision:
        previously_started = bool(state.get("initial_snapshot_requested"))
        added = _provision(db, pipeline)
        if added and previously_started and pipeline.settings.get("snapshot_mode") == "initial":
            # Tables added to a running connector need an explicit backfill (blocking snapshot via Kafka signal).
            request_snapshot(db, pipeline, added)
    if _due(pipeline, "cleaned_at", CLEANUP_INTERVAL):
        _cleanup_tables(db, pipeline)
    if pipeline.connector_state.get("restart_requested"):
        debezium.restart(pipeline.connector_name)
        pipeline.connector_state = {k: v for k, v in pipeline.connector_state.items() if k != "restart_requested"}
        db.commit()
    _refresh_status(db, pipeline)


def _active_tables(pipeline: Pipeline) -> list[TableMapping]:
    return [t for t in pipeline.tables if t.status in ("pending", "active", "blocked")]


def _layout(table: TableMapping):
    return layout_for(clickhouse.database(), table.target_view, table.target_table, table.primary_keys, table.columns)


def _provision(db: Session, pipeline: Pipeline) -> list[TableMapping]:
    """Idempotently create/verify every external resource of the pipeline, then start capture.
    Returns the tables that were newly activated."""
    source = pipeline.source
    if source.status != "ready":
        raise ApiError(422, f"Source is not ready ({source.status}): {source.last_error}")
    pipeline.status, pipeline.status_detail = "STARTING", None
    db.commit()
    tables = _active_tables(pipeline)
    conflicts = external_conflicts(db, pipeline.namespace, [], pipeline)
    if conflicts:
        raise ApiError(409, "Unowned resources exist in the pipeline namespace", conflicts=conflicts)

    ch = clickhouse.client()
    ch.command(ddl.create_database_sql(clickhouse.database()))
    new_tables = [t for t in tables if t.status == "pending"]
    for table in tables:
        clickhouse.ensure_table(ch, _layout(table), pipeline.id)

    topics = [t.topic for t in tables]
    infra_topics = [pipeline.namespace, naming.signal_topic(pipeline.namespace)]
    pipeline.owned_topics = sorted(set(pipeline.owned_topics) | set(topics) | set(infra_topics)
                                   | {naming.history_topic(pipeline.namespace)})
    db.commit()  # record ownership intent before creating topics
    kafka.create_topics(topics, kafka.DATA_TOPIC_CONFIG)
    kafka.create_topics(infra_topics, kafka.SCHEMA_TOPIC_CONFIG)

    debezium.write_secret(pipeline.connector_name, target_for(source).password)
    config = debezium.build_config(pipeline, source, tables)
    if errors := debezium.validate(config):
        raise ApiError(422, "Debezium rejected the connector configuration", errors=errors)
    existed = debezium.get_status(pipeline.connector_name) is not None
    pipeline.connector_state = pipeline.connector_state | {"provisioning": True}
    db.commit()
    debezium.put_config(pipeline.connector_name, config)
    status = debezium.get_status(pipeline.connector_name) or {}
    if status.get("connector", {}).get("state") == "PAUSED":
        debezium.resume(pipeline.connector_name)
    if existed and pipeline.connector_state.get("config_stale"):
        debezium.restart(pipeline.connector_name)

    for table in tables:
        if table.status == "pending":
            table.status = "active"
    state = {k: v for k, v in pipeline.connector_state.items() if k not in ("config_stale", "retry")}
    state["initial_snapshot_requested"] = True
    pipeline.connector_state = state
    db.commit()
    logger.info("Pipeline %s provisioned: %d tables, connector %s", pipeline.namespace, len(tables), pipeline.connector_name)
    return new_tables


def request_snapshot(db: Session, pipeline: Pipeline, tables: list[TableMapping]) -> None:
    collections = [naming.escape_regex(debezium.snapshot_collection(pipeline.source, t.source_schema, t.source_table)) for t in tables]
    kafka.send_signal(naming.signal_topic(pipeline.namespace), pipeline.namespace, {
        "type": "execute-snapshot", "data": {"data-collections": collections, "type": "blocking"},
    })
    pipeline.snapshot_status = "requested"
    db.commit()
    logger.info("Requested blocking snapshot of %d tables for %s", len(tables), pipeline.namespace)


def _refresh_status(db: Session, pipeline: Pipeline) -> None:
    status = debezium.get_status(pipeline.connector_name)
    now = datetime.now(UTC)
    pipeline.status_checked_at = now
    if status is None:
        pipeline.status, pipeline.status_detail = "FAILED", "connector is missing from Kafka Connect"
        pipeline.connector_state = pipeline.connector_state | {"retry": True}
        db.commit()
        return
    tasks = [{"id": t["id"], "state": t["state"], "worker_id": t.get("worker_id"),
              "error": (t.get("trace") or "").splitlines()[0][:500] if t.get("trace") else None} for t in status.get("tasks", [])]
    connector_state = status["connector"]["state"]
    pipeline.connector_state = pipeline.connector_state | {"connector": connector_state, "tasks": tasks, "checked_at": now.isoformat()}
    failed = [t for t in tasks if t["state"] == "FAILED"]
    if connector_state == "FAILED" or failed:
        pipeline.status = "FAILED"
        pipeline.status_detail = (failed[0]["error"] if failed else "connector failed") + " (fix the cause, then POST /restart)"
        metrics.record_error(db, pipeline.id, None, "connector_failed", _task_trace(status))
    elif connector_state == "PAUSED":
        pipeline.status = "PAUSED"
    elif connector_state == "RUNNING" and tasks and all(t["state"] == "RUNNING" for t in tasks):
        pipeline.snapshot_status = _snapshot_status(pipeline)
        pipeline.status = "SNAPSHOTTING" if pipeline.snapshot_status in ("in_progress", "requested") else "RUNNING"
        blocked = [t for t in pipeline.tables if t.status == "blocked"]
        pipeline.status_detail = f"{len(blocked)} table(s) blocked" if blocked else None
    else:
        pipeline.status, pipeline.status_detail = "STARTING", f"connector {connector_state}, tasks {[t['state'] for t in tasks]}"
    db.commit()


def _task_trace(status: dict) -> str:
    """Root cause lines of a failed task trace (Java 'Caused by' lines), without stack frames."""
    traces = [t.get("trace") or "" for t in status.get("tasks", [])] + [status["connector"].get("trace") or ""]
    lines = [line.strip() for trace in traces for line in trace.splitlines()
             if line and not line.startswith(("\tat ", "\t...")) and not line.strip().startswith("at ")]
    return "\n".join(lines[:6])[:2000] or "connector failed"


def _snapshot_status(pipeline: Pipeline) -> str:
    """Initial snapshot state from the connector's source offset; blocking snapshots ("requested") are
    marked completed by the consumer when it sees the snapshot's last event."""
    if pipeline.snapshot_status in ("requested", "completed") or pipeline.settings.get("snapshot_mode") == "no_data":
        return pipeline.snapshot_status or "skipped"
    offsets = debezium.get_offsets(pipeline.connector_name)
    if not offsets:
        return "in_progress"  # no offset is committed before the first snapshot records are flushed
    offset = offsets[0].get("offset") or {}
    snapshot = str(offset.get("snapshot", "")).lower()  # "true"/"initial"/"blocking" while snapshotting
    if snapshot not in ("", "false") and str(offset.get("snapshot_completed", "false")).lower() != "true":
        return "in_progress"
    return "completed"


def _due(pipeline: Pipeline, state_key: str, interval: timedelta) -> bool:
    last = pipeline.connector_state.get(state_key)
    return last is None or datetime.fromisoformat(last) < datetime.now(UTC) - interval


def _cleanup_tables(db: Session, pipeline: Pipeline) -> None:
    """Keep only the latest version of each row (and no deleted rows) in the physical tables."""
    ch = clickhouse.client()
    for table in pipeline.tables:
        if table.status in ("active", "blocked", "source_dropped") and clickhouse.cleanup_table(ch, _layout(table)):
            logger.info("Cleaned old versions and deleted rows from %s", table.target_table)
    pipeline.connector_state = pipeline.connector_state | {"cleaned_at": datetime.now(UTC).isoformat()}
    db.commit()


def _all_mode(pipeline: Pipeline) -> bool:
    return not pipeline.selection.get("include_tables")


def _discovery_due(pipeline: Pipeline) -> bool:
    last = pipeline.connector_state.get("discovered_at")
    return last is None or datetime.fromisoformat(last) < datetime.now(UTC) - DISCOVERY_INTERVAL


def _discover_new_tables(db: Session, pipeline: Pipeline) -> bool:
    """All-mode: add newly eligible application tables (never native objects). Returns True if any were added."""
    pipeline.connector_state = pipeline.connector_state | {"discovered_at": datetime.now(UTC).isoformat()}
    known = {(t.source_schema, t.source_table) for t in pipeline.tables}
    plans, _ = _plan_tables(pipeline.source, pipeline.namespace, pipeline.selection)
    new_plans = [p for p in plans if (p.schema.schema_name, p.schema.table_name) not in known]
    usable = [p for p in new_plans if not p.supported or not p.errors]
    if not usable:
        db.commit()
        return False
    mappings = _mapping_rows(pipeline.id, usable)
    db.add_all(mappings)
    db.flush()
    db.add_all(_schema_version_rows(mappings, usable))
    db.commit()
    db.refresh(pipeline)
    logger.info("Discovered %d new tables for %s: %s", len(usable), pipeline.namespace, [p.qualified_name for p in usable])
    return any(p.supported for p in usable)


def _resync(db: Session, pipeline: Pipeline) -> None:
    """Rebuild the pipeline's owned ClickHouse tables from a fresh snapshot.

    Consumers stop writing this pipeline while it is RESYNCING. Events already in Kafka are skipped
    by recording per-topic start offsets, so old and new generations never mix.
    """
    requested = datetime.fromisoformat(pipeline.connector_state["resync_requested_at"])
    grace = timedelta(seconds=3 * CONSUMER_REFRESH_SECONDS)
    if datetime.now(UTC) - requested < grace:
        time.sleep((requested + grace - datetime.now(UTC)).total_seconds())
    ch = clickhouse.client()
    comment = ddl.owner_comment(pipeline.id)
    for name, info in clickhouse.objects_with_prefix(ch, pipeline.namespace + "__").items():
        if info["comment"] == comment:
            ch.command(ddl.drop_sql(clickhouse.database(), name, view=info["engine"] == "View"))
    result = plan_pipeline(db, pipeline.source, pipeline.prefix, pipeline.selection, owner=pipeline)
    # Our own dropped objects no longer conflict; anything left is a real problem.
    _raise_invalid(result)
    _replace_mappings(db, pipeline, result["plans"])
    topics = [t.topic for t in pipeline.tables] + [pipeline.namespace]
    starts = kafka.end_offsets(topics)
    pipeline.generation += 1
    pipeline.connector_state = {k: v for k, v in pipeline.connector_state.items() if k != "resync_requested_at"} | {
        "topic_start_offsets": starts, "config_stale": True}
    pipeline.desired_status, pipeline.status_detail = "RUNNING", f"generation {pipeline.generation}: rebuilding"
    pipeline.status = "STARTING"
    db.commit()
    _provision(db, pipeline)
    request_snapshot(db, pipeline, _active_tables(pipeline))
    _refresh_status(db, pipeline)
    logger.info("Pipeline %s resync started (generation %d)", pipeline.namespace, pipeline.generation)



# ---------------------------------------------------------------- read models

def to_out(pipeline: Pipeline) -> dict:
    return {
        "id": pipeline.id, "name": pipeline.name, "source_id": pipeline.source_id, "source_name": pipeline.source.name,
        "prefix": pipeline.prefix, "namespace": pipeline.namespace, "connector_name": pipeline.connector_name,
        "selection": pipeline.selection, "settings": pipeline.settings, "desired_status": pipeline.desired_status,
        "status": pipeline.status, "status_detail": pipeline.status_detail, "snapshot_status": pipeline.snapshot_status,
        "connector_state": {k: v for k, v in pipeline.connector_state.items() if k in ("connector", "tasks", "checked_at")},
        "generation": pipeline.generation,
        "table_count": len([t for t in pipeline.tables if t.status != "unsupported"]),
        "blocked_table_count": len([t for t in pipeline.tables if t.status in ("blocked", "unsupported")]),
        "created_at": pipeline.created_at, "updated_at": pipeline.updated_at,
    }


def get_pipeline(db: Session, tenant_id: uuid.UUID, pipeline_id: uuid.UUID) -> Pipeline:
    pipeline = db.get(Pipeline, pipeline_id)
    if pipeline is None or pipeline.tenant_id != tenant_id or pipeline.deleted_at is not None:
        raise ApiError(404, "Pipeline not found")
    return pipeline


def list_pipelines(db: Session, tenant_id: uuid.UUID, source_id: uuid.UUID | None, status: str | None, limit: int, offset: int):
    query = select(Pipeline).where(Pipeline.tenant_id == tenant_id, Pipeline.deleted_at.is_(None))
    if source_id:
        query = query.where(Pipeline.source_id == source_id)
    if status:
        query = query.where(Pipeline.status == status.upper())
    total = db.scalar(select(func.count()).select_from(query.subquery()))
    items = db.scalars(query.order_by(Pipeline.created_at).limit(limit).offset(offset)).all()
    return items, total


def replication_status(pipeline: Pipeline) -> str:
    statuses = [t.status for t in pipeline.tables]
    if pipeline.status not in ("RUNNING", "SNAPSHOTTING"):
        return "not_replicating"
    if statuses and all(s in ("blocked", "unsupported", "source_dropped") for s in statuses):
        return "blocked"
    if any(s in ("blocked", "unsupported", "source_dropped") for s in statuses):
        return "partial"
    return "replicating"


def consumer_writes_allowed(pipeline: Pipeline) -> bool:
    return pipeline.deleted_at is None and pipeline.desired_status == "RUNNING" and pipeline.status in WRITING_STATUSES + ("FAILED", "BLOCKED")


def settings_batch(pipeline: Pipeline) -> tuple[int, float]:
    s = get_settings()
    return (int(pipeline.settings.get("batch_size") or s.consumer_batch_size),
            float(pipeline.settings.get("flush_interval_seconds") or s.consumer_flush_interval_seconds))
