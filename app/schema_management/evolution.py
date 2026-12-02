"""Safe schema evolution driven by Debezium's public schema change topic (structured tableChanges).

Supported automatically: new nullable columns, compatible type widening, NOT NULL -> NULL,
string length changes (no-op). Everything else blocks the table with a reason; nothing destructive
is executed automatically.
"""

import copy
import logging
from dataclasses import dataclass, field

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.connectors.clickhouse import database as ddl_database
from app.database import advisory_lock
from app.models import Pipeline, SchemaVersion, TableMapping
from app.schema_management import ddl
from app.schema_management.projection import layout_for
from app.services import naming
from app.schema_management.type_mapping import TableSchema, recommended_type, unsupported_reason, validate_target_type

logger = logging.getLogger(__name__)


@dataclass
class SchemaDiff:
    columns: list[dict]  # new column mapping
    add: list[tuple[str, str]] = field(default_factory=list)  # (target_name, type)
    modify: list[tuple[str, str]] = field(default_factory=list)
    block_reason: str | None = None
    notes: list[str] = field(default_factory=list)


def compare_schemas(
    old: TableSchema, new: TableSchema, columns: list[dict], key_columns: list[str], explicit: bool, next_version: int,
    evolution_mode: str = "safe_changes",
) -> SchemaDiff:
    diff = SchemaDiff(columns=copy.deepcopy(columns))
    by_source = {c["source_name"]: c for c in diff.columns}

    def block(reason: str) -> SchemaDiff:
        diff.block_reason = reason
        return diff

    if list(new.primary_keys) != list(old.primary_keys):
        return block(f"primary key changed from {old.primary_keys} to {new.primary_keys}; a controlled rebuild (resync) is required")
    old_cols = {c.name: c for c in old.columns}
    new_cols = {c.name: c for c in new.columns}

    for name in old_cols.keys() - new_cols.keys():
        entry = by_source.get(name)
        if name in key_columns or (entry and entry["selected"]):
            return block(f"column {name} was dropped or renamed in Oracle; explicit approval (resync) is required")
        diff.columns = [c for c in diff.columns if c["source_name"] != name]
        diff.notes.append(f"unselected column {name} dropped")

    for name in sorted(new_cols.keys() - old_cols.keys(), key=lambda n: new_cols[n].position):
        col = new_cols[name]
        entry = {"source_name": name, "selected": False, "target_name": naming.default_column_name(name),
                 "target_type": None, "since_version": next_version}
        reason = unsupported_reason(col)
        if reason:
            diff.notes.append(f"new column {name} not replicated: {reason}")
        elif explicit or evolution_mode != "safe_changes":
            entry["target_type"] = recommended_type(col)
            diff.notes.append(f"new column {name} left unselected (explicit projection)")
        elif not col.nullable:
            return block(f"NOT NULL column {name} added; existing rows need a backfill, resync required")
        else:
            entry |= {"selected": True, "target_type": recommended_type(col)}
            if any(c["selected"] and c["target_name"] == entry["target_name"] for c in diff.columns):
                return block(f"new column {name} collides with existing target column {entry['target_name']}")
            diff.add.append((entry["target_name"], entry["target_type"]))
        diff.columns.append(entry)

    for name in old_cols.keys() & new_cols.keys():
        before, after = old_cols[name], new_cols[name]
        if (before.data_type, before.precision, before.scale, before.nullable) == (after.data_type, after.precision, after.scale, after.nullable):
            continue
        if name in key_columns:
            return block(f"primary key column {name} changed type; a controlled rebuild (resync) is required")
        entry = by_source.get(name)
        if not entry or not entry["selected"]:
            if entry and unsupported_reason(after) is None:
                entry["target_type"] = recommended_type(after)
            continue
        current = entry["target_type"]
        if validate_target_type(after, current) is None:
            continue  # e.g. VARCHAR2 length or NUMBER precision still fits the chosen type
        is_default = current == recommended_type(before)
        widened = recommended_type(after) if unsupported_reason(after) is None else None
        same_type = before.data_type == after.data_type
        if same_type and is_default and widened and validate_target_type(before, widened) is None and evolution_mode == "safe_changes":
            entry["target_type"] = widened
            diff.modify.append((entry["target_name"], widened))
        else:
            return block(f"column {name} changed to an incompatible type; replication of this table is paused")
    return diff


def apply_schema_change(
    session: Session, ch, pipeline: Pipeline, change_type: str, new_schema: TableSchema, source_position: str | None,
) -> str | None:
    """Apply one tableChange. Returns a block reason if the table had to be blocked, else None."""
    mapping = session.scalar(select(TableMapping).where(
        TableMapping.pipeline_id == pipeline.id,
        TableMapping.source_schema == new_schema.schema_name,
        TableMapping.source_table == new_schema.table_name,
    ))
    if mapping is None or mapping.status in ("unsupported", "pending"):
        return None  # new tables are picked up by the reconciler's discovery
    advisory_lock(session, mapping.target_table)  # serialize DDL per destination table across workers
    session.refresh(mapping)
    if change_type == "DROP":
        mapping.status, mapping.status_reason = "source_dropped", "table dropped in Oracle; destination preserved"
        session.commit()
        return mapping.status_reason

    versions = session.scalars(select(SchemaVersion).where(SchemaVersion.table_mapping_id == mapping.id)).all()
    new_hash = new_schema.semantic_hash()
    if any(v.schema_hash == new_hash for v in versions):
        session.commit()
        return None  # replayed or unchanged schema
    current = next(v for v in versions if v.version == mapping.schema_version)
    diff = compare_schemas(
        TableSchema.from_dict(current.source_schema), new_schema, mapping.columns,
        [k["source_name"] for k in mapping.primary_keys], mapping.explicit_projection, mapping.schema_version + 1,
        pipeline.settings.get("schema_evolution", "safe_changes"),
    )
    if diff.block_reason:
        mapping.status, mapping.status_reason = "blocked", diff.block_reason
        session.commit()
        logger.warning("Schema change blocked %s: %s", mapping.target_table, diff.block_reason)
        return diff.block_reason

    layout = layout_for(ddl_database(), mapping.target_view, mapping.target_table, mapping.primary_keys, diff.columns)
    for name, type_text in diff.add:
        ch.command(ddl.add_column_sql(layout, name, type_text))
    for name, type_text in diff.modify:
        ch.command(ddl.modify_column_sql(layout, name, type_text))
    ch.command(ddl.create_view_sql(layout, ddl.owner_comment(pipeline.id)))

    mapping.columns = diff.columns
    mapping.schema_version += 1
    session.add(SchemaVersion(
        table_mapping_id=mapping.id, version=mapping.schema_version, source_schema=new_schema.to_dict(),
        mapped_schema=diff.columns, schema_hash=new_hash, source_position=source_position,
    ))
    session.commit()
    logger.info("Applied schema version %s to %s (add=%s modify=%s %s)", mapping.schema_version, mapping.target_table,
                diff.add, diff.modify, "; ".join(diff.notes))
    return None

