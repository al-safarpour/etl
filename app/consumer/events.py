"""Parse native Debezium schema-aware JSON events and turn them into ClickHouse rows."""

import json
import re
import uuid
from dataclasses import dataclass, field

from app.consumer.values import ConversionError, convert, decode, placeholder
from app.schema_management.ddl import TableLayout
from app.schema_management.projection import layout_for
from app.schema_management.type_mapping import CHType, TableSchema, normalize_column, parse_ch_type


class SchemaPending(Exception):
    """The event needs a schema version that has not been applied yet; retry later."""


class EventBlocked(Exception):
    """The event cannot be applied correctly; the table must stop until an operator intervenes."""


class ConversionFailed(EventBlocked):
    """A value does not fit the mapped type; may resolve once a pending schema change is applied."""


@dataclass
class ParsedEvent:
    topic: str
    partition: int
    offset: int
    op: str  # r, c, u, d, t
    source_schema: str | None
    source_table: str | None
    key: dict | None
    key_fields: dict[str, dict]
    before: dict | None
    after: dict | None
    fields: dict[str, dict]
    source_position: str | None
    ts_ms: int | None
    snapshot: str | None


@dataclass
class TableRoute:
    """Everything needed to write one source table, resolved from persisted metadata."""

    pipeline_id: uuid.UUID
    mapping_id: uuid.UUID
    topic: str
    status: str
    version: int
    layout: TableLayout
    source: TableSchema
    keys: list[tuple[str, CHType]]  # (source column, hidden key type)
    visible: list[tuple[str, CHType, int]]  # (source column, target type, since_version)
    batch_size: int = 10_000
    flush_interval: float = 1.0
    column_names: list[str] = field(default_factory=list)

    def __post_init__(self) -> None:
        self.column_names = [name for name, _ in self.layout.physical_columns()]


def _struct_fields(schema: dict, name: str) -> dict[str, dict]:
    for f in schema.get("fields", []):
        if f.get("field") == name:
            return {c["field"]: c for c in f.get("fields", [])}
    return {}


def parse_event(topic: str, partition: int, offset: int, key: bytes | None, value: bytes | None) -> ParsedEvent | None:
    """Returns None for Kafka tombstones (null values)."""
    if value is None:
        return None
    envelope = json.loads(value)
    schema, payload = envelope["schema"], envelope["payload"]
    key_env = json.loads(key) if key else None
    source = payload.get("source") or {}
    fields = _struct_fields(schema, "after") or _struct_fields(schema, "before")
    return ParsedEvent(
        topic=topic, partition=partition, offset=offset, op=payload["op"],
        source_schema=source.get("schema"), source_table=source.get("table"),
        key=key_env["payload"] if key_env else None,
        key_fields={f["field"]: f for f in key_env["schema"].get("fields", [])} if key_env else {},
        before=payload.get("before"), after=payload.get("after"), fields=fields,
        source_position=str(source["scn"]) if source.get("scn") is not None else None,
        ts_ms=source.get("ts_ms"), snapshot=str(source.get("snapshot")) if source.get("snapshot") is not None else None,
    )


def check_compatible(event: ParsedEvent, route: TableRoute) -> None:
    known = {c.name for c in route.source.columns}
    unknown = set(event.fields) - known
    if unknown:
        raise SchemaPending(f"event has columns {sorted(unknown)} not in schema version {route.version}")
    for source_name, _, since in route.visible:
        # Columns added by a later schema version legitimately lack values in older events.
        if source_name not in event.fields and since == 1:
            raise SchemaPending(f"event lacks selected column {source_name}; waiting for its schema change")


def _key_values(values: dict, value_fields: dict[str, dict], route: TableRoute) -> list:
    out = []
    for source_name, key_type in route.keys:
        if source_name not in values:
            raise EventBlocked(f"key column {source_name} missing from event")
        out.append(convert(decode(values[source_name], value_fields.get(source_name, {})), key_type))
    return out


def _delete_row(key_values: list, route: TableRoute, version: int) -> tuple:
    return (*key_values, *(placeholder(t) for _, t, _ in route.visible), version, 1)


def event_version(event: ParsedEvent) -> int:
    """Row version from Oracle, so it survives Kafka topics being deleted or offsets being reset:
    SCN in the high bits; the Kafka offset (low 32 bits) only orders changes that share an SCN."""
    if not event.source_position:
        raise EventBlocked("event has no Oracle SCN to version it")
    return (int(event.source_position) << 32) | (event.offset & 0xFFFFFFFF)


def build_rows(event: ParsedEvent, route: TableRoute) -> list[tuple]:
    """Rows to insert for one change event, versioned by event_version()."""
    try:
        version = event_version(event)
        if event.op == "t":
            raise EventBlocked("TRUNCATE requires a coordinated resync of this table")
        if event.op == "d":
            if event.key:
                keys = _key_values(event.key, event.key_fields, route)
            elif event.before:
                keys = _key_values(event.before, event.fields, route)
            else:
                raise EventBlocked("delete event without key or before image")
            return [_delete_row(keys, route, version)]
        if event.op not in ("r", "c", "u") or event.after is None:
            raise EventBlocked(f"unsupported operation '{event.op}'")
        check_compatible(event, route)
        keys = _key_values(event.after, event.fields, route)
        values = [convert(decode(event.after.get(src), event.fields.get(src, {})), t) for src, t, _ in route.visible]
        rows = []
        if event.op == "u" and event.before:
            old_keys = _key_values(event.before, event.fields, route)
            if old_keys != keys:  # primary key change expressed as one update: delete the old identity
                rows.append(_delete_row(old_keys, route, version))
        rows.append((*keys, *values, version, 0))
        return rows
    except ConversionError as exc:
        raise ConversionFailed(f"value conversion failed: {exc}") from exc


# ---------------------------------------------------------------- schema change topic

_QUOTED = re.compile(r'"((?:[^"]|"")*)"')


def parse_table_id(table_id: str) -> tuple[str, str]:
    parts = [p.replace('""', '"') for p in _QUOTED.findall(table_id)] or table_id.split(".")
    return parts[-2], parts[-1]


def parse_schema_change(value: bytes) -> list[tuple[str, TableSchema]]:
    """Return [(change type, table schema)] from a Debezium schema change event."""
    payload = json.loads(value)["payload"]
    changes = []
    for change in payload.get("tableChanges") or []:
        schema_name, table_name = parse_table_id(change["id"])
        table = change.get("table") or {}
        columns = [
            normalize_column(
                c["name"], c["typeName"],
                c.get("length") if c["typeName"].upper() == "NUMBER" else None,
                c.get("scale"), c.get("length"), bool(c.get("optional")), int(c["position"]),
            )
            for c in table.get("columns") or []
        ]
        changes.append((change["type"], TableSchema(schema_name, table_name, columns, list(table.get("primaryKeyColumnNames") or []))))
    return changes


def route_from_mapping(pipeline_id, mapping, database: str, source: TableSchema) -> TableRoute:
    layout = layout_for(database, mapping.target_view, mapping.target_table, mapping.primary_keys, mapping.columns)
    return TableRoute(
        pipeline_id=pipeline_id,
        mapping_id=mapping.id,
        topic=mapping.topic,
        status=mapping.status,
        version=mapping.schema_version,
        layout=layout,
        source=source,
        keys=[(k["source_name"], parse_ch_type(k["key_type"])) for k in mapping.primary_keys],
        visible=[(c["source_name"], parse_ch_type(c["target_type"]), c.get("since_version", 1)) for c in mapping.columns if c["selected"]],
    )
