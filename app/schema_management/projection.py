"""Table selection and column projection: turns Oracle metadata + client mappings into table plans.

Shared by pipeline preview, pipeline creation and dynamic discovery of new tables.
"""

from dataclasses import dataclass, field

from app.services import naming
from app.schema_management.ddl import TableLayout
from app.schema_management.type_mapping import (
    TableSchema, allowed_types, key_type, oracle_type_label, recommended_type, unsupported_reason, validate_target_type,
)


@dataclass
class TablePlan:
    schema: TableSchema
    target_suffix: str
    view: str
    table: str
    topic: str
    primary_keys: list[dict]  # [{"source_name", "key_type"}], ordered
    columns: list[dict]  # [{"source_name", "selected", "target_name", "target_type", "since_version"}]
    explicit_projection: bool
    supported: bool = True
    reason: str | None = None
    warnings: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)

    @property
    def qualified_name(self) -> str:
        return f"{self.schema.schema_name}.{self.schema.table_name}"


def _identity_problem(schema: TableSchema) -> str | None:
    if not schema.primary_keys:
        return "table has no primary key; a stable row identity is required for updates and deletes"
    if "," in schema.schema_name + schema.table_name:
        return "identifiers containing commas cannot be expressed in Debezium filter lists"
    for name in schema.primary_keys:
        col = schema.column(name)
        if col is None or unsupported_reason(col):
            return f"primary key column {name} has an unsupported type"
    return None


def build_table_plan(namespace: str, schema: TableSchema, mapping: dict | None, supplemental_logged: bool) -> TablePlan:
    mapping = mapping or {}
    suffix = mapping.get("target_table_name") or naming.default_suffix(schema.table_name)
    plan = TablePlan(
        schema=schema,
        target_suffix=suffix,
        view=naming.view_name(namespace, schema.schema_name, suffix),
        table=naming.physical_name(namespace, schema.schema_name, suffix),
        topic=naming.data_topic(namespace, schema.schema_name, schema.table_name),
        primary_keys=[],
        columns=[],
        explicit_projection=bool(mapping.get("columns")),
    )
    if problem := naming.validate_suffix(suffix):
        plan.errors.append(problem)
    plan.errors += naming.length_problems(plan.topic, plan.view, plan.table)
    if problem := _identity_problem(schema):
        plan.supported, plan.reason = False, problem
        return plan
    plan.primary_keys = [{"source_name": k, "key_type": key_type(schema.column(k))} for k in schema.primary_keys]

    requested = {}
    for entry in mapping.get("columns") or []:
        if entry["source_name"] in requested:
            plan.errors.append(f"duplicate column mapping for {entry['source_name']}")
        if schema.column(entry["source_name"]) is None:
            plan.errors.append(f"unknown column {entry['source_name']} in {plan.qualified_name}")
        requested[entry["source_name"]] = entry

    for col in sorted(schema.columns, key=lambda c: c.position):
        reason = unsupported_reason(col)
        entry = requested.get(col.name)
        if plan.explicit_projection:
            selected = bool(entry and entry.get("selected", True))
        else:
            selected = reason is None
        if reason and selected:
            plan.errors.append(f"column {col.name}: {reason}; deselect it")
        elif reason:
            plan.warnings.append(f"column {col.name} not replicated: {reason}")
        target_name = (entry or {}).get("target_name") or naming.default_column_name(col.name)
        target_type = (entry or {}).get("target_type") or (None if reason else recommended_type(col))
        if selected and not reason:
            if problem := naming.validate_column_name(target_name):
                plan.errors.append(problem)
            if problem := validate_target_type(col, target_type):
                plan.errors.append(f"column {col.name}: {problem}")
            elif col.data_type == "FLOAT" and target_type.replace("Nullable(", "").startswith("Float"):
                plan.warnings.append(f"column {col.name}: Float64 is an approximate representation of Oracle FLOAT")
        plan.columns.append({
            "source_name": col.name, "selected": selected, "target_name": target_name,
            "target_type": target_type, "since_version": 1,
        })

    visible = [c["target_name"] for c in plan.columns if c["selected"]]
    if not visible:
        plan.errors.append(f"{plan.qualified_name} needs at least one selected column")
    duplicates = sorted({n for n in visible if visible.count(n) > 1})
    if duplicates:
        plan.errors.append(f"duplicate target column names: {', '.join(duplicates)}")
    if not supplemental_logged:
        plan.warnings.append(
            f"{plan.qualified_name} has no ALL COLUMNS supplemental logging; run "
            f'ALTER TABLE "{schema.schema_name}"."{schema.table_name}" ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS'
        )
    return plan


def parse_qualified(name: str) -> tuple[str, str]:
    schema, sep, table = name.partition(".")
    if not sep or not schema or not table:
        raise ValueError(f"'{name}' must be a fully qualified SCHEMA.TABLE name")
    return schema, table


def resolve_selection(
    eligible_schemas: list[str], tables: list[TableSchema], selection: dict
) -> tuple[list[TableSchema], list[str]]:
    """Apply include/exclude semantics. Returns (selected tables, errors)."""
    errors: list[str] = []
    eligible = set(eligible_schemas)
    include_schemas = selection.get("include_schemas") or []
    for s in include_schemas:
        if s not in eligible:
            errors.append(f"schema {s} is not an eligible application schema")
    schemas = (set(include_schemas) & eligible) if include_schemas else eligible
    schemas -= set(selection.get("exclude_schemas") or [])
    by_name = {(t.schema_name, t.table_name): t for t in tables}

    include_tables = selection.get("include_tables") or []
    if include_tables:
        wanted = []
        for qualified in include_tables:
            try:
                key = parse_qualified(qualified)
            except ValueError as exc:
                errors.append(str(exc))
                continue
            if key[0] not in schemas:
                errors.append(f"table {qualified} is outside the selected schemas")
            elif key not in by_name:
                errors.append(f"table {qualified} is not an eligible application table")
            else:
                wanted.append(key)
    else:
        wanted = [k for k in by_name if k[0] in schemas]

    excluded = set()
    for qualified in selection.get("exclude_tables") or []:
        try:
            excluded.add(parse_qualified(qualified))
        except ValueError as exc:
            errors.append(str(exc))
    selected = [by_name[k] for k in sorted(set(wanted) - excluded)]

    for m in selection.get("table_mappings") or []:
        if (m["source_schema"], m["source_table"]) not in {(t.schema_name, t.table_name) for t in selected}:
            errors.append(f"mapping for {m['source_schema']}.{m['source_table']} is outside the selected tables")
    return selected, errors


def mark_case_collisions(plans: list[TablePlan]) -> None:
    """Debezium filters and topic names do not reliably distinguish identifiers differing only by case."""
    seen: dict[str, list[TablePlan]] = {}
    for p in plans:
        seen.setdefault(p.qualified_name.upper(), []).append(p)
    for group in seen.values():
        if len(group) > 1:
            for p in group:
                p.supported, p.reason = False, "another table differs from this one only by letter case"


def duplicate_name_conflicts(plans: list[TablePlan]) -> list[dict]:
    conflicts, seen = [], {}
    for p in plans:
        for kind, name in (("clickhouse_view", p.view), ("clickhouse_table", p.table), ("kafka_topic", p.topic)):
            other = seen.get(name)
            if other and other != p.qualified_name:
                conflicts.append({"kind": kind, "name": name, "reason": f"{p.qualified_name} and {other} map to the same name"})
            seen[name] = p.qualified_name
    return conflicts


def layout_for(database: str, view: str, table: str, primary_keys: list[dict], columns: list[dict]) -> TableLayout:
    return TableLayout(
        database=database,
        view=view,
        table=table,
        key_types=[k["key_type"] for k in primary_keys],
        visible=[(c["target_name"], c["target_type"]) for c in columns if c["selected"]],
    )


def column_view(schema: TableSchema, plan: TablePlan) -> list[dict]:
    """UI-ready column descriptions (all columns, selected or not)."""
    by_name = {c["source_name"]: c for c in plan.columns}
    pks = set(schema.primary_keys)
    result = []
    for col in sorted(schema.columns, key=lambda c: c.position):
        reason = unsupported_reason(col)
        mapped = by_name.get(col.name, {})
        result.append({
            "source_name": col.name,
            "oracle_type": oracle_type_label(col),
            "precision": col.precision,
            "scale": col.scale,
            "length": col.length,
            "nullable": col.nullable,
            "primary_key": col.name in pks,
            "position": col.position,
            "selected": mapped.get("selected", reason is None),
            "recommended_target_name": naming.default_column_name(col.name),
            "recommended_target_type": None if reason else recommended_type(col),
            "target_name": mapped.get("target_name"),
            "target_type": mapped.get("target_type"),
            "allowed_target_types": allowed_types(col),
            "supported": reason is None,
            "warning": reason,
        })
    return result
