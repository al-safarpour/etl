"""ClickHouse DDL generation. Only validated identifiers and types from the type grammar reach SQL."""

from dataclasses import dataclass

from app.schema_management.type_mapping import parse_ch_type

VERSION_COLUMN = "_cdc_version"
DELETED_COLUMN = "_cdc_deleted"
# Background merges keep only the newest version of each row and physically drop deleted rows,
# so the physical table holds just the latest Oracle state (the view's FINAL covers the time until a merge).
CLEANUP_SETTINGS = (
    "allow_experimental_replacing_merge_with_cleanup = 1, "
    "enable_replacing_merge_with_cleanup_for_min_age_to_force_merge = 1, "
    "min_age_to_force_merge_seconds = 60, min_age_to_force_merge_on_partition_only = 1"
)


def quote(identifier: str) -> str:
    return "`" + identifier.replace("\\", "\\\\").replace("`", "\\`") + "`"


def literal(text: str) -> str:
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


def key_column(index: int) -> str:
    return f"_cdc_key_{index + 1}"


def owner_comment(pipeline_id: object) -> str:
    return f"cdc-pipeline:{pipeline_id}"


@dataclass
class TableLayout:
    """Physical layout of one replicated table: hidden keys, visible columns, CDC metadata."""

    database: str
    view: str
    table: str
    key_types: list[str]  # ordered like the source primary key
    visible: list[tuple[str, str]]  # (target_name, target_type) for selected columns

    def physical_columns(self) -> list[tuple[str, str]]:
        keys = [(key_column(i), t) for i, t in enumerate(self.key_types)]
        return keys + self.visible + [(VERSION_COLUMN, "UInt128"), (DELETED_COLUMN, "UInt8")]


def _check_type(type_text: str) -> str:
    return str(parse_ch_type(type_text))  # raises ValueError for anything outside the grammar


def create_database_sql(database: str) -> str:
    return f"CREATE DATABASE IF NOT EXISTS {quote(database)}"


def create_table_sql(layout: TableLayout, comment: str) -> str:
    cols = ",\n    ".join(
        f"{quote(name)} {_check_type(t) if name not in (VERSION_COLUMN, DELETED_COLUMN) else t}"
        + (" DEFAULT 0" if name == DELETED_COLUMN else "")
        for name, t in layout.physical_columns()
    )
    order_by = ", ".join(quote(key_column(i)) for i in range(len(layout.key_types)))
    return (
        f"CREATE TABLE {quote(layout.database)}.{quote(layout.table)}\n(\n    {cols}\n)\n"
        f"ENGINE = ReplacingMergeTree({quote(VERSION_COLUMN)}, {quote(DELETED_COLUMN)})\n"
        f"ORDER BY ({order_by})\nSETTINGS {CLEANUP_SETTINGS}\nCOMMENT {literal(comment)}"
    )


def create_view_sql(layout: TableLayout, comment: str) -> str:
    select = ", ".join(quote(name) for name, _ in layout.visible)
    return (
        f"CREATE OR REPLACE VIEW {quote(layout.database)}.{quote(layout.view)} AS\n"
        f"SELECT {select}\nFROM {quote(layout.database)}.{quote(layout.table)} FINAL\n"
        f"WHERE {quote(DELETED_COLUMN)} = 0\nCOMMENT {literal(comment)}"
    )


def cleanup_settings_sql(layout: TableLayout) -> str:
    return f"ALTER TABLE {quote(layout.database)}.{quote(layout.table)} MODIFY SETTING {CLEANUP_SETTINGS}"


def cleanup_sql(layout: TableLayout) -> str:
    return f"OPTIMIZE TABLE {quote(layout.database)}.{quote(layout.table)} FINAL CLEANUP"


def add_column_sql(layout: TableLayout, name: str, type_text: str) -> str:
    return (
        f"ALTER TABLE {quote(layout.database)}.{quote(layout.table)} "
        f"ADD COLUMN IF NOT EXISTS {quote(name)} {_check_type(type_text)}"
    )


def modify_column_sql(layout: TableLayout, name: str, type_text: str) -> str:
    return f"ALTER TABLE {quote(layout.database)}.{quote(layout.table)} MODIFY COLUMN {quote(name)} {_check_type(type_text)}"


def drop_sql(database: str, name: str, view: bool = False) -> str:
    return f"DROP {'VIEW' if view else 'TABLE'} IF EXISTS {quote(database)}.{quote(name)} SYNC"
