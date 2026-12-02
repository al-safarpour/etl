"""The single, globally configured ClickHouse destination."""

import logging
from functools import lru_cache

import clickhouse_connect
from clickhouse_connect.driver.client import Client
from clickhouse_connect.driver.exceptions import ClickHouseError

from app.config import get_settings
from app.errors import ApiError, unavailable
from app.schema_management import ddl

logger = logging.getLogger(__name__)


def new_client(username: str | None = None, password: str | None = None) -> Client:
    """Client for the admin account, or for the given credentials."""
    s = get_settings()
    return clickhouse_connect.get_client(
        host=s.clickhouse_host, port=s.clickhouse_port, username=username or s.clickhouse_user,
        password=password if username else s.clickhouse_password.get_secret_value(),
        secure=s.clickhouse_secure,
        connect_timeout=10, send_receive_timeout=120,
    )


@lru_cache
def client() -> Client:
    """Process-wide client for the API (the consumer keeps its own)."""
    try:
        return new_client()
    except Exception as exc:  # connection errors surface as several exception types
        raise unavailable("ClickHouse", exc) from exc


def database() -> str:
    return get_settings().clickhouse_database


def objects_with_prefix(ch: Client, prefix: str) -> dict[str, dict]:
    """Tables and views in the destination database whose name starts with `prefix`."""
    try:
        rows = ch.query(
            "SELECT name, engine, comment FROM system.tables WHERE database = {db:String} AND startsWith(name, {p:String})",
            parameters={"db": database(), "p": prefix},
        ).result_rows
    except ClickHouseError as exc:
        raise unavailable("ClickHouse", exc) from exc
    return {name: {"engine": engine, "comment": comment} for name, engine, comment in rows}


def table_columns(ch: Client, table: str) -> dict[str, str]:
    rows = ch.query(
        "SELECT name, type FROM system.columns WHERE database = {db:String} AND table = {t:String}",
        parameters={"db": database(), "t": table},
    ).result_rows
    return {name: type_.replace(" ", "") for name, type_ in rows}


def cleanup_table(ch: Client, layout: ddl.TableLayout) -> bool:
    """Physically drop old versions and deleted rows if any remain (background merges skip a lone part)."""
    key = ddl.quote(ddl.key_column(0))
    leftover = ch.query(
        f"SELECT countIf({ddl.quote(ddl.DELETED_COLUMN)} = 1) + count() - uniqExact({key}) "
        f"FROM {ddl.quote(layout.database)}.{ddl.quote(layout.table)}"
    ).result_rows[0][0]
    if leftover:
        ch.command(ddl.cleanup_sql(layout))
    return bool(leftover)


def ensure_table(ch: Client, layout: ddl.TableLayout, pipeline_id: object) -> None:
    """Create the physical table and view, or verify that existing ones are owned and compatible."""
    comment = ddl.owner_comment(pipeline_id)
    existing = objects_with_prefix(ch, layout.view)
    for name, view in ((layout.table, False), (layout.view, True)):
        info = existing.get(name)
        if info is not None and info["comment"] != comment:
            raise ApiError(409, "Destination object exists but is not owned by this pipeline",
                           conflicts=[{"kind": "clickhouse_view" if view else "clickhouse_table", "name": name}])
    if layout.table not in existing:
        ch.command(ddl.create_table_sql(layout, comment))
        logger.info("Created ClickHouse table %s.%s", layout.database, layout.table)
    else:
        actual = table_columns(ch, layout.table)
        expected = {name: type_.replace(" ", "") for name, type_ in layout.physical_columns()}
        mismatched = sorted(n for n, t in expected.items() if actual.get(n) != t)
        if mismatched:
            raise ApiError(409, f"Existing table {layout.table} does not match the mapping (columns {mismatched}); resync required")
        ch.command(ddl.cleanup_settings_sql(layout))  # tables created before the cleanup settings existed
    ch.command(ddl.create_view_sql(layout, comment))
