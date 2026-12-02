"""Kafka Connect REST client and Debezium Oracle connector configuration."""

import json
import logging
import os
import time
import urllib.error
import urllib.parse
import urllib.request

from app.config import get_settings
from app.errors import unavailable
from app.models import Pipeline, Source
from app.services import naming

logger = logging.getLogger(__name__)

CONNECTOR_CLASS = "io.debezium.connector.oracle.OracleConnector"


class ConnectError(Exception):
    def __init__(self, status: int, message: str) -> None:
        super().__init__(f"Kafka Connect HTTP {status}: {message}")
        self.status = status


def _request(method: str, path: str, body: dict | None = None, retries: int = 3) -> dict | list | None:
    """JSON request with bounded retries for transient failures (connection errors, 409 rebalance, 5xx)."""
    url = get_settings().kafka_connect_url.rstrip("/") + path
    data = json.dumps(body).encode() if body is not None else None
    for attempt in range(retries + 1):
        req = urllib.request.Request(url, data=data, method=method, headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                raw = resp.read()
                return json.loads(raw) if raw else None
        except urllib.error.HTTPError as exc:
            message = exc.read().decode(errors="replace")[:500]
            transient = exc.code == 409 or exc.code >= 500  # 409: worker rebalance in progress
            if not transient or attempt == retries:
                raise ConnectError(exc.code, message) from exc
        except (urllib.error.URLError, TimeoutError, ConnectionError) as exc:
            if attempt == retries:
                raise unavailable("Kafka Connect", exc) from exc
        time.sleep(min(2**attempt, 10))
    raise AssertionError("unreachable")


def _path(name: str, suffix: str = "") -> str:
    return f"/connectors/{urllib.parse.quote(name, safe='')}{suffix}"


def list_connectors() -> list[str]:
    return _request("GET", "/connectors") or []


def get_status(name: str) -> dict | None:
    try:
        return _request("GET", _path(name, "/status"))
    except ConnectError as exc:
        if exc.status == 404:
            return None
        raise


def get_offsets(name: str) -> list[dict]:
    try:
        return (_request("GET", _path(name, "/offsets")) or {}).get("offsets", [])
    except ConnectError as exc:
        if exc.status == 404:
            return []
        raise


def put_config(name: str, config: dict[str, str]) -> None:
    """Create or update (idempotent)."""
    _request("PUT", _path(name, "/config"), config)


def validate(config: dict[str, str]) -> list[str]:
    result = _request("PUT", f"/connector-plugins/{CONNECTOR_CLASS}/config/validate", config) or {}
    errors = []
    for item in result.get("configs", []):
        for err in item.get("value", {}).get("errors", []):
            errors.append(f"{item['value']['name']}: {err}")
    return errors


def pause(name: str) -> None:
    _request("PUT", _path(name, "/pause"))


def resume(name: str) -> None:
    _request("PUT", _path(name, "/resume"))


def restart(name: str) -> None:
    _request("POST", _path(name, "/restart?includeTasks=true&onlyFailed=false"))


def delete(name: str) -> None:
    try:
        _request("DELETE", _path(name))
    except ConnectError as exc:
        if exc.status != 404:
            raise


# ---------------------------------------------------------------- secrets and configuration

def secret_dir(connector: str) -> str:
    return os.path.join(get_settings().connect_secrets_dir, connector)


def write_secret(connector: str, password: str) -> None:
    """Write the Oracle password for Kafka Connect's DirectoryConfigProvider (never in connector config)."""
    path = secret_dir(connector)
    os.makedirs(path, mode=0o700, exist_ok=True)
    target = os.path.join(path, "password")
    tmp = target + ".tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as fh:
        fh.write(password)
    os.replace(tmp, target)


def remove_secret(connector: str) -> None:
    target = os.path.join(secret_dir(connector), "password")
    if os.path.exists(target):
        os.remove(target)


def build_config(pipeline: Pipeline, source: Source, tables: list) -> dict[str, str]:
    """Connector config for the pipeline's active tables. `tables` are TableMapping rows."""
    settings = get_settings()
    info = source.connection_info
    ns = pipeline.namespace
    excluded_columns = [
        naming.column_filter(t.source_schema, t.source_table, c["source_name"])
        for t in tables
        for c in t.columns
        if not c["selected"] and c["source_name"] not in {k["source_name"] for k in t.primary_keys}
    ]
    config = {
        "name": pipeline.connector_name,
        "connector.class": CONNECTOR_CLASS,
        "tasks.max": "1",
        "database.hostname": source.host,
        "database.port": str(source.port),
        "database.user": source.username,
        "database.password": f"${{dir:{secret_dir(pipeline.connector_name)}:password}}",
        "database.dbname": info["root_service"],
        "database.connection.adapter": "logminer",
        # online_catalog (the default) cannot track DDL; hybrid follows schema changes during streaming.
        "log.mining.strategy": "hybrid",
        "topic.prefix": ns,
        "table.include.list": ",".join(naming.table_filter(t.source_schema, t.source_table) for t in tables),
        "snapshot.mode": pipeline.settings.get("snapshot_mode", "initial"),
        "include.schema.changes": "true",
        "decimal.handling.mode": "string",
        "time.precision.mode": "adaptive",
        "interval.handling.mode": "string",
        "binary.handling.mode": "bytes",
        "lob.enabled": "false",
        "tombstones.on.delete": "true",
        # Deliver truncates so the consumer can block the table instead of silently diverging.
        "skipped.operations": "none",
        "schema.history.internal.kafka.bootstrap.servers": settings.kafka_bootstrap_servers,
        "schema.history.internal.kafka.topic": naming.history_topic(ns),
        "signal.enabled.channels": "kafka",
        "signal.kafka.topic": naming.signal_topic(ns),
        "signal.kafka.bootstrap.servers": settings.kafka_bootstrap_servers,
        "signal.kafka.groupId": f"{pipeline.connector_name}-signal",
        "key.converter": "org.apache.kafka.connect.json.JsonConverter",
        "key.converter.schemas.enable": "true",
        "value.converter": "org.apache.kafka.connect.json.JsonConverter",
        "value.converter.schemas.enable": "true",
    }
    if info.get("mode") == "pdb":
        config["database.pdb.name"] = info["pdb_name"]
    if excluded_columns:
        config["column.exclude.list"] = ",".join(excluded_columns)
    return config


def snapshot_collection(source: Source, schema: str, table: str) -> str:
    """Data-collection identifier for execute-snapshot signals: <database>.<schema>.<table>."""
    info = source.connection_info
    database = info.get("pdb_name") or info.get("dbname") or source.db_name
    return f"{database}.{schema}.{table}"
