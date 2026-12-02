"""Deterministic naming for namespaces, connectors, Kafka topics and ClickHouse objects.

namespace       = <prefix>_<source name>_<db_name>, each token lowercase [a-z0-9] words joined by single '_'
connector       = oracle-<namespace>
data topic      = <namespace>.<SCHEMA>.<TABLE>            (Debezium default topic naming)
schema topic    = <namespace>
history topic   = <namespace>.schema-history
signal topic    = <namespace>.signal
ClickHouse view = <namespace>__<SCHEMA>__<suffix>
physical table  = <namespace>__<SCHEMA>__<suffix>__cdc

Oracle identifiers keep their case. Characters outside [A-Za-z0-9_] are encoded as _xHH_ in ClickHouse
names; Debezium replaces characters invalid for Kafka with '_'. Both encodings can collide, so every
derived name is checked for duplicates before use.
"""

import re

TOKEN_RE = re.compile(r"^[a-z0-9]+(_[a-z0-9]+)*$")
COLUMN_NAME_RE = re.compile(r"^[A-Za-z0-9_]{1,128}$")
SUFFIX_RE = re.compile(r"^[A-Za-z0-9]+(_[A-Za-z0-9]+)*$")
RESERVED_COLUMN_PREFIX = "_cdc_"
PHYSICAL_SUFFIX = "__cdc"
TOKEN_LIMITS = {"prefix": 30, "name": 40, "db_name": 40}
MAX_KAFKA_TOPIC = 249
MAX_CH_NAME = 200


def namespace_token(value: str, field: str) -> str:
    token = value.strip().lower()
    if not TOKEN_RE.match(token):
        raise ValueError(
            f"{field} '{value}' must contain only letters, digits and single underscores between words "
            "(no leading, trailing or double underscores)"
        )
    if len(token) > TOKEN_LIMITS[field]:
        raise ValueError(f"{field} '{value}' is longer than {TOKEN_LIMITS[field]} characters")
    return token


def build_namespace(prefix: str, source_name: str, db_name: str) -> str:
    return "_".join(
        (namespace_token(prefix, "prefix"), namespace_token(source_name, "name"), namespace_token(db_name, "db_name"))
    )


def connector_name(namespace: str) -> str:
    return f"oracle-{namespace}"


def _kafka_safe(identifier: str) -> str:
    return re.sub(r"[^A-Za-z0-9._-]", "_", identifier)


def data_topic(namespace: str, schema: str, table: str) -> str:
    return f"{namespace}.{_kafka_safe(schema)}.{_kafka_safe(table)}"


def history_topic(namespace: str) -> str:
    return f"{namespace}.schema-history"


def signal_topic(namespace: str) -> str:
    return f"{namespace}.signal"


def encode_identifier(identifier: str) -> str:
    return "".join(c if c.isascii() and (c.isalnum() or c == "_") else "".join(f"_x{b:02x}_" for b in c.encode()) for c in identifier)


def view_name(namespace: str, schema: str, suffix: str) -> str:
    return f"{namespace}__{encode_identifier(schema)}__{suffix}"


def physical_name(namespace: str, schema: str, suffix: str) -> str:
    return view_name(namespace, schema, suffix) + PHYSICAL_SUFFIX


def default_suffix(table: str) -> str:
    return encode_identifier(table)


def validate_suffix(suffix: str) -> str | None:
    if not SUFFIX_RE.match(suffix) or len(suffix) > 128:
        return f"target table name '{suffix}' must be letters/digits with single underscores between words"
    return None


def default_column_name(source_name: str) -> str:
    return encode_identifier(source_name)


def validate_column_name(name: str) -> str | None:
    if not COLUMN_NAME_RE.match(name):
        return f"target column name '{name}' must match [A-Za-z0-9_]{{1,128}}"
    if name.lower().startswith(RESERVED_COLUMN_PREFIX):
        return f"target column name '{name}' uses the reserved prefix '{RESERVED_COLUMN_PREFIX}'"
    return None


def escape_regex(identifier: str) -> str:
    """Escape an exact identifier for a Debezium (Java) regex filter."""
    return "".join(c if c.isalnum() or c == "_" else "\\" + c for c in identifier)


def table_filter(schema: str, table: str) -> str:
    return f"{escape_regex(schema)}\\.{escape_regex(table)}"


def column_filter(schema: str, table: str, column: str) -> str:
    # The optional leading component tolerates a database/PDB qualifier in the column identifier.
    return f"(?:[^.]+\\.)?{table_filter(schema, table)}\\.{escape_regex(column)}"


def length_problems(topic: str, view: str, physical: str) -> list[str]:
    problems = []
    if len(topic) > MAX_KAFKA_TOPIC:
        problems.append(f"Kafka topic '{topic[:60]}...' exceeds {MAX_KAFKA_TOPIC} characters")
    if len(physical) > MAX_CH_NAME:
        problems.append(f"ClickHouse name '{view[:60]}...' exceeds {MAX_CH_NAME - len(PHYSICAL_SUFFIX)} characters")
    return problems
