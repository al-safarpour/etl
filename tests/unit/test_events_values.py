import base64
import json
import uuid
from decimal import Decimal

import pytest

from app.consumer.events import (
    ConversionFailed, EventBlocked, SchemaPending, TableRoute, build_rows, parse_event, parse_schema_change, parse_table_id,
)
from app.consumer.values import EpochTime, UnavailableValue, convert, decode
from app.schema_management.ddl import TableLayout
from app.schema_management.type_mapping import TableSchema, normalize_column, parse_ch_type

ROW_FIELDS = [
    {"field": "ID", "type": "string", "optional": False},
    {"field": "NAME", "type": "string", "optional": True},
    {"field": "SALARY", "type": "string", "optional": True},
    {"field": "UPDATED_AT", "type": "int64", "optional": True, "name": "io.debezium.time.MicroTimestamp"},
]


def envelope(op, before=None, after=None, snapshot="false", fields=ROW_FIELDS):
    schema = {"type": "struct", "fields": [
        {"field": "before", "type": "struct", "optional": True, "fields": fields},
        {"field": "after", "type": "struct", "optional": True, "fields": fields},
        {"field": "source", "type": "struct", "fields": []},
        {"field": "op", "type": "string"},
    ]}
    payload = {"before": before, "after": after, "op": op, "ts_ms": 1,
               "source": {"schema": "HR", "table": "EMPLOYEES", "scn": "123", "snapshot": snapshot, "ts_ms": 1730000000000}}
    return json.dumps({"schema": schema, "payload": payload}).encode()


def key(id_value):
    return json.dumps({"schema": {"type": "struct", "fields": [{"field": "ID", "type": "string", "optional": False}]},
                       "payload": {"ID": id_value}}).encode()


def route(visible=None):
    source = TableSchema("HR", "EMPLOYEES", [
        normalize_column("ID", "NUMBER", 10, 0, None, False, 1),
        normalize_column("NAME", "VARCHAR2", None, None, 100, True, 2),
        normalize_column("SALARY", "NUMBER", 12, 2, None, True, 3),
        normalize_column("UPDATED_AT", "TIMESTAMP(6)", None, 6, None, True, 4),
    ], ["ID"])
    visible = visible or [("NAME", "Nullable(String)", 1), ("SALARY", "Nullable(Decimal(18,2))", 1)]
    layout = TableLayout("replication", "v", "t", ["Int64"], [(n.lower(), t) for n, t, _ in visible])
    return TableRoute(uuid.uuid4(), uuid.uuid4(), "topic", "active", 1, layout, source, [("ID", parse_ch_type("Int64"))],
                      [(n, parse_ch_type(t), since) for n, t, since in visible])


def V(offset):  # version of a test event: SCN 123 in the high bits, Kafka offset in the low 32 bits
    return (123 << 32) | offset


ALICE = {"ID": "1", "NAME": "Alice", "SALARY": "8000.00", "UPDATED_AT": 1730000000123456}


def test_snapshot_and_insert_parsing():
    for op in ("r", "c"):
        event = parse_event("topic", 0, 41, key("1"), envelope(op, after=ALICE, snapshot="true"))
        assert event.op == op and event.source_position == "123"
        assert build_rows(event, route()) == [(1, "Alice", Decimal("8000.00"), V(41), 0)]


def test_update_and_delete_parsing():
    update = parse_event("topic", 0, 5, key("1"), envelope("u", before=ALICE, after=ALICE | {"SALARY": "9000.50"}))
    assert build_rows(update, route()) == [(1, "Alice", Decimal("9000.50"), V(5), 0)]
    delete = parse_event("topic", 0, 6, key("1"), envelope("d", before=ALICE))
    assert build_rows(delete, route()) == [(1, None, None, V(6), 1)]


def test_tombstone_is_not_an_event():
    assert parse_event("topic", 0, 7, key("1"), None) is None


def test_primary_key_change_in_single_update_writes_delete_marker():
    event = parse_event("topic", 0, 9, key("30"), envelope("u", before=ALICE, after=ALICE | {"ID": "30"}))
    assert build_rows(event, route()) == [(1, None, None, V(9), 1), (30, "Alice", Decimal("8000.00"), V(9), 0)]


def test_deterministic_versions_on_replay():
    raw = envelope("u", before=ALICE, after=ALICE)
    first = build_rows(parse_event("topic", 0, 100, key("1"), raw), route())
    again = build_rows(parse_event("topic", 0, 100, key("1"), raw), route())
    assert first == again and first[0][-2] == V(100)


def test_unknown_column_waits_for_schema_change():
    fields = ROW_FIELDS + [{"field": "EMAIL", "type": "string", "optional": True}]
    event = parse_event("topic", 0, 1, key("1"), envelope("c", after=ALICE | {"EMAIL": "a@b"}, fields=fields))
    with pytest.raises(SchemaPending):
        build_rows(event, route())


def test_missing_original_column_waits_but_added_column_is_null():
    fields = [f for f in ROW_FIELDS if f["field"] != "SALARY"]
    event = parse_event("topic", 0, 1, key("1"), envelope("c", after={k: v for k, v in ALICE.items() if k != "SALARY"}, fields=fields))
    with pytest.raises(SchemaPending):
        build_rows(event, route())
    added_later = route([("NAME", "Nullable(String)", 1), ("SALARY", "Nullable(Decimal(18,2))", 2)])
    assert build_rows(event, added_later) == [(1, "Alice", None, V(1), 0)]


def test_truncate_and_overflow_block():
    with pytest.raises(EventBlocked):
        build_rows(parse_event("topic", 0, 1, None, envelope("t")), route())
    small = route([("SALARY", "Nullable(Decimal(5,2))", 1)])
    with pytest.raises(ConversionFailed):
        build_rows(parse_event("topic", 0, 1, key("1"), envelope("c", after=ALICE)), small)


def test_decimal_conversion_never_uses_float():
    assert convert("0.1", parse_ch_type("Decimal(10,2)")) == Decimal("0.10")
    assert convert("123456789012345678901234567890.12", parse_ch_type("Decimal(38,2)")) == Decimal("123456789012345678901234567890.12")
    with pytest.raises(ValueError):
        convert("1.234", parse_ch_type("Decimal(10,2)"))
    with pytest.raises(ValueError):
        convert("128", parse_ch_type("Int8"))
    with pytest.raises(ValueError):
        convert(None, parse_ch_type("Int64"))
    unscaled = base64.b64encode((-12345).to_bytes(2, "big", signed=True)).decode()
    assert decode(unscaled, {"name": "org.apache.kafka.connect.data.Decimal", "parameters": {"scale": "2"}}) == Decimal("-123.45")
    assert decode({"scale": 3, "value": base64.b64encode(b"\x01").decode()}, {"name": "io.debezium.data.VariableScaleDecimal"}) == Decimal("0.001")


def test_temporal_conversion_preserves_precision():
    nanos = decode(1730000000123456789, {"name": "io.debezium.time.NanoTimestamp", "type": "int64"})
    assert nanos == EpochTime(1730000000123456789, 9)
    assert convert(nanos, parse_ch_type("DateTime64(9)")) == 1730000000123456789
    with pytest.raises(ValueError):
        convert(nanos, parse_ch_type("DateTime64(6)"))
    millis = decode(1730000000123, {"name": "io.debezium.time.Timestamp", "type": "int64"})
    assert convert(millis, parse_ch_type("DateTime64(6)")) == 1730000000123000
    assert convert(millis, parse_ch_type("String")) == "2024-10-27 03:33:20.123"
    assert convert("2024-03-01T10:15:30.123+02:00", parse_ch_type("DateTime64(3)")) == 1709280930123
    with pytest.raises(ValueError):
        convert(EpochTime(-2208988801000, 3), parse_ch_type("DateTime64(3)"))  # before 1900


def test_binary_and_unavailable_values():
    raw = decode(base64.b64encode(b"\x00\xff").decode(), {"type": "bytes"})
    assert raw == b"\x00\xff" and convert(raw, parse_ch_type("Nullable(String)")) == b"\x00\xff"
    with pytest.raises(UnavailableValue):
        decode("__debezium_unavailable_value", {"type": "string"})


def test_schema_change_event_parsing():
    value = json.dumps({"payload": {"source": {"scn": "9"}, "tableChanges": [{
        "type": "ALTER", "id": '"ORCLPDB1"."HR"."EMPLOYEES"',
        "table": {"primaryKeyColumnNames": ["ID"], "columns": [
            {"name": "ID", "typeName": "NUMBER", "length": 10, "scale": 0, "position": 1, "optional": False},
            {"name": "TS", "typeName": "TIMESTAMP(6)", "length": 6, "scale": None, "position": 2, "optional": True},
        ]}}]}}).encode()
    [(change, schema)] = parse_schema_change(value)
    assert change == "ALTER" and (schema.schema_name, schema.table_name) == ("HR", "EMPLOYEES")
    assert schema.column("ID").precision == 10 and schema.column("TS").scale == 6
    assert parse_table_id('"PDB"."A.B"."T""Q"') == ("A.B", 'T"Q')


def test_version_comes_from_oracle_scn_not_kafka_offset():
    newer_scn_small_offset = parse_event("topic", 0, 3, key("1"), envelope("u", before=ALICE, after=ALICE))
    newer_scn_small_offset.source_position = "2400000"
    older_scn_big_offset = parse_event("topic", 0, 900000, key("1"), envelope("u", before=ALICE, after=ALICE))
    older_scn_big_offset.source_position = "2300000"
    # e.g. after the Kafka topic was recreated: offsets restarted, but the newer Oracle change still wins
    assert build_rows(newer_scn_small_offset, route())[0][-2] > build_rows(older_scn_big_offset, route())[0][-2]
    no_scn = parse_event("topic", 0, 1, key("1"), envelope("c", after=ALICE))
    no_scn.source_position = None
    with pytest.raises(EventBlocked):
        build_rows(no_scn, route())
