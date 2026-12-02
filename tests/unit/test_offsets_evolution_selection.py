from app.consumer.offsets import OffsetTracker
from app.schema_management.evolution import compare_schemas
from app.schema_management.projection import (
    build_table_plan, duplicate_name_conflicts, mark_case_collisions, resolve_selection,
)
from app.schema_management.type_mapping import TableSchema, normalize_column

TP = ("topic", 0)


def test_commit_only_contiguous_offsets():
    t = OffsetTracker()
    t.seen(TP, 10, pending=True)
    t.seen(TP, 11, pending=False)  # tombstone after a pending delete
    t.seen(TP, 12, pending=True)
    assert t.position(TP) == 10
    t.done(TP, [12])
    assert t.position(TP) == 10  # 10 not written yet: never commit past it
    t.done(TP, [10])
    assert t.to_commit() == {TP: 13}
    t.committed({TP: 13})
    assert t.to_commit() == {}


def test_rewind_discards_later_offsets():
    t = OffsetTracker()
    for o in (5, 6, 7):
        t.seen(TP, o, pending=True)
    t.rewind(TP, 6)
    assert t.position(TP) == 5
    t.done(TP, [5])
    assert t.position(TP) == 6


def schema(*cols, pk=("ID",)):
    return TableSchema("HR", "EMP", list(cols), list(pk))


ID = normalize_column("ID", "NUMBER", 10, 0, None, False, 1)
NAME = normalize_column("NAME", "VARCHAR2", None, None, 100, True, 2)
SAL = normalize_column("SALARY", "NUMBER", 10, 2, None, True, 3)
COLUMNS = [
    {"source_name": "ID", "selected": True, "target_name": "ID", "target_type": "Int64", "since_version": 1},
    {"source_name": "NAME", "selected": True, "target_name": "NAME", "target_type": "Nullable(String)", "since_version": 1},
    {"source_name": "SALARY", "selected": True, "target_name": "SALARY", "target_type": "Nullable(Decimal(10,2))", "since_version": 1},
]


def test_add_nullable_column_default_vs_explicit_projection():
    email = normalize_column("EMAIL", "VARCHAR2", None, None, 200, True, 4)
    diff = compare_schemas(schema(ID, NAME, SAL), schema(ID, NAME, SAL, email), COLUMNS, ["ID"], False, 2)
    assert diff.block_reason is None and diff.add == [("EMAIL", "Nullable(String)")]
    assert diff.columns[-1]["since_version"] == 2
    explicit = compare_schemas(schema(ID, NAME, SAL), schema(ID, NAME, SAL, email), COLUMNS, ["ID"], True, 2)
    assert explicit.add == [] and explicit.columns[-1]["selected"] is False


def test_safe_and_unsafe_changes():
    longer_name = normalize_column("NAME", "VARCHAR2", None, None, 400, True, 2)
    assert compare_schemas(schema(ID, NAME, SAL), schema(ID, longer_name, SAL), COLUMNS, ["ID"], False, 2).modify == []
    wider = normalize_column("SALARY", "NUMBER", 14, 2, None, True, 3)
    diff = compare_schemas(schema(ID, NAME, SAL), schema(ID, NAME, wider), COLUMNS, ["ID"], False, 2)
    assert diff.modify == [("SALARY", "Nullable(Decimal(14,2))")]
    narrower_scale = normalize_column("SALARY", "VARCHAR2", None, None, 10, True, 3)
    assert compare_schemas(schema(ID, NAME, SAL), schema(ID, NAME, narrower_scale), COLUMNS, ["ID"], False, 2).block_reason
    assert compare_schemas(schema(ID, NAME, SAL), schema(ID, NAME), COLUMNS, ["ID"], False, 2).block_reason  # drop
    assert compare_schemas(schema(ID, NAME, SAL), schema(ID, NAME, SAL, pk=("NAME",)), COLUMNS, ["ID"], False, 2).block_reason
    not_null = normalize_column("FLAG", "NUMBER", 1, 0, None, False, 4)
    assert compare_schemas(schema(ID, NAME, SAL), schema(ID, NAME, SAL, not_null), COLUMNS, ["ID"], False, 2).block_reason


def tables():
    return [
        TableSchema("HR", "EMP", [ID, NAME], ["ID"]),
        TableSchema("HR", "DEPT", [ID], ["ID"]),
        TableSchema("SALES", "ORDERS", [ID], ["ID"]),
    ]


def names(selected):
    return sorted(f"{t.schema_name}.{t.table_name}" for t in selected)


def test_selection_semantics():
    eligible = ["HR", "SALES"]
    assert names(resolve_selection(eligible, tables(), {})[0]) == ["HR.DEPT", "HR.EMP", "SALES.ORDERS"]
    assert names(resolve_selection(eligible, tables(), {"include_schemas": ["HR"]})[0]) == ["HR.DEPT", "HR.EMP"]
    assert names(resolve_selection(eligible, tables(), {"include_tables": ["SALES.ORDERS"]})[0]) == ["SALES.ORDERS"]
    assert names(resolve_selection(eligible, tables(), {"exclude_tables": ["HR.EMP"]})[0]) == ["HR.DEPT", "SALES.ORDERS"]
    _, errors = resolve_selection(eligible, tables(), {"include_schemas": ["HR"], "include_tables": ["SALES.ORDERS"]})
    assert errors  # conflicting filters are reported
    _, errors = resolve_selection(eligible, tables(), {"include_schemas": ["SYS"]})
    assert errors  # native schemas can never be selected


def test_projection_hidden_key_and_renames():
    t = TableSchema("HR", "EMP", [ID, NAME, SAL], ["ID"])
    mapping = {"target_table_name": "staff", "columns": [
        {"source_name": "NAME", "selected": True, "target_name": "first_name"},
        {"source_name": "SALARY", "selected": True, "target_type": "Nullable(Decimal(18,2))"},
    ]}
    plan = build_table_plan("ns", t, mapping, True)
    assert plan.errors == [] and plan.view == "ns__HR__staff" and plan.topic == "ns.HR.EMP"
    assert plan.primary_keys == [{"source_name": "ID", "key_type": "Int64"}]
    assert [c["source_name"] for c in plan.columns if c["selected"]] == ["NAME", "SALARY"]  # ID omitted -> not visible
    bad = build_table_plan("ns", t, {"columns": [{"source_name": "NAME", "target_name": "x"},
                                                 {"source_name": "SALARY", "target_name": "x"}]}, True)
    assert any("duplicate" in e for e in bad.errors)


def test_name_collisions_are_detected():
    a = build_table_plan("ns", TableSchema("HR", "A", [ID], ["ID"]), {"target_table_name": "same"}, True)
    b = build_table_plan("ns", TableSchema("HR", "B", [ID], ["ID"]), {"target_table_name": "same"}, True)
    assert {c["kind"] for c in duplicate_name_conflicts([a, b])} == {"clickhouse_view", "clickhouse_table"}
    upper = build_table_plan("ns", TableSchema("HR", "T", [ID], ["ID"]), None, True)
    lower = build_table_plan("ns", TableSchema("HR", "t", [ID], ["ID"]), None, True)
    mark_case_collisions([upper, lower])
    assert not upper.supported and not lower.supported


def test_table_without_primary_key_is_unsupported():
    plan = build_table_plan("ns", TableSchema("HR", "LOG", [NAME], []), None, True)
    assert not plan.supported and "primary key" in plan.reason
