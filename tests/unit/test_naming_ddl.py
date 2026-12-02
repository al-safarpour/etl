import pytest

from app.schema_management import ddl
from app.services import naming


def test_namespace_convention():
    assert naming.build_namespace("analytics", "customer_oracle", "ORCLPDB1") == "analytics_customer_oracle_orclpdb1"
    assert naming.connector_name("ns") == "oracle-ns"


@pytest.mark.parametrize("bad", ["", "a__b", "_a", "a_", "a-b", "a.b", "a b", "x" * 31])
def test_invalid_prefix_rejected(bad):
    with pytest.raises(ValueError):
        naming.build_namespace(bad, "src", "db")


def test_topic_and_destination_names():
    ns = "analytics_customer_oracle_orclpdb1"
    assert naming.data_topic(ns, "HR", "EMPLOYEES") == f"{ns}.HR.EMPLOYEES"
    assert naming.view_name(ns, "HR", "staff") == f"{ns}__HR__staff"
    assert naming.physical_name(ns, "HR", "EMPLOYEES") == f"{ns}__HR__EMPLOYEES__cdc"
    assert naming.history_topic(ns) == f"{ns}.schema-history"


def test_unsafe_identifier_encoding_and_kafka_sanitizing():
    assert naming.encode_identifier("ORDER$ITEMS") == "ORDER_x24_ITEMS"
    assert naming.data_topic("ns", "HR", "A$B") == "ns.HR.A_B"
    assert naming.validate_suffix("staff") is None
    assert naming.validate_suffix("staff__cdc") is not None
    assert naming.validate_column_name("_cdc_version") is not None
    assert naming.validate_column_name("first_name") is None


def test_debezium_filter_escaping():
    assert naming.table_filter("HR", "EMPLOYEES") == r"HR\.EMPLOYEES"
    assert naming.table_filter("HR", "A$B#C") == r"HR\.A\$B\#C"
    assert naming.column_filter("HR", "T", "C") == r"(?:[^.]+\.)?HR\.T\.C"


def test_identifier_quoting():
    assert ddl.quote("a`b") == "`a\\`b`"
    assert ddl.literal("it's") == "'it\\'s'"


def test_ddl_generation_with_hidden_keys():
    layout = ddl.TableLayout("replication", "ns__HR__staff", "ns__HR__staff__cdc", ["Int64", "Int16"],
                             [("first_name", "Nullable(String)"), ("salary_amount", "Nullable(Decimal(18,2))")])
    table = ddl.create_table_sql(layout, "cdc-pipeline:1")
    assert "`_cdc_key_1` Int64" in table and "`_cdc_key_2` Int16" in table
    assert "ReplacingMergeTree(`_cdc_version`, `_cdc_deleted`)" in table
    assert "ORDER BY (`_cdc_key_1`, `_cdc_key_2`)" in table
    assert "enable_replacing_merge_with_cleanup_for_min_age_to_force_merge = 1" in table
    view = ddl.create_view_sql(layout, "cdc-pipeline:1")
    assert "SELECT `first_name`, `salary_amount`" in view and "FINAL" in view and "`_cdc_deleted` = 0" in view
    with pytest.raises(ValueError):
        ddl.create_table_sql(ddl.TableLayout("d", "v", "t", ["Int64"], [("x", "String) ENGINE=Log --")]), "c")
