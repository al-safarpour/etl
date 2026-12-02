import pytest

from app.schema_management.type_mapping import (
    UnsupportedType, allowed_types, key_type, normalize_column, parse_ch_type, recommended_type, unsupported_reason,
    validate_target_type,
)


def col(raw_type, precision=None, scale=None, nullable=True, length=None, name="C"):
    return normalize_column(name, raw_type, precision, scale, length, nullable, 1)


@pytest.mark.parametrize("precision,expected", [(1, "Int8"), (2, "Int8"), (3, "Int16"), (4, "Int16"), (5, "Int32"),
                                                (9, "Int32"), (10, "Int64"), (18, "Int64"), (19, "Decimal(19,0)"),
                                                (38, "Decimal(38,0)")])
def test_integer_numbers(precision, expected):
    assert recommended_type(col("NUMBER", precision, 0, nullable=False)) == expected


def test_decimal_and_nullable():
    assert recommended_type(col("NUMBER", 12, 2)) == "Nullable(Decimal(12,2))"
    assert recommended_type(col("NUMBER", 12, 2, nullable=False)) == "Decimal(12,2)"


def test_negative_scale_and_scale_greater_than_precision():
    assert recommended_type(col("NUMBER", 5, -2, nullable=False)) == "Int32"  # up to 7 digits
    assert recommended_type(col("NUMBER", 17, -3, nullable=False)) == "Decimal(20,0)"
    assert recommended_type(col("NUMBER", 3, 5, nullable=False)) == "Decimal(5,5)"


def test_unbounded_number_integer_and_float():
    assert recommended_type(col("NUMBER")) == "Nullable(String)"
    assert recommended_type(col("NUMBER", None, 0, nullable=False)) == "Decimal(38,0)"  # INTEGER
    assert recommended_type(col("FLOAT", 126)) == "Nullable(String)"
    assert validate_target_type(col("FLOAT", 126), "Nullable(Float64)") is None


def test_temporal_types():
    assert recommended_type(col("DATE")) == "Nullable(DateTime64(0))"
    assert recommended_type(col("TIMESTAMP(3)", scale=3)) == "Nullable(DateTime64(3))"
    assert recommended_type(col("TIMESTAMP(9)", scale=9, nullable=False)) == "DateTime64(9)"
    tz = col("TIMESTAMP(6) WITH TIME ZONE", scale=6)
    assert tz.data_type == "TIMESTAMP WITH TIME ZONE" and tz.scale == 6
    assert recommended_type(tz) == "Nullable(String)"
    assert validate_target_type(tz, "Nullable(DateTime64(6))") is None
    assert validate_target_type(tz, "Nullable(DateTime64(3))") is not None
    assert recommended_type(col("INTERVAL DAY(2) TO SECOND(6)")) == "Nullable(String)"


def test_text_binary_float_types():
    assert recommended_type(col("VARCHAR2", length=100)) == "Nullable(String)"
    assert recommended_type(col("NCHAR", length=10)) == "Nullable(String)"
    assert recommended_type(col("RAW", length=16)) == "Nullable(String)"
    assert recommended_type(col("BINARY_FLOAT")) == "Nullable(Float32)"
    assert recommended_type(col("BINARY_DOUBLE")) == "Nullable(Float64)"


def test_unsupported_types_are_explicit():
    for t in ("CLOB", "NCLOB", "BLOB", "XMLTYPE", "LONG", "SDO_GEOMETRY"):
        assert unsupported_reason(col(t)) is not None
        with pytest.raises(UnsupportedType):
            recommended_type(col(t))
        assert allowed_types(col(t)) == []


def test_override_validation():
    salary = col("NUMBER", 12, 2)
    assert validate_target_type(salary, "Nullable(Decimal(18,2))") is None
    assert validate_target_type(salary, "Nullable(Decimal(12,1))") is not None  # loses scale
    assert validate_target_type(salary, "Nullable(Decimal(11,2))") is not None  # overflow
    assert validate_target_type(salary, "Decimal(18,2)") is not None  # nullability lost
    assert validate_target_type(salary, "Nullable(Float64)") is not None  # never via float
    assert validate_target_type(salary, "Nullable(String)") is None
    assert validate_target_type(col("NUMBER", 10, 0, nullable=False), "Int32") is not None
    assert validate_target_type(salary, "Nullable(String); DROP TABLE x") is not None


def test_allowed_types_all_validate_and_start_with_recommendation():
    for c in (col("NUMBER", 10, 0, nullable=False), col("NUMBER", 12, 2), col("TIMESTAMP(6)", scale=6), col("DATE")):
        allowed = allowed_types(c)
        assert allowed[0] == recommended_type(c)
        assert all(validate_target_type(c, t) is None for t in allowed)


def test_type_grammar():
    assert str(parse_ch_type("Nullable(Decimal(18, 2))")) == "Nullable(Decimal(18,2))"
    with pytest.raises(ValueError):
        parse_ch_type("Decimal(80,2)")
    with pytest.raises(ValueError):
        parse_ch_type("LowCardinality(String)")


def test_key_type_is_never_nullable():
    assert key_type(col("NUMBER", 10, 0, nullable=True)) == "Int64"


def test_debezium_and_dictionary_normalization_agree():
    dictionary = normalize_column("TS", "TIMESTAMP(6)", None, 6, 11, True, 4)
    debezium = normalize_column("TS", "TIMESTAMP(6)", None, None, 6, True, 4)
    assert (dictionary.data_type, dictionary.scale) == (debezium.data_type, debezium.scale)
    assert normalize_column("N", "NUMBER", 0, -127, None, True, 1).precision is None
