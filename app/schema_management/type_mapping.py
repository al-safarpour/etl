"""The single Oracle -> ClickHouse type mapping engine.

Used by discovery (UI recommendations), pipeline preview, DDL generation, schema evolution and
the consumer's value conversion, so there is exactly one set of type rules.
"""

import hashlib
import json
import re
from dataclasses import asdict, dataclass, field


@dataclass
class ColumnSchema:
    name: str
    data_type: str  # normalized Oracle base type, e.g. NUMBER, VARCHAR2, TIMESTAMP WITH TIME ZONE
    precision: int | None
    scale: int | None
    length: int | None
    nullable: bool
    position: int
    virtual: bool = False


@dataclass
class TableSchema:
    schema_name: str
    table_name: str
    columns: list[ColumnSchema]
    primary_keys: list[str] = field(default_factory=list)

    def column(self, name: str) -> ColumnSchema | None:
        return next((c for c in self.columns if c.name == name), None)

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict) -> "TableSchema":
        return cls(data["schema_name"], data["table_name"], [ColumnSchema(**c) for c in data["columns"]], list(data["primary_keys"]))

    def semantic_hash(self) -> str:
        """Hash of what matters for mapping; string lengths are deliberately excluded."""
        cols = sorted((c.name, c.data_type, c.precision, c.scale, c.nullable) for c in self.columns)
        return hashlib.sha256(json.dumps([cols, self.primary_keys]).encode()).hexdigest()


class UnsupportedType(ValueError):
    pass


_TYPE_SUFFIX = re.compile(r"\(\s*\d+\s*(?:,\s*-?\d+\s*)?\)")
TEXT_TYPES = {"VARCHAR2", "NVARCHAR2", "CHAR", "NCHAR", "VARCHAR"}
ZONED_TYPES = {"TIMESTAMP WITH TIME ZONE", "TIMESTAMP WITH LOCAL TIME ZONE"}
INTERVAL_TYPES = {"INTERVAL YEAR TO MONTH", "INTERVAL DAY TO SECOND"}
LOB_TYPES = {"CLOB", "NCLOB", "BLOB", "XMLTYPE", "BFILE", "LONG", "LONG RAW"}
INT_DIGITS = {"Int8": 2, "Int16": 4, "Int32": 9, "Int64": 18}  # max decimal digits each holds safely
MAX_DECIMAL_PRECISION = 76


def normalize_column(
    name: str, raw_type: str, precision: int | None, scale: int | None, length: int | None, nullable: bool, position: int,
    virtual: bool = False,
) -> ColumnSchema:
    """Normalize dictionary metadata and Debezium tableChanges columns to one representation."""
    raw_type = raw_type.upper().strip()
    data_type = " ".join(_TYPE_SUFFIX.sub("", raw_type).split())
    if data_type.startswith("TIMESTAMP") or data_type in INTERVAL_TYPES:
        # Fractional seconds precision is part of the type name, e.g. TIMESTAMP(6) WITH TIME ZONE.
        match = re.search(r"TIMESTAMP\((\d)\)|SECOND\((\d)\)", raw_type)
        frac = int(next(g for g in match.groups() if g)) if match else (scale if scale is not None else 6)
        return ColumnSchema(name, data_type, None, frac, None, nullable, position, virtual)
    if data_type == "NUMBER":
        if precision in (None, 0) and scale in (None, -127):
            precision, scale = None, None  # unbounded NUMBER
        elif precision in (None, 0):
            precision = 38  # NUMBER(*, s) / INTEGER
        return ColumnSchema(name, data_type, precision, scale if scale is not None else 0, None, nullable, position, virtual)
    if data_type in ("DATE", "BINARY_FLOAT", "BINARY_DOUBLE", "FLOAT"):
        return ColumnSchema(name, data_type, None, None, None, nullable, position, virtual)
    return ColumnSchema(name, data_type, None, None, length, nullable, position, virtual)


def oracle_type_label(col: ColumnSchema) -> str:
    if col.data_type == "NUMBER":
        return "NUMBER" if col.precision is None else f"NUMBER({col.precision},{col.scale})"
    if col.data_type.startswith("TIMESTAMP"):
        return col.data_type.replace("TIMESTAMP", f"TIMESTAMP({col.scale})", 1)
    if col.data_type in TEXT_TYPES or col.data_type == "RAW":
        return f"{col.data_type}({col.length})" if col.length else col.data_type
    return col.data_type


# ---------------------------------------------------------------- ClickHouse type grammar

@dataclass(frozen=True)
class CHType:
    base: str  # Int8..Int64, Float32, Float64, String, Decimal, DateTime64
    precision: int | None = None
    scale: int | None = None
    nullable: bool = False

    def __str__(self) -> str:
        if self.base == "Decimal":
            inner = f"Decimal({self.precision},{self.scale})"
        elif self.base == "DateTime64":
            inner = f"DateTime64({self.scale})"
        else:
            inner = self.base
        return f"Nullable({inner})" if self.nullable else inner


_INNER = re.compile(r"^(Int8|Int16|Int32|Int64|Float32|Float64|String|Decimal\((\d{1,2}),(\d{1,2})\)|DateTime64\((\d)\))$")


def parse_ch_type(text: str) -> CHType:
    """Parse the documented safe type grammar; anything else is rejected (never raw SQL)."""
    compact = text.replace(" ", "")
    nullable = compact.startswith("Nullable(") and compact.endswith(")")
    inner = compact[9:-1] if nullable else compact
    m = _INNER.match(inner)
    if not m:
        raise ValueError(f"unsupported ClickHouse type '{text}'")
    if m.group(2):
        p, s = int(m.group(2)), int(m.group(3))
        if not (1 <= p <= MAX_DECIMAL_PRECISION and 0 <= s <= p):
            raise ValueError(f"invalid Decimal precision/scale in '{text}'")
        return CHType("Decimal", p, s, nullable)
    if m.group(4):
        return CHType("DateTime64", None, int(m.group(4)), nullable)
    return CHType(inner, nullable=nullable)


# ---------------------------------------------------------------- recommendations and validation

def unsupported_reason(col: ColumnSchema) -> str | None:
    if col.virtual:
        return "virtual columns are not present in redo logs and cannot be captured"
    if col.data_type in LOB_TYPES:
        return f"{col.data_type} is not replicated: LogMiner streaming emits placeholders for LOB values without lob.enabled"
    if col.data_type == "NUMBER" or col.data_type in TEXT_TYPES | ZONED_TYPES | INTERVAL_TYPES:
        return None
    if col.data_type in ("FLOAT", "BINARY_FLOAT", "BINARY_DOUBLE", "DATE", "TIMESTAMP", "RAW"):
        return None
    return f"Oracle type {col.data_type} is not supported"


def _integer_digits(col: ColumnSchema) -> int | None:
    """Digits needed for NUMBER(p, s<=0); None if the column is not an integer NUMBER."""
    if col.data_type == "NUMBER" and col.precision is not None and col.scale <= 0:
        return col.precision - col.scale
    return None


def recommended_base(col: ColumnSchema) -> CHType:
    """Lossless default type, without nullability."""
    if reason := unsupported_reason(col):
        raise UnsupportedType(reason)
    dt = col.data_type
    if (digits := _integer_digits(col)) is not None:
        for name, max_digits in INT_DIGITS.items():
            if digits <= max_digits:
                return CHType(name)
        return CHType("Decimal", digits, 0) if digits <= MAX_DECIMAL_PRECISION else CHType("String")
    if dt == "NUMBER" and col.precision is not None:
        # Scale greater than precision (e.g. NUMBER(3,5)) needs precision = scale.
        return CHType("Decimal", max(col.precision, col.scale), col.scale)
    if dt == "BINARY_FLOAT":
        return CHType("Float32")
    if dt == "BINARY_DOUBLE":
        return CHType("Float64")
    if dt == "DATE":
        return CHType("DateTime64", None, 0)
    if dt == "TIMESTAMP":
        return CHType("DateTime64", None, col.scale)
    return CHType("String")  # unbounded NUMBER, FLOAT, text, zoned timestamps, intervals, RAW


def recommended_type(col: ColumnSchema) -> str:
    base = recommended_base(col)
    return str(CHType(base.base, base.precision, base.scale, col.nullable))


def validate_target_type(col: ColumnSchema, target: str) -> str | None:
    """Return an error message if `target` cannot hold every value of `col` correctly, else None."""
    try:
        ch = parse_ch_type(target)
        rec = recommended_base(col)
    except (ValueError, UnsupportedType) as exc:
        return str(exc)
    if col.nullable and not ch.nullable:
        return f"column {col.name} is nullable in Oracle; use Nullable({target})"
    if ch.base == "String":
        return None  # every supported value has an exact textual form
    dt = col.data_type
    if (digits := _integer_digits(col)) is not None:
        if ch.base in INT_DIGITS and INT_DIGITS[ch.base] >= digits:
            return None
        if ch.base == "Decimal" and ch.precision - ch.scale >= digits:
            return None
    elif dt == "NUMBER" and col.precision is not None:
        int_digits = max(col.precision - col.scale, 0)
        if ch.base == "Decimal" and ch.scale >= col.scale and ch.precision - ch.scale >= int_digits:
            return None
    elif dt == "FLOAT" and ch.base == "Float64":
        return None  # explicitly approximate; documented
    elif dt == "BINARY_FLOAT" and ch.base in ("Float32", "Float64"):
        return None
    elif dt == "BINARY_DOUBLE" and ch.base == "Float64":
        return None
    elif dt in {"DATE", "TIMESTAMP"} | ZONED_TYPES and ch.base == "DateTime64":
        if ch.scale >= (rec.scale if rec.base == "DateTime64" else col.scale):
            return None
    return f"{target} cannot represent Oracle {oracle_type_label(col)} without loss"


def allowed_types(col: ColumnSchema) -> list[str]:
    """Recommended type first, then other validated alternatives for the UI."""
    try:
        rec = recommended_base(col)
    except UnsupportedType:
        return []
    candidates = [rec, CHType("Int16"), CHType("Int32"), CHType("Int64")]
    if rec.base == "Decimal" or _integer_digits(col) is not None:
        p, s = (rec.precision, rec.scale) if rec.base == "Decimal" else (_integer_digits(col), 0)
        candidates += [CHType("Decimal", q, s) for q in sorted({p, 18, 38}) if p <= q and s <= q]
    candidates += [CHType("Float32"), CHType("Float64"), CHType("DateTime64", None, 3), CHType("DateTime64", None, 6),
                   CHType("DateTime64", None, 9), CHType("String")]
    result: list[str] = []
    for c in candidates:
        text = str(CHType(c.base, c.precision, c.scale, col.nullable))
        if text not in result and validate_target_type(col, text) is None:
            result.append(text)
    return result


def key_type(col: ColumnSchema) -> str:
    """Lossless, non-nullable type for hidden row-identity columns."""
    return str(recommended_base(col))
