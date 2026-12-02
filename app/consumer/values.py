"""Decode Debezium logical types from schema-aware JSON and convert them to ClickHouse values.

Numbers never pass through float unless the target type is a Float. Temporal values are kept as
integer epoch ticks so nanosecond precision survives; clickhouse-connect writes ints to DateTime64 as ticks.
Naive Oracle DATE/TIMESTAMP values are emitted by Debezium as epoch values of the wall-clock time,
i.e. they are interpreted as UTC. Zoned timestamps are converted to UTC instants for DateTime64 targets.
"""

import base64
import re
from datetime import UTC, datetime, timedelta
from decimal import Context, Decimal, InvalidOperation
from typing import Any, NamedTuple

from app.schema_management.type_mapping import CHType

UNAVAILABLE = "__debezium_unavailable_value"
_TICK_DIGITS = {"io.debezium.time.Timestamp": 3, "io.debezium.time.MicroTimestamp": 6, "io.debezium.time.NanoTimestamp": 9}
_INT_RANGES = {"Int8": 2**7, "Int16": 2**15, "Int32": 2**31, "Int64": 2**63}
# ClickHouse DateTime64 supports 1900-01-01 00:00:00 .. 2299-12-31 23:59:59.
_MIN_EPOCH, _MAX_EPOCH = -2208988800, 10413791999
_ZONED = re.compile(r"^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?(Z|[+-]\d\d:\d\d)$")
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
# Python's default context has 28 significant digits; Oracle NUMBER and ClickHouse Decimal need more.
_EXACT = Context(prec=100)


class ConversionError(ValueError):
    pass


class UnavailableValue(ConversionError):
    pass


class EpochTime(NamedTuple):
    ticks: int
    digits: int  # 3 = milliseconds, 6 = microseconds, 9 = nanoseconds


def _unscaled(encoded: str, scale: int) -> Decimal:
    return Decimal(int.from_bytes(base64.b64decode(encoded), "big", signed=True)).scaleb(-scale, _EXACT)


def decode(value: Any, field_schema: dict) -> Any:
    """Turn a JSON payload value into a Python value using its Kafka Connect field schema."""
    if value is None:
        return None
    if value == UNAVAILABLE:
        raise UnavailableValue("Debezium emitted an unavailable-value placeholder")
    name = field_schema.get("name")
    if name == "org.apache.kafka.connect.data.Decimal":
        return _unscaled(value, int(field_schema["parameters"]["scale"]))
    if name == "io.debezium.data.VariableScaleDecimal":
        return _unscaled(value["value"], int(value["scale"]))
    if name in _TICK_DIGITS:
        return EpochTime(int(value), _TICK_DIGITS[name])
    if field_schema.get("type") == "bytes":
        raw = base64.b64decode(value)
        if raw == UNAVAILABLE.encode():
            raise UnavailableValue("Debezium emitted an unavailable-value placeholder")
        return raw
    return value


def _to_decimal(value: Any) -> Decimal:
    if isinstance(value, Decimal):
        return value
    if isinstance(value, bool) or not isinstance(value, (int, str)):
        raise ConversionError(f"expected a numeric value, got {type(value).__name__}")
    try:
        result = Decimal(value)
    except InvalidOperation as exc:
        raise ConversionError(f"'{value}' is not a number") from exc
    if not result.is_finite():
        raise ConversionError(f"'{value}' is not a finite number")
    return result


def _zoned_to_ticks(text: str, digits: int) -> int:
    m = _ZONED.match(text)
    if not m:
        raise ConversionError(f"unrecognised zoned timestamp '{text}'")
    base, frac, zone = m.groups()
    seconds = int(datetime.fromisoformat(base + ("+00:00" if zone == "Z" else zone)).timestamp())
    nanos = int((frac or "").ljust(9, "0"))
    if nanos % 10 ** (9 - digits):
        raise ConversionError(f"'{text}' has more fractional digits than DateTime64({digits})")
    return seconds * 10**digits + nanos // 10 ** (9 - digits)


def _epoch_text(t: EpochTime) -> str:
    seconds, frac = divmod(t.ticks, 10**t.digits)
    stamp = (_EPOCH + timedelta(seconds=seconds)).strftime("%Y-%m-%d %H:%M:%S")
    return f"{stamp}.{frac:0{t.digits}d}"


def convert(value: Any, target: CHType) -> Any:
    """Convert a decoded value to the Python representation clickhouse-connect expects for `target`."""
    if value is None:
        if target.nullable:
            return None
        raise ConversionError(f"NULL value for non-nullable {target}")
    base = target.base
    if base in _INT_RANGES:
        number = _to_decimal(value) if not isinstance(value, int) else Decimal(value)
        if number != number.to_integral_value():
            raise ConversionError(f"{value} is not an integer")
        limit = _INT_RANGES[base]
        if not -limit <= int(number) < limit:
            raise ConversionError(f"{value} overflows {base}")
        return int(number)
    if base == "Decimal":
        number = _to_decimal(value)
        quantized = number.quantize(Decimal(1).scaleb(-target.scale), context=_EXACT)
        if quantized != number:
            raise ConversionError(f"{value} has more than {target.scale} decimal places")
        if abs(quantized) >= Decimal(10) ** (target.precision - target.scale):
            raise ConversionError(f"{value} overflows Decimal({target.precision},{target.scale})")
        return quantized
    if base in ("Float32", "Float64"):
        if isinstance(value, (EpochTime, bytes)):
            raise ConversionError(f"cannot store {type(value).__name__} in {base}")
        return float(value)
    if base == "String":
        if isinstance(value, Decimal):
            return format(value, "f")
        if isinstance(value, EpochTime):
            return _epoch_text(value)
        if isinstance(value, (bytes, str)):
            return value
        return str(value)
    if base == "DateTime64":
        digits = target.scale
        if isinstance(value, EpochTime):
            shift = digits - value.digits
            if shift >= 0:
                ticks = value.ticks * 10**shift
            elif value.ticks % 10**-shift:
                raise ConversionError(f"timestamp has more precision than DateTime64({digits})")
            else:
                ticks = value.ticks // 10**-shift
        elif isinstance(value, str):
            ticks = _zoned_to_ticks(value, digits)
        else:
            raise ConversionError(f"cannot store {type(value).__name__} in DateTime64")
        if not _MIN_EPOCH <= ticks // 10**digits <= _MAX_EPOCH:
            raise ConversionError("timestamp outside the ClickHouse DateTime64 range 1900-2299")
        return ticks
    raise ConversionError(f"unsupported target type {target}")


def placeholder(target: CHType) -> Any:
    """Typed filler for non-key columns of delete markers only (never visible through the view)."""
    if target.nullable:
        return None
    return {"Decimal": Decimal(0), "Float32": 0.0, "Float64": 0.0, "String": "", "DateTime64": 0}.get(target.base, 0)
