"""One incremental range, spelled for both engines that must agree on it.

A range reload on the Iceberg lake deletes ``[lo, hi]`` on a staging branch
with PyIceberg, and the publish gate then counts the same range on that branch
through StarRocks. The two must select exactly the same rows, or rows survive
the delete and are duplicated by the reload. The watermark itself was read by
StarRocks (``MAX(col)`` after the previous run) and is persisted as text, so
both predicates are built here from one typed value per bound instead of each
side parsing the string its own way.

A ``timestamptz`` watermark is text in StarRocks' *session* zone (UTC on this
lake, whatever the application zone is), so the caller passes that zone in.
If the engines still disagree, the stage-time check (rows kept on the branch
versus StarRocks' count of the range on the base snapshot) and the publish gate
refuse, and the serving table is never touched; the run fails and says why.
"""
from __future__ import annotations

import re
from datetime import date, datetime, timedelta, timezone, tzinfo
from decimal import Decimal, InvalidOperation
from typing import Any, Optional
from zoneinfo import ZoneInfo

_INT_RE = re.compile(r"^-?\d+$")
_NUM_RE = re.compile(r"^-?\d+(\.\d+)?$")
_OFFSET_RE = re.compile(r"^([+-])(\d{1,2}):(\d{2})$")


class RangeTypeError(ValueError):
    """A range bound does not fit the watermark column's type."""


def session_tz(zone: Optional[str]) -> tzinfo:
    """``@@time_zone`` as a tzinfo: a region name or a ``+07:00`` offset."""
    value = (zone or "UTC").strip()
    match = _OFFSET_RE.match(value)
    if match:
        sign = -1 if match.group(1) == "-" else 1
        return timezone(sign * timedelta(hours=int(match.group(2)), minutes=int(match.group(3))))
    try:
        return ZoneInfo(value)
    except Exception as exc:  # noqa: BLE001 — unknown names fail the range, loudly
        raise RangeTypeError(f"Không hiểu múi giờ phiên StarRocks {value!r}") from exc


def _type_name(field_type: Any) -> str:
    return type(field_type).__name__


def _timestamp(raw: str) -> datetime:
    try:
        return datetime.fromisoformat(raw.strip().replace(" ", "T", 1))
    except ValueError as exc:
        raise RangeTypeError(f"Mốc {raw!r} không phải thời điểm hợp lệ") from exc


def _date(raw: str) -> date:
    value = raw.strip()
    if len(value) > 10:
        moment = _timestamp(value)
        if moment.time() != datetime.min.time():
            raise RangeTypeError(f"Mốc {raw!r} có giờ nhưng cột là DATE")
        return moment.date()
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise RangeTypeError(f"Mốc {raw!r} không phải ngày hợp lệ") from exc


def _decimal(raw: str, scale: int | None) -> Decimal:
    if not _NUM_RE.match(raw.strip()):
        raise RangeTypeError(f"Mốc {raw!r} không phải số")
    try:
        value = Decimal(raw.strip())
        if scale is None:
            return value
        exact = value.quantize(Decimal(1).scaleb(-scale))
    except InvalidOperation as exc:
        raise RangeTypeError(f"Mốc {raw!r} không vừa kiểu số của cột") from exc
    if exact != value:
        raise RangeTypeError(f"Mốc {raw!r} có nhiều chữ số lẻ hơn cột (scale {scale})")
    return exact


def iceberg_literal(raw: str, field_type: Any, zone: Optional[str] = None) -> Any:
    """The bound as a value PyIceberg binds to the column's type.

    ``zone`` is StarRocks' session zone, in which a ``timestamptz`` bound was
    rendered when StarRocks read it.
    """
    from pyiceberg.utils.datetime import date_to_days, datetime_to_micros

    name = _type_name(field_type)
    if name in ("TimestampType", "TimestampNanoType"):
        moment = _timestamp(raw)
        if moment.tzinfo is not None:
            raise RangeTypeError(f"Mốc {raw!r} có múi giờ nhưng cột không có")
        return datetime_to_micros(moment)
    if name in ("TimestamptzType", "TimestamptzNanoType"):
        moment = _timestamp(raw)
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=session_tz(zone))
        return datetime_to_micros(moment)
    if name == "DateType":
        return date_to_days(_date(raw))
    if name in ("IntegerType", "LongType"):
        value = _decimal(raw, None)
        if value != value.to_integral_value():
            raise RangeTypeError(f"Mốc {raw!r} không phải số nguyên")
        return int(value)
    if name == "DecimalType":
        return _decimal(raw, int(field_type.scale))
    if name in ("FloatType", "DoubleType"):
        return float(_decimal(raw, None))
    if name == "StringType":
        return raw
    raise RangeTypeError(f"Không hỗ trợ cột watermark kiểu {field_type}")


def starrocks_literal(raw: str, field_type: Any) -> str:
    """The same bound as a StarRocks SQL literal of the column's type."""
    name = _type_name(field_type)
    if name in (
        "TimestampType", "TimestampNanoType", "TimestamptzType", "TimestamptzNanoType",
    ):
        moment = _timestamp(raw)
        return f"CAST('{moment.replace(tzinfo=None).isoformat(sep=' ')}' AS DATETIME)"
    if name == "DateType":
        return f"CAST('{_date(raw).isoformat()}' AS DATE)"
    if name in ("IntegerType", "LongType"):
        return str(iceberg_literal(raw, field_type))
    if name in ("DecimalType", "FloatType", "DoubleType"):
        return str(_decimal(raw, None))
    if name == "StringType":
        return "'" + raw.replace("\\", "\\\\").replace("'", "''") + "'"
    raise RangeTypeError(f"Không hỗ trợ cột watermark kiểu {field_type}")


def _bounds(s) -> list[tuple[str, str]]:
    """``[(operator, raw bound)]`` exactly as `_range_replace.range_predicate`."""
    lower_op = ">=" if s.lower_inclusive else ">"
    upper_op = "<=" if s.upper_inclusive else "<"
    if s.hi is None:
        return [(lower_op, s.lo)]
    if s.hi == s.lo and s.lower_inclusive and s.upper_inclusive:
        return [("=", s.lo)]
    return [(lower_op, s.lo), (upper_op, s.hi)]


class ScopeFilterError(RangeTypeError):
    """A table's source filter cannot be spelled as a delete filter exactly."""


def _scope_column(node, schema):
    from sqlglot import exp

    if not isinstance(node, exp.Column) or node.table:
        raise ScopeFilterError(f"Vế {node.sql()!r} của bộ lọc không phải tên cột")
    try:
        return schema.find_field(node.name, case_sensitive=False)
    except ValueError as exc:
        raise ScopeFilterError(f"Bảng đích không có cột {node.name!r} của bộ lọc") from exc


def _scope_raw(node) -> str:
    """The literal's text as the range bounds carry it: what the source compared."""
    from sqlglot import exp

    if isinstance(node, exp.Paren):
        return _scope_raw(node.this)
    if isinstance(node, exp.Neg) and isinstance(node.this, exp.Literal) and not node.this.is_string:
        return "-" + node.this.name
    if isinstance(node, exp.Literal):
        return node.name
    raise ScopeFilterError(f"Giá trị {node.sql()!r} của bộ lọc không phải hằng số")


_SCOPE_FLIP = {"GT": "LT", "GTE": "LTE", "LT": "GT", "LTE": "GTE", "EQ": "EQ", "NEQ": "NEQ"}
_SCOPE_NEGATE = {"GT": "LTE", "GTE": "LT", "LT": "GTE", "LTE": "GT", "EQ": "NEQ", "NEQ": "EQ"}
_SCOPE_SQL_OP = {"GT": ">", "GTE": ">=", "LT": "<", "LTE": "<=", "EQ": "=", "NEQ": "<>"}


def _scope_tree(where_sql: str):
    import sqlglot

    try:
        root = sqlglot.parse_one(f"SELECT 1 WHERE {where_sql}")
    except Exception as exc:  # noqa: BLE001 — sqlglot error tree varies
        raise ScopeFilterError(f"Bộ lọc không đọc được: {exc}") from exc
    where = root.args.get("where")
    if where is None or where.this is None:
        raise ScopeFilterError("Bộ lọc không phải một điều kiện")
    return where.this


def scope_filter_iceberg(where_sql: str, schema, zone: Optional[str] = None) -> Any:
    """PyIceberg expression true exactly where the SQL filter is TRUE.

    SQL keeps a row only when its WHERE is TRUE; a comparison on NULL is
    UNKNOWN, so ``REGION <> 'HN'`` does not read a NULL region and a delete
    must not remove it either. Every comparison is therefore guarded with
    ``NotNull`` and ``NOT`` is pushed down through a FALSE translation, so the
    expression is two-valued whatever evaluator applies it (PyIceberg rows,
    PyArrow, file pruning).
    """
    from pyiceberg.expressions import (
        And, EqualTo, GreaterThan, GreaterThanOrEqual, In, IsNull, LessThan,
        LessThanOrEqual, NotEqualTo, NotIn, NotNull, Or,
    )
    from sqlglot import exp

    leaf = {
        "GT": GreaterThan, "GTE": GreaterThanOrEqual, "LT": LessThan,
        "LTE": LessThanOrEqual, "EQ": EqualTo, "NEQ": NotEqualTo,
    }

    def compare(op: str, field, raw: str):
        value = iceberg_literal(raw, field.field_type, zone)
        return And(NotNull(field.name), leaf[op](field.name, value))

    def translate(node, truth: bool):
        if isinstance(node, exp.Paren):
            return translate(node.this, truth)
        if isinstance(node, exp.And):
            a, b = translate(node.this, truth), translate(node.expression, truth)
            return And(a, b) if truth else Or(a, b)
        if isinstance(node, exp.Not):
            return translate(node.this, not truth)
        kind = type(node).__name__.upper()
        if kind in _SCOPE_SQL_OP:
            left, right = node.this, node.expression
            if isinstance(left, exp.Column):
                field, raw, op = _scope_column(left, schema), _scope_raw(right), kind
            else:
                field, raw, op = _scope_column(right, schema), _scope_raw(left), _SCOPE_FLIP[kind]
            return compare(op if truth else _SCOPE_NEGATE[op], field, raw)
        if isinstance(node, exp.In):
            field = _scope_column(node.this, schema)
            values = {iceberg_literal(_scope_raw(v), field.field_type, zone) for v in node.expressions}
            if not values:
                raise ScopeFilterError("Bộ lọc IN không có giá trị")
            body = In(field.name, values) if truth else NotIn(field.name, values)
            return And(NotNull(field.name), body)
        if isinstance(node, exp.Between):
            field = _scope_column(node.this, schema)
            lo, hi = _scope_raw(node.args["low"]), _scope_raw(node.args["high"])
            if truth:
                return And(compare("GTE", field, lo), compare("LTE", field, hi))
            return Or(compare("LT", field, lo), compare("GT", field, hi))
        if isinstance(node, exp.Is) and isinstance(node.expression, exp.Null):
            field = _scope_column(node.this, schema)
            return IsNull(field.name) if truth else NotNull(field.name)
        raise ScopeFilterError(f"Không dịch được vế {node.sql()!r} của bộ lọc")

    return translate(_scope_tree(where_sql), True)


def scope_filter_starrocks(where_sql: str, schema) -> str:
    """The same filter as a StarRocks predicate over the target's columns."""
    from sqlglot import exp

    def lit(field, raw: str) -> str:
        return starrocks_literal(raw, field.field_type)

    def col(field) -> str:
        return f"`{field.name}`"

    def render(node) -> str:
        if isinstance(node, exp.Paren):
            return render(node.this)
        if isinstance(node, exp.And):
            return f"({render(node.this)}) AND ({render(node.expression)})"
        if isinstance(node, exp.Not):
            return f"NOT ({render(node.this)})"
        kind = type(node).__name__.upper()
        if kind in _SCOPE_SQL_OP:
            left, right = node.this, node.expression
            if isinstance(left, exp.Column):
                field, raw, op = _scope_column(left, schema), _scope_raw(right), kind
            else:
                field, raw, op = _scope_column(right, schema), _scope_raw(left), _SCOPE_FLIP[kind]
            return f"{col(field)} {_SCOPE_SQL_OP[op]} {lit(field, raw)}"
        if isinstance(node, exp.In):
            field = _scope_column(node.this, schema)
            items = ", ".join(lit(field, _scope_raw(v)) for v in node.expressions)
            return f"{col(field)} IN ({items})"
        if isinstance(node, exp.Between):
            field = _scope_column(node.this, schema)
            return (f"{col(field)} BETWEEN {lit(field, _scope_raw(node.args['low']))} "
                    f"AND {lit(field, _scope_raw(node.args['high']))}")
        if isinstance(node, exp.Is) and isinstance(node.expression, exp.Null):
            return f"{col(_scope_column(node.this, schema))} IS NULL"
        raise ScopeFilterError(f"Không dịch được vế {node.sql()!r} của bộ lọc")

    return render(_scope_tree(where_sql))


def _range_iceberg_filter(s, schema, zone: Optional[str] = None) -> Any:
    """PyIceberg filter for the slice's window or set, before its scope filter."""
    from pyiceberg.expressions import (
        AlwaysTrue, And, EqualTo, GreaterThan, GreaterThanOrEqual, In, LessThan, LessThanOrEqual,
    )

    # [OpenSpec 011] A source set replaces the whole table (snapshot) or an
    # explicit set of period values — MMYYYY does not sort as time.
    if getattr(s, "scope_all", False):
        return AlwaysTrue()
    field = schema.find_field(s.watermark_column, case_sensitive=False)
    if getattr(s, "scope_values", ()):
        values = {iceberg_literal(v, field.field_type, zone) for v in s.scope_values}
        return In(field.name, values) if len(values) > 1 else EqualTo(field.name, next(iter(values)))
    ops = {
        ">": GreaterThan, ">=": GreaterThanOrEqual, "<": LessThan,
        "<=": LessThanOrEqual, "=": EqualTo,
    }
    parts = [
        ops[op](field.name, iceberg_literal(raw, field.field_type, zone))
        for op, raw in _bounds(s)
    ]
    return parts[0] if len(parts) == 1 else And(*parts)


def _range_starrocks_predicate(s, schema) -> str:
    """StarRocks predicate of the slice's window or set, before its scope filter."""
    if getattr(s, "scope_all", False):
        return "1=1"
    field = schema.find_field(s.watermark_column, case_sensitive=False)
    column = f"`{field.name}`"
    if getattr(s, "scope_values", ()):
        return f"{column} IN (" + ", ".join(
            starrocks_literal(v, field.field_type) for v in s.scope_values
        ) + ")"
    return " AND ".join(
        f"{column} {op} {starrocks_literal(raw, field.field_type)}"
        for op, raw in _bounds(s)
    )


def iceberg_filter(s, schema, zone: Optional[str] = None) -> Any:
    """PyIceberg delete filter for the slice, bound to the table schema.

    A table read with a source filter reloads ``window AND filter``, so the
    delete covers that and no more: rows of the window that the filter left
    out (loaded earlier under another filter, or by another pipeline) stay.
    """
    from pyiceberg.expressions import And

    base = _range_iceberg_filter(s, schema, zone)
    scope = (getattr(s, "scope_filter", "") or "").strip()
    if not scope:
        return base
    return And(base, scope_filter_iceberg(scope, schema, zone))


def starrocks_predicate(s, schema) -> str:
    """StarRocks WHERE clause selecting the same rows as `iceberg_filter`."""
    base = _range_starrocks_predicate(s, schema)
    scope = (getattr(s, "scope_filter", "") or "").strip()
    if not scope:
        return base
    return f"({base}) AND ({scope_filter_starrocks(scope, schema)})"
