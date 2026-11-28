"""Validation for optional, persistent source-row filters.

The incremental watermark owns the time/cursor boundary. ``where_filter`` is
only a stable business-subset predicate (tenant, region, status, product,
etc.) and is combined with the watermark using ``AND`` by codegen.

Keep the accepted grammar intentionally small. Besides reducing accidental
source load, this prevents subqueries, functions, comments and stacked SQL
from reaching an operational database through the JDBC source query.
"""
from __future__ import annotations

from collections.abc import Collection

from app.core.exceptions import ValidationException

_ALLOWED_NODE_NAMES = {
    "And",
    "Between",
    "Boolean",
    "Column",
    "EQ",
    "GT",
    "GTE",
    "Identifier",
    "In",
    "Is",
    "LT",
    "LTE",
    "Literal",
    "NEQ",
    "Neg",
    "Not",
    "Null",
    "Paren",
}
_MAX_CONDITIONS = 8


def _norm(value: str | None) -> str:
    return (value or "").strip().casefold()


def validate_source_filter(
    expression: str | None,
    *,
    watermark_column: str | None = None,
    allowed_columns: Collection[str] | None = None,
) -> None:
    """Validate a simple column/operator/value predicate.

    Multiple conditions may be joined with ``AND``. ``OR``, functions,
    subqueries and arbitrary SQL are deliberately rejected. The watermark
    column is also rejected: its range belongs to the dedicated incremental
    controls and duplicating it here can freeze or skip the cursor.
    """
    raw = (expression or "").strip()
    if not raw:
        return
    if ";" in raw or "--" in raw or "/*" in raw or "*/" in raw:
        raise ValidationException(
            "Bộ lọc nguồn không được chứa dấu ';' hoặc comment SQL."
        )

    try:
        import sqlglot
        from sqlglot import exp
    except ImportError as exc:  # pragma: no cover - stack dependency
        raise ValidationException(f"sqlglot không khả dụng: {exc}")

    try:
        root = sqlglot.parse_one(f"SELECT 1 WHERE {raw}")
    except Exception as exc:  # noqa: BLE001 - sqlglot exception tree varies
        raise ValidationException(f"Bộ lọc nguồn không hợp lệ: {exc}")

    where = root.args.get("where")
    predicate = where.this if where is not None else None
    if predicate is None:
        raise ValidationException("Bộ lọc nguồn phải là một điều kiện boolean.")

    columns: list[str] = []
    and_count = 0
    for node in predicate.walk():
        node_name = type(node).__name__
        if node_name not in _ALLOWED_NODE_NAMES:
            raise ValidationException(
                "Bộ lọc nguồn chỉ hỗ trợ so sánh đơn giản kết hợp bằng AND; "
                f"không hỗ trợ {node_name}."
            )
        if isinstance(node, exp.And):
            and_count += 1
        if isinstance(node, exp.In) and node.args.get("query") is not None:
            raise ValidationException("Bộ lọc nguồn không hỗ trợ subquery trong IN.")
        if isinstance(node, exp.Column):
            if node.table:
                raise ValidationException(
                    "Bộ lọc nguồn chỉ dùng tên cột, không thêm alias/tên bảng."
                )
            columns.append(node.name)

    if not columns:
        raise ValidationException("Bộ lọc nguồn phải tham chiếu ít nhất một cột.")
    if and_count + 1 > _MAX_CONDITIONS:
        raise ValidationException(
            f"Bộ lọc nguồn tối đa {_MAX_CONDITIONS} điều kiện AND."
        )

    watermark = _norm(watermark_column)
    if watermark and any(_norm(column) == watermark for column in columns):
        raise ValidationException(
            f"Không lọc lại cột watermark {watermark_column!r}. "
            "Hãy cấu hình khoảng DAY_KEY/watermark ở phần Phạm vi dữ liệu."
        )

    if allowed_columns is not None:
        allowed = {_norm(column) for column in allowed_columns}
        unknown = sorted({column for column in columns if _norm(column) not in allowed})
        if unknown:
            raise ValidationException(
                "Bộ lọc nguồn dùng cột không tồn tại: " + ", ".join(unknown)
            )
