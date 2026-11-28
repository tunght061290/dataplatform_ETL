"""Oracle literals for DATE/TIMESTAMP watermark bounds.

The generated source query compares the watermark column with text
(`NGAY_CN >= '2026-09-26'`). Oracle converts that text with the session's
NLS_DATE_FORMAT, which in the SeaTunnel JDBC session is `DD-MON-RR`, so an ISO
bound fails with ORA-01861 before a row is read (measured 2026-09-27 on BSS
CSS.GHTT_CHUYENDOI.NGAY_CN). Spelling the bound as
`TO_DATE('…', 'YYYY-MM-DD HH24:MI:SS')` makes it independent of the session.

The lake stores an Oracle DATE as the same wall clock read as UTC, and
StarRocks (session zone UTC) renders the MAX back that way, so a bound that
carries an offset is converted to UTC before the zone is dropped.
"""
from __future__ import annotations

from datetime import datetime, timezone

from app.core.exceptions import ValidationException

TEMPORAL_WATERMARK_KINDS = frozenset({"iso_date", "iso_datetime"})


def oracle_temporal_literal(value: str) -> str:
    """ISO date/datetime text → an Oracle expression of the same instant."""
    raw = (value or "").strip()
    try:
        moment = datetime.fromisoformat(raw.replace(" ", "T", 1))
    except ValueError as exc:
        raise ValidationException(
            f"Mốc watermark '{raw}' không phải ngày/giờ ISO hợp lệ "
            "(vd 2026-09-26 hoặc 2026-09-26 13:45:00)."
        ) from exc
    if moment.tzinfo is not None:
        moment = moment.astimezone(timezone.utc).replace(tzinfo=None)
    if moment.microsecond:
        return (
            f"TO_TIMESTAMP('{moment:%Y-%m-%d %H:%M:%S.%f}', "
            "'YYYY-MM-DD HH24:MI:SS.FF6')"
        )
    return f"TO_DATE('{moment:%Y-%m-%d %H:%M:%S}', 'YYYY-MM-DD HH24:MI:SS')"
