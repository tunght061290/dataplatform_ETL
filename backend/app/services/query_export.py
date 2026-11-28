"""Query export — serialize rows ra CSV / JSON / XLSX bytes.

Phase 2.3: dùng stdlib `csv` + `json` (đã có sẵn). XLSX dùng openpyxl nếu cài; nếu
chưa có lib thì raise ValidationException rõ ràng.
"""
from __future__ import annotations

import csv
import io
import json
import re
from datetime import date, datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

from app.core.exceptions import ValidationException


# Module 11 P1-10 audit 2026-05-19: filename sanitization để chặn path traversal
# (`../../etc/passwd`) + control chars trong Content-Disposition header.
_FILENAME_SAFE_RE = re.compile(r"[^A-Za-z0-9._-]+")


def _safe_filename(raw: str | None, *, fallback: str) -> str:
    """Trả filename an toàn cho Content-Disposition.

    - Strip `..`, `/`, `\\`, control chars
    - Chỉ giữ [A-Za-z0-9._-], max 80 chars
    - Empty/None → `fallback` (e.g. `query_{id}`)
    """
    if not raw:
        return fallback
    # Replace any disallowed chunk with `_`
    cleaned = _FILENAME_SAFE_RE.sub("_", raw)
    # Strip leading dots/underscores/dashes (avoid hidden files / arg-like names)
    cleaned = cleaned.lstrip("._-")
    # Cap length to 80 to keep header reasonable
    cleaned = cleaned[:80].rstrip("._-")
    return cleaned or fallback


def _to_jsonable(v: Any) -> Any:
    if isinstance(v, (datetime, date)):
        return v.isoformat()
    if isinstance(v, UUID):
        return str(v)
    if isinstance(v, Decimal):
        return str(v)  # keep exact precision; matches CSV textual form
    if isinstance(v, (bytes, bytearray)):
        return v.hex()
    return v


def to_csv(columns: list[str], rows: list[list[Any]]) -> bytes:
    buf = io.StringIO(newline="")
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow(columns)
    for r in rows:
        writer.writerow([_to_jsonable(v) for v in r])
    return buf.getvalue().encode("utf-8")


def to_json(columns: list[str], rows: list[list[Any]]) -> bytes:
    objs = [{c: _to_jsonable(v) for c, v in zip(columns, r)} for r in rows]
    # default=str backstop for any type _to_jsonable doesn't cover explicitly.
    return json.dumps(objs, ensure_ascii=False, default=str).encode("utf-8")


def to_xlsx(columns: list[str], rows: list[list[Any]]) -> bytes:
    try:
        from openpyxl import Workbook
    except ImportError as e:  # pragma: no cover — chỉ check khi user gọi xlsx
        raise ValidationException(
            "Định dạng XLSX chưa khả dụng — cài 'openpyxl' để bật."
        ) from e
    wb = Workbook(write_only=True)
    ws = wb.create_sheet("query")
    ws.append(columns)
    for r in rows:
        ws.append([_to_jsonable(v) for v in r])
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


_MIME = {
    "csv": ("text/csv; charset=utf-8", "csv"),
    "json": ("application/json", "json"),
    "xlsx": (
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        "xlsx",
    ),
}


def serialize(
    columns: list[str], rows: list[list[Any]], fmt: str
) -> tuple[bytes, str, str]:
    """Trả (content_bytes, mime_type, file_extension)."""
    if fmt == "csv":
        return to_csv(columns, rows), *_MIME["csv"]
    if fmt == "json":
        return to_json(columns, rows), *_MIME["json"]
    if fmt == "xlsx":
        return to_xlsx(columns, rows), *_MIME["xlsx"]
    raise ValidationException(f"Định dạng không hỗ trợ: {fmt}")
