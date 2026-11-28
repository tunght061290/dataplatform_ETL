"""Response-level PII masking fallback.

Primary enforcement is tag/policy-based SQL rewriting in
``tag_masking_service``. This fallback keeps a conservative configured list
of common PII names and masks returned cells case-insensitively as a second
line of defence. Mask theo role:
  - admin / de   → KHÔNG mask
  - da           → masked theo format trong docs/04 (email, phone, cccd, name…)
  - business     → masked giống DA
"""
from __future__ import annotations

import re
from typing import Any

from app.core.config import settings


_EMAIL_RE = re.compile(r"^([^@]+)@(.+)$")


def _mask_email(value: str) -> str:
    m = _EMAIL_RE.match(value)
    if not m:
        return _mask_default(value)
    local, domain = m.group(1), m.group(2)
    head = local[0] if local else "*"
    return f"{head}***@{domain}"


def _mask_phone(value: str) -> str:
    digits = re.sub(r"\D", "", value)
    if len(digits) < 4:
        return "***"
    return f"{digits[:3]}***{digits[-4:]}"


def _mask_cccd(value: str) -> str:
    digits = re.sub(r"\D", "", value)
    if len(digits) <= 2:
        return "*" * len(digits)
    return f"{digits[:2]}{'*' * max(len(digits) - 2, 4)}"


def _mask_name(value: str) -> str:
    parts = value.strip().split()
    if not parts:
        return "***"
    if len(parts) == 1:
        return f"{parts[0][0]}***"
    return f"{parts[0]} ***"


def _mask_default(value: str) -> str:
    if not value:
        return ""
    if len(value) <= 2:
        return "*" * len(value)
    return f"{value[0]}{'*' * (len(value) - 2)}{value[-1]}"


# Mapping tên cột → masking function. So khớp dựa trên tên cột chuẩn hoá.
_MASKERS = {
    "email": _mask_email,
    "phone": _mask_phone,
    "phone_number": _mask_phone,
    "mobile": _mask_phone,
    "cccd": _mask_cccd,
    "cmnd": _mask_cccd,
    "id_number": _mask_cccd,
    "full_name": _mask_name,
    "name": _mask_name,
    "customer_name": _mask_name,
    "address": _mask_default,
    "salary": _mask_default,
}


def get_pii_columns() -> set[str]:
    return {c.lower() for c in settings.PII_COLUMNS}


def is_pii_column(column_name: str) -> bool:
    return column_name.lower() in get_pii_columns()


def should_mask(roles: list[str]) -> bool:
    """admin/de → false (no mask). da/business → true."""
    return not any(r in roles for r in ("admin", "de"))


def mask_value(column_name: str, value: Any) -> Any:
    """Mask 1 ô. Trả nguyên giá trị nếu None hoặc không khớp masker."""
    if value is None:
        return None
    s = str(value)
    fn = _MASKERS.get(column_name.lower(), _mask_default)
    return fn(s)


def mask_rows(
    columns: list[str], rows: list[list[Any]], roles: list[str]
) -> tuple[list[list[Any]], list[str]]:
    """Mask in-place các cột PII. Trả (rows_đã_mask, danh_sách_cột_pii_đã_mask)."""
    pii_set = get_pii_columns()
    pii_indices = [
        (i, name) for i, name in enumerate(columns) if name.lower() in pii_set
    ]
    pii_columns_accessed = [name for _, name in pii_indices]

    if not should_mask(roles) or not pii_indices:
        return rows, pii_columns_accessed

    masked = []
    for row in rows:
        new_row = list(row)
        for idx, name in pii_indices:
            new_row[idx] = mask_value(name, new_row[idx])
        masked.append(new_row)
    return masked, pii_columns_accessed
