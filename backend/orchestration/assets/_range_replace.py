"""The range-replace plan a run carries in `incremental_cleanup_plan`.

A retry of a failed incremental run, and every explicit backfill, reloads a
watermark range (or a source set's periods, or a snapshot's whole table). The
API writes that scope as a JSON plan; the worker parses it here and the
Iceberg write-audit-publish path (`_iceberg_publish`, `_iceberg_range`)
replaces exactly that scope on a staging branch before `main` moves.

The SingleStore staging-table swap that used to live here was removed on
2026-12-02 with the SingleStore sink; only the plan contract remains.
"""
from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from typing import Optional

_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")


class RangeReplaceError(RuntimeError):
    """The range plan is invalid; nothing has been touched."""


@dataclass(frozen=True)
class RangeSlice:
    table_name: str
    watermark_column: str
    lo: str
    hi: Optional[str]
    lower_inclusive: bool = True
    upper_inclusive: bool = True
    # [OpenSpec 011] A source set replaces an explicit set of period values
    # (MMYYYY does not sort as time, so never a lo..hi range) or, for a
    # snapshot, the whole table; `source_set` carries what the staged rows
    # must contain member by member.
    scope_values: tuple[str, ...] = ()
    scope_all: bool = False
    source_set: Optional[dict] = field(default=None, compare=False, hash=False)
    # The table's source filter in target column names: the run reads
    # `window AND filter`, so the replace removes that and no more.
    scope_filter: str = ""


def _ident(value: str, label: str = "Tên bảng") -> str:
    if not _IDENT_RE.fullmatch(value or ""):
        raise RangeReplaceError(f"{label} không hợp lệ: {value!r}")
    return value


def _parse_slice(item: dict) -> RangeSlice:
    scope = item.get("scope") or {}
    scope_all = bool(scope.get("all"))
    values = tuple(str(v) for v in (scope.get("values") or []))
    if scope and not scope_all and not values:
        raise ValueError("phạm vi thay theo tập giá trị rỗng")
    column = str(item.get("watermark_column") or "")
    scope_filter = str(item.get("scope_filter") or "").strip()
    if scope_filter:
        from app.core.exceptions import ValidationException
        from app.services.source_filter import validate_source_filter

        try:
            validate_source_filter(scope_filter)
        except ValidationException as exc:
            raise ValueError(f"bộ lọc phạm vi không hợp lệ: {exc}") from exc
    return RangeSlice(
        table_name=_ident(str(item["table_name"])),
        watermark_column="" if scope_all else _ident(column, "Cột watermark"),
        lo=str(item["lo"]),
        hi=(str(item["hi"]) if item.get("hi") is not None else None),
        lower_inclusive=bool(item.get("lower_inclusive", True)),
        upper_inclusive=bool(item.get("upper_inclusive", True)),
        scope_values=values,
        scope_all=scope_all,
        source_set=item.get("source_set") if isinstance(item.get("source_set"), dict) else None,
        scope_filter=scope_filter,
    )


def parse_plan(plan_json: str) -> list[RangeSlice]:
    if not plan_json:
        return []
    try:
        plan = json.loads(plan_json)
        return [_parse_slice(item) for item in plan.get("slices") or []]
    except (KeyError, TypeError, ValueError) as exc:
        raise RangeReplaceError(f"Kế hoạch thay dải không hợp lệ: {exc}") from exc
