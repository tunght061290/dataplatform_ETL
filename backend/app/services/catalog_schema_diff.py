"""Column-level schema diff utilities — Mức 1 (2026-06-04).

Pure functions: KHÔNG hit DB, dễ test. Dùng từ:
- `SourceTableCacheRepository.upsert_batch` để skip nếu fingerprint trùng.
- `run_crawl_job` để emit SCHEMA_CHANGE notification kèm diff chi tiết.

Decision: chỉ track 4 field stable (name/data_type/nullable/is_primary_key)
— những thứ thực sự ảnh hưởng đến ingest pipeline. Comment/description đổi
thì fingerprint vẫn match → không spam notification. Order cột KHÔNG ảnh
hưởng (sort by name trước khi hash).
"""
from __future__ import annotations

import hashlib
import json
from typing import Any, TypedDict


class ColumnChange(TypedDict, total=False):
    name: str
    old: dict[str, Any]
    new: dict[str, Any]


class SchemaDiff(TypedDict):
    added: list[dict[str, Any]]
    removed: list[dict[str, Any]]
    modified: list[ColumnChange]


def _normalize(col: dict[str, Any]) -> dict[str, Any]:
    """Giữ đúng 4 field stable, ép kiểu hằng định để fingerprint không nhiễu.

    Crawler khác nhau có thể trả nullable dạng True/"YES"/1 — normalize về bool
    để 2 lần crawl liên tiếp không sinh fingerprint khác chỉ vì shape khác."""
    return {
        "name": str(col.get("name", "")),
        "data_type": str(col.get("data_type", "")),
        "nullable": bool(col.get("nullable", False)),
        "is_primary_key": bool(col.get("is_primary_key", False)),
    }


def compute_fingerprint(columns: list[dict[str, Any]] | None) -> str:
    """sha256 của canonical-JSON columns (sort by name).

    Empty list → cũng hash (chứ KHÔNG NULL) → row chưa có cột vẫn detect được
    khi cột đầu tiên xuất hiện ở lần crawl sau."""
    cols = columns or []
    canon = sorted(
        (_normalize(c) for c in cols), key=lambda c: c["name"]
    )
    payload = json.dumps(canon, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def diff_columns(
    old_columns: list[dict[str, Any]] | None,
    new_columns: list[dict[str, Any]] | None,
) -> SchemaDiff:
    """So sánh 2 list cột → trả (added, removed, modified).

    - `added`: cột mới (record từ new_columns nguyên gốc, KHÔNG normalize —
      FE hiển thị type/nullable đầy đủ).
    - `removed`: cột bị xóa (record từ old_columns).
    - `modified`: dict {name, old, new} — chỉ những field stable thay đổi.

    Đổi tên cột (rename) sẽ xuất hiện như 1 removed + 1 added — KHÔNG cố đoán
    là rename, vì không có heuristic tin cậy (data type giống chưa chắc là
    rename — có thể là drop + add column khác).
    """
    old_by_name: dict[str, dict[str, Any]] = {
        str(c.get("name", "")): c for c in (old_columns or [])
    }
    new_by_name: dict[str, dict[str, Any]] = {
        str(c.get("name", "")): c for c in (new_columns or [])
    }

    added = [new_by_name[n] for n in new_by_name if n not in old_by_name]
    removed = [old_by_name[n] for n in old_by_name if n not in new_by_name]

    modified: list[ColumnChange] = []
    for name in new_by_name:
        if name not in old_by_name:
            continue
        old_norm = _normalize(old_by_name[name])
        new_norm = _normalize(new_by_name[name])
        if old_norm != new_norm:
            modified.append({
                "name": name,
                "old": old_norm,
                "new": new_norm,
            })

    return {"added": added, "removed": removed, "modified": modified}


def diff_is_empty(d: SchemaDiff) -> bool:
    return not (d["added"] or d["removed"] or d["modified"])


def summarize_diff(d: SchemaDiff) -> str:
    """Vietnamese one-liner cho notification body. Vd: '+2 cột, -1 cột, ~3 cột'."""
    parts: list[str] = []
    if d["added"]:
        parts.append(f"+{len(d['added'])} cột")
    if d["removed"]:
        parts.append(f"−{len(d['removed'])} cột")
    if d["modified"]:
        parts.append(f"~{len(d['modified'])} cột đổi kiểu")
    return ", ".join(parts) if parts else "không đổi"
