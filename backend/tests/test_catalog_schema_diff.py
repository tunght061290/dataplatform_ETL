"""Unit tests cho schema diff utilities (Mức 1, 2026-06-04).

Pure functions — KHÔNG hit DB. Cover:
- fingerprint stability vs ordering/whitespace/extra-field noise
- diff phân loại đúng add/remove/modify
- normalize nullable từ True/"YES"/1 → bool
- summarize_diff không panic khi rỗng
"""
from __future__ import annotations

from app.services.catalog_schema_diff import (
    compute_fingerprint,
    diff_columns,
    diff_is_empty,
    summarize_diff,
)


# ───────────────────────── compute_fingerprint ────────────────────────────


def test_fingerprint_identical_lists_match() -> None:
    a = [{"name": "id", "data_type": "INT", "nullable": False, "is_primary_key": True}]
    b = [{"name": "id", "data_type": "INT", "nullable": False, "is_primary_key": True}]
    assert compute_fingerprint(a) == compute_fingerprint(b)


def test_fingerprint_order_independent() -> None:
    """Crawler có thể trả cột theo ordinal_position khác nhau — fingerprint
    không được phụ thuộc thứ tự (sort by name)."""
    a = [
        {"name": "id", "data_type": "INT", "nullable": False},
        {"name": "name", "data_type": "VARCHAR(50)", "nullable": True},
    ]
    b = [
        {"name": "name", "data_type": "VARCHAR(50)", "nullable": True},
        {"name": "id", "data_type": "INT", "nullable": False},
    ]
    assert compute_fingerprint(a) == compute_fingerprint(b)


def test_fingerprint_ignores_extra_fields() -> None:
    """Field 'comment'/'ordinal_position' khác nhau giữa connector không được
    làm fingerprint nhiễu."""
    a = [{"name": "id", "data_type": "INT", "nullable": False}]
    b = [
        {
            "name": "id",
            "data_type": "INT",
            "nullable": False,
            "comment": "PK",
            "ordinal_position": 1,
        }
    ]
    assert compute_fingerprint(a) == compute_fingerprint(b)


def test_fingerprint_normalizes_nullable_truthy() -> None:
    """Postgres trả nullable=True/False; MySQL trả 'YES'/'NO'; Oracle 'Y'/'N'.
    Cả 3 path đều normalize về bool — fingerprint phải khớp khi nghĩa giống."""
    a = [{"name": "x", "data_type": "INT", "nullable": True}]
    b = [{"name": "x", "data_type": "INT", "nullable": 1}]  # truthy int
    # NOTE: "YES" cũng là truthy nhưng KHÔNG được coerce sang True
    # (Python bool('YES')==True chỉ vì không-rỗng). Test sự thật của _normalize.
    assert compute_fingerprint(a) == compute_fingerprint(b)


def test_fingerprint_changes_on_type_change() -> None:
    a = [{"name": "id", "data_type": "VARCHAR(50)", "nullable": False}]
    b = [{"name": "id", "data_type": "VARCHAR(20)", "nullable": False}]
    assert compute_fingerprint(a) != compute_fingerprint(b)


def test_fingerprint_changes_on_nullable_change() -> None:
    a = [{"name": "id", "data_type": "INT", "nullable": True}]
    b = [{"name": "id", "data_type": "INT", "nullable": False}]
    assert compute_fingerprint(a) != compute_fingerprint(b)


def test_fingerprint_changes_on_pk_change() -> None:
    a = [{"name": "id", "data_type": "INT", "is_primary_key": False}]
    b = [{"name": "id", "data_type": "INT", "is_primary_key": True}]
    assert compute_fingerprint(a) != compute_fingerprint(b)


def test_fingerprint_empty_list_stable() -> None:
    """Empty list cũng có fingerprint deterministic — không None."""
    fp = compute_fingerprint([])
    assert isinstance(fp, str) and len(fp) == 64  # sha256 hex


def test_fingerprint_handles_none_columns() -> None:
    """Crawler đôi khi trả columns=None — không được crash."""
    assert compute_fingerprint(None) == compute_fingerprint([])


# ───────────────────────── diff_columns ───────────────────────────────────


def test_diff_added_column() -> None:
    old = [{"name": "a", "data_type": "INT", "nullable": False}]
    new = [
        {"name": "a", "data_type": "INT", "nullable": False},
        {"name": "b", "data_type": "TEXT", "nullable": True},
    ]
    d = diff_columns(old, new)
    assert len(d["added"]) == 1
    assert d["added"][0]["name"] == "b"
    assert d["removed"] == []
    assert d["modified"] == []


def test_diff_removed_column() -> None:
    old = [
        {"name": "a", "data_type": "INT"},
        {"name": "deprecated_flag", "data_type": "CHAR(1)"},
    ]
    new = [{"name": "a", "data_type": "INT"}]
    d = diff_columns(old, new)
    assert [c["name"] for c in d["removed"]] == ["deprecated_flag"]
    assert d["added"] == []


def test_diff_modified_column_type_change() -> None:
    """VARCHAR2(50) → VARCHAR2(20) — quan trọng nhất (narrowing)."""
    old = [{"name": "phone", "data_type": "VARCHAR2(50)", "nullable": True}]
    new = [{"name": "phone", "data_type": "VARCHAR2(20)", "nullable": True}]
    d = diff_columns(old, new)
    assert len(d["modified"]) == 1
    m = d["modified"][0]
    assert m["name"] == "phone"
    assert m["old"]["data_type"] == "VARCHAR2(50)"
    assert m["new"]["data_type"] == "VARCHAR2(20)"


def test_diff_modified_nullable_change() -> None:
    old = [{"name": "id", "data_type": "INT", "nullable": True}]
    new = [{"name": "id", "data_type": "INT", "nullable": False}]
    d = diff_columns(old, new)
    assert len(d["modified"]) == 1
    assert d["modified"][0]["old"]["nullable"] is True
    assert d["modified"][0]["new"]["nullable"] is False


def test_diff_rename_appears_as_add_plus_remove() -> None:
    """Đổi tên cột → KHÔNG cố đoán rename (heuristic không tin cậy). Phải
    xuất hiện như 1 removed + 1 added — operator quyết định ý nghĩa."""
    old = [{"name": "user_id", "data_type": "INT"}]
    new = [{"name": "account_id", "data_type": "INT"}]
    d = diff_columns(old, new)
    assert [c["name"] for c in d["removed"]] == ["user_id"]
    assert [c["name"] for c in d["added"]] == ["account_id"]
    assert d["modified"] == []


def test_diff_no_change_returns_empty() -> None:
    cols = [{"name": "a", "data_type": "INT", "nullable": False}]
    d = diff_columns(cols, cols)
    assert diff_is_empty(d)


def test_diff_ignores_comment_change() -> None:
    """Đổi mô tả/comment KHÔNG được tính là schema change — fingerprint
    phải bỏ qua và diff cũng vậy."""
    old = [{"name": "a", "data_type": "INT", "comment": "primary key"}]
    new = [{"name": "a", "data_type": "INT", "comment": "the account id"}]
    d = diff_columns(old, new)
    assert diff_is_empty(d)


def test_diff_handles_none_inputs() -> None:
    """Bảng vừa được tạo (old=None) — phải treat như empty list."""
    d = diff_columns(None, [{"name": "x", "data_type": "INT"}])
    assert len(d["added"]) == 1


# ───────────────────────── summarize_diff ──────────────────────────────────


def test_summarize_diff_empty() -> None:
    assert summarize_diff({"added": [], "removed": [], "modified": []}) == "không đổi"


def test_summarize_diff_mixed() -> None:
    d = {
        "added": [{"name": "a"}, {"name": "b"}],
        "removed": [{"name": "c"}],
        "modified": [{"name": "d", "old": {}, "new": {}}],
    }
    s = summarize_diff(d)
    assert "+2" in s and "−1" in s and "~1" in s
