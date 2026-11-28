"""Unit tests cho grant-only crawl filter (SAFETY #5, 2026-06-03).

Mục tiêu: kiểm tra SQL fragment do `_oracle_grant_clause` và
`_postgres_grant_clause` sinh ra — bật/tắt đúng theo flag, không thoát alias
sai (table_name vs c.table_name), default True khi key thiếu (legacy connection
JSONB không có `include_only_granted`).

KHÔNG hit DB thật — chỉ test pure function string-builder.
"""
from __future__ import annotations

from app.schemas.connection import CrawlFilter
from app.services.catalog_crawler import (
    _oracle_grant_clause,
    _postgres_grant_clause,
    _sqlserver_grant_clause,
    _sqlserver_type,
)


# ───────────────────────── Pydantic schema ────────────────────────────────
def test_crawl_filter_default_grant_on() -> None:
    """Default CrawlFilter() phải bật grant-only."""
    cf = CrawlFilter()
    assert cf.include_only_granted is True


def test_crawl_filter_explicit_off() -> None:
    cf = CrawlFilter(include_only_granted=False)
    assert cf.include_only_granted is False


def test_crawl_filter_legacy_dict_defaults_to_on() -> None:
    """Connection cũ trong DB không có key → load qua model_validate vẫn ON."""
    # JSONB legacy
    cf = CrawlFilter.model_validate({})
    assert cf.include_only_granted is True


# ───────────────────────── Postgres SQL clause ─────────────────────────────
def test_postgres_grant_clause_on() -> None:
    sql = _postgres_grant_clause(True)
    assert "has_table_privilege" in sql
    assert "'SELECT'" in sql
    assert "c.oid" in sql


def test_postgres_grant_clause_off() -> None:
    assert _postgres_grant_clause(False) == ""


# ───────────────────────── Oracle SQL clause ───────────────────────────────
def test_oracle_grant_clause_off_returns_empty() -> None:
    assert _oracle_grant_clause(False, "owner", "table_name") == ""


def test_oracle_grant_clause_on_main_query() -> None:
    """Query all_tables — alias = owner/table_name (không có prefix)."""
    sql = _oracle_grant_clause(True, "owner", "table_name")
    # tự-owned bypass
    assert "owner = USER" in sql
    # IN tuple chuyển sang (owner, table_name)
    assert "(owner, table_name) IN" in sql
    # nguồn quyền: all_tab_privs
    assert "all_tab_privs" in sql
    # SELECT/READ privilege
    assert "'SELECT'" in sql and "'READ'" in sql
    # PUBLIC + USER + role chain
    assert "p.grantee = USER" in sql
    assert "p.grantee = 'PUBLIC'" in sql
    assert "user_role_privs" in sql


def test_oracle_grant_clause_on_constraint_query_alias() -> None:
    """Query all_constraints có alias `c` — clause phải dùng c.owner/c.table_name."""
    sql = _oracle_grant_clause(True, "c.owner", "c.table_name")
    assert "c.owner = USER" in sql
    assert "(c.owner, c.table_name) IN" in sql
    # KHÔNG được rò alias plain (chỉ chấp nhận c.* trong outer condition)
    # → đảm bảo không có "owner = USER" thiếu prefix nào ngoài subquery
    # subquery dùng p.* nên OK; chỉ check tuyệt đối không có `(owner, table_name)`
    assert "(owner, table_name) IN" not in sql


def test_oracle_grant_clause_starts_with_and() -> None:
    """Clause phải bắt đầu bằng ` AND (` để nối an toàn vào WHERE có sẵn."""
    sql = _oracle_grant_clause(True, "owner", "table_name").strip()
    assert sql.startswith("AND (")


# ───────────────────────── SQL Server SQL clause ───────────────────────────
def test_sqlserver_grant_clause_off_returns_empty() -> None:
    assert _sqlserver_grant_clause(False) == ""


def test_sqlserver_grant_clause_on_uses_has_perms_by_name() -> None:
    """HAS_PERMS_BY_NAME nhận quoted-name + OBJECT + SELECT, trả 1.
    Đây là cách chuẩn SQL Server cho per-object SELECT check (bao gồm role chain
    + DENY) — KHÔNG dùng sys.fn_my_permissions vì nó trả set thay vì bool nhanh.
    """
    sql = _sqlserver_grant_clause(True)
    assert "HAS_PERMS_BY_NAME" in sql
    assert "'OBJECT'" in sql
    assert "'SELECT'" in sql
    assert "QUOTENAME(s.name)" in sql
    assert "QUOTENAME(t.name)" in sql
    # Nối an toàn vào WHERE có sẵn
    assert sql.lstrip().startswith("AND ")


# ───────────────────────── SQL Server type formatting ──────────────────────
def test_sqlserver_type_varchar_with_length() -> None:
    assert _sqlserver_type("varchar", 50, 0, 0) == "varchar(50)"


def test_sqlserver_type_varchar_max() -> None:
    """max_length=-1 trong sys.columns = (MAX)."""
    assert _sqlserver_type("varchar", -1, 0, 0) == "varchar(MAX)"


def test_sqlserver_type_nvarchar_halves_max_length() -> None:
    """nvarchar lưu 2 byte/char — sys.columns trả byte → chia 2 cho ký tự."""
    assert _sqlserver_type("nvarchar", 100, 0, 0) == "nvarchar(50)"


def test_sqlserver_type_nvarchar_max() -> None:
    assert _sqlserver_type("nvarchar", -1, 0, 0) == "nvarchar(MAX)"


def test_sqlserver_type_decimal_with_precision_scale() -> None:
    assert _sqlserver_type("decimal", 0, 18, 4) == "decimal(18,4)"


def test_sqlserver_type_int_no_modifiers() -> None:
    """int / bigint / datetime / bit — không format thêm."""
    assert _sqlserver_type("int", 4, 10, 0) == "int"
    assert _sqlserver_type("datetime2", 8, 27, 7) == "datetime2"
    assert _sqlserver_type("bit", 1, 1, 0) == "bit"


def test_sqlserver_type_money_no_modifiers() -> None:
    """money/smallmoney precision/scale là FIXED trong T-SQL — không in (p,s)."""
    assert _sqlserver_type("money", 8, 19, 4) == "money"
