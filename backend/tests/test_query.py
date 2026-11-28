"""Query (M4) tests — Phase 2.3 backend.

Scope:
- Unit: sql_validator (SELECT-only, multi-statement, auto LIMIT injection)
- Unit: pii_mask_service (mask format theo role)
- HTTP integration: /query/execute (monkeypatch executor — không cần real datalake)
- HTTP integration: /query/history, /query/saved CRUD + RBAC
- HTTP integration: /query/export RBAC (Business 403)
"""
from __future__ import annotations

import pytest
import pytest_asyncio
from httpx import AsyncClient
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import ForbiddenException, ValidationException
from app.core.security import hash_password
from app.models.user import User
from app.services import pii_mask_service, sql_validator


# ─── Helpers ─────────────────────────────────────────────────────────────
async def _login(client: AsyncClient, username: str, password: str) -> str:
    res = await client.post(
        "/api/v1/auth/login", json={"username": username, "password": password}
    )
    assert res.status_code == 200, res.text
    return res.json()["access_token"]


@pytest_asyncio.fixture
async def da_user(db_session: AsyncSession) -> User:
    u = User(
        username="da_user",
        email="da@example.com",
        full_name="Data Analyst",
        hashed_password=hash_password("Dapass@123"),
        roles=["da"],
        is_active=True,
    )
    db_session.add(u)
    await db_session.commit()
    await db_session.refresh(u)
    return u


@pytest_asyncio.fixture
async def business_user(db_session: AsyncSession) -> User:
    u = User(
        username="biz_user",
        email="biz@example.com",
        full_name="Business User",
        hashed_password=hash_password("Bizpass@123"),
        roles=["business"],
        is_active=True,
    )
    db_session.add(u)
    await db_session.commit()
    await db_session.refresh(u)
    return u


# ════════════════════════════════════════════════════════════════════════
# UNIT: sql_validator
# ════════════════════════════════════════════════════════════════════════
def test_validator_da_select_ok():
    sql_validator.validate_for_role("SELECT 1", ["da"])


def test_validator_da_blocks_insert():
    with pytest.raises(ForbiddenException):
        sql_validator.validate_for_role("INSERT INTO t VALUES (1)", ["da"])


def test_validator_da_blocks_drop():
    with pytest.raises(ForbiddenException):
        sql_validator.validate_for_role("DROP TABLE t", ["da"])


def test_validator_da_blocks_multistatement():
    with pytest.raises(ValidationException):
        sql_validator.validate_for_role("SELECT 1; SELECT 2", ["da"])


def test_validator_admin_allows_dml():
    # Admin: cho phép DML đơn lẻ (không multi-statement)
    sql_validator.validate_for_role("UPDATE t SET x=1 WHERE id=2", ["admin"])


def test_validator_admin_blocks_multistatement():
    with pytest.raises(ValidationException):
        sql_validator.validate_for_role("SELECT 1; DROP TABLE t", ["admin"])


def test_validator_blocks_multistatement_without_semicolon():
    # Regression 2026-07-14: STARTER SQL của SQL Workspace bị user gõ chồng
    # → 2 SELECT trên 2 dòng khác nhau, không có `;` giữa. Trước đó lọt
    # validator → enforce_outer_limit fallback tạo SQL sai cú pháp.
    sql = (
        "SELECT * FROM raw.t LIMIT 100-- placeholder\n"
        "SELECT 1 AS hello;"
    )
    with pytest.raises(ValidationException):
        sql_validator.validate_for_role(sql, ["admin"])
    with pytest.raises(ValidationException):
        sql_validator.validate_for_role(sql, ["da"])


def test_validator_empty_raises():
    with pytest.raises(ValidationException):
        sql_validator.validate_for_role("   ", ["admin"])


def test_validator_with_cte_ok_for_da():
    sql_validator.validate_for_role(
        "WITH x AS (SELECT 1 AS a) SELECT * FROM x", ["da"]
    )


# ─── auto LIMIT ──────────────────────────────────────────────────────────
def test_auto_limit_injected_when_missing():
    out, applied = sql_validator.inject_auto_limit("SELECT * FROM t", 500)
    assert applied is True
    assert "LIMIT 500" in out


def test_auto_limit_skip_when_present():
    out, applied = sql_validator.inject_auto_limit(
        "SELECT * FROM t LIMIT 50", 500
    )
    assert applied is False
    assert "LIMIT 500" not in out


def test_auto_limit_skip_for_non_select():
    out, applied = sql_validator.inject_auto_limit("UPDATE t SET x=1", 500)
    assert applied is False
    assert out == "UPDATE t SET x=1"


# ─── enforce_outer_limit — wrap-skip cho EXPLAIN/SHOW/DESC ─────────────
# [AUDIT 2026-06-10] EXPLAIN/SHOW/DESCRIBE/DESC trả result-set nhưng
# KHÔNG dùng được làm subquery. `SELECT * FROM (EXPLAIN ...) LIMIT N` là
# SQL invalid → user nhận error 400 mơ hồ. Skip wrap cho các statement này.
def test_enforce_outer_limit_skips_explain():
    out = sql_validator.enforce_outer_limit("EXPLAIN SELECT * FROM t", 100)
    assert out.upper().startswith("EXPLAIN"), out
    assert "_DP_OUTER_CAP" not in out.upper()


def test_enforce_outer_limit_skips_show():
    out = sql_validator.enforce_outer_limit("SHOW TABLES FROM x.raw", 100)
    assert out.upper().startswith("SHOW"), out


def test_enforce_outer_limit_skips_describe():
    out = sql_validator.enforce_outer_limit("DESCRIBE catalog.schema.t", 100)
    assert out.upper().startswith("DESCRIBE"), out


def test_enforce_outer_limit_skips_desc():
    out = sql_validator.enforce_outer_limit("DESC catalog.schema.t", 100)
    assert out.upper().startswith("DESC"), out


def test_enforce_outer_limit_caps_regular_select():
    out = sql_validator.enforce_outer_limit("SELECT * FROM t", 100)
    assert "LIMIT" in out.upper()


def test_enforce_outer_limit_caps_cte():
    out = sql_validator.enforce_outer_limit(
        "WITH x AS (SELECT 1) SELECT * FROM x", 100
    )
    assert "LIMIT" in out.upper()


# ════════════════════════════════════════════════════════════════════════
# UNIT: pii_mask_service
# ════════════════════════════════════════════════════════════════════════
def test_mask_admin_no_mask():
    cols = ["id", "email", "phone"]
    rows = [[1, "a@b.com", "0912345678"]]
    out, pii = pii_mask_service.mask_rows(cols, rows, ["admin"])
    assert out == rows  # KHÔNG đổi
    assert pii == ["email", "phone"]  # vẫn liệt kê (audit)


def test_mask_da_masks_email_and_phone():
    cols = ["id", "email", "phone", "full_name"]
    rows = [[1, "alice@example.com", "0912345678", "Nguyen Van A"]]
    out, _ = pii_mask_service.mask_rows(cols, rows, ["da"])
    assert out[0][0] == 1  # non-PII giữ nguyên
    assert out[0][1].startswith("a***@")
    assert "***" in out[0][2]
    assert out[0][3].startswith("Nguyen ")


def test_mask_business_also_masked():
    cols = ["email"]
    rows = [["x@y.com"]]
    out, _ = pii_mask_service.mask_rows(cols, rows, ["business"])
    assert out[0][0] != "x@y.com"


def test_mask_none_value_passthrough():
    assert pii_mask_service.mask_value("email", None) is None


# ════════════════════════════════════════════════════════════════════════
# HTTP integration — /query/execute (monkeypatch executor)
# ════════════════════════════════════════════════════════════════════════
@pytest.mark.asyncio
async def test_execute_admin_no_mask_no_autolimit(
    client: AsyncClient, admin_user: User, monkeypatch
):
    async def fake_exec(sql, *, timeout_seconds=None, roles=None, cancel_key=None):
        # Admin: SQL phải KHÔNG có "LIMIT 500" auto-inject (QUERY_AUTO_LIMIT).
        # Lưu ý: outer enforce LIMIT 50000 vẫn áp dụng — match word-boundary
        # để tránh false positive với "LIMIT 50000".
        import re
        assert not re.search(r"\bLIMIT\s+500\b", sql)
        return ["id", "email"], ["int", "str"], [[1, "a@b.com"]], 12

    monkeypatch.setattr(
        "app.services.query_service.execute_select", fake_exec
    )

    token = await _login(client, "admin", "Admin@123456")
    res = await client.post(
        "/api/v1/query/execute",
        headers={"Authorization": f"Bearer {token}"},
        json={"sql": "SELECT * FROM raw.users", "database": "datalake"},
    )
    assert res.status_code == 200, res.text
    body = res.json()
    assert body["auto_limit_applied"] is False
    assert body["pii_masked"] is False
    # Admin: email giữ nguyên
    assert body["rows"][0][1] == "a@b.com"
    assert body["columns"][1]["is_pii"] is True


@pytest.mark.asyncio
async def test_execute_da_auto_limit_and_mask(
    client: AsyncClient, admin_user: User, da_user: User, monkeypatch
):
    captured = {}

    async def fake_exec(sql, *, timeout_seconds=None, roles=None, cancel_key=None):
        captured["sql"] = sql
        return (
            ["id", "email", "phone"],
            ["int", "str", "str"],
            [[1, "alice@x.com", "0912345678"]],
            10,
        )

    monkeypatch.setattr(
        "app.services.query_service.execute_select", fake_exec
    )

    token = await _login(client, "da_user", "Dapass@123")
    res = await client.post(
        "/api/v1/query/execute",
        headers={"Authorization": f"Bearer {token}"},
        json={"sql": "SELECT * FROM raw.users"},
    )
    assert res.status_code == 200, res.text
    body = res.json()
    assert body["auto_limit_applied"] is True
    import re
    assert re.search(r"\bLIMIT\s+500\b", captured["sql"])
    assert body["pii_masked"] is True
    # Email phải bị mask
    assert body["rows"][0][1] != "alice@x.com"
    assert "alice@x.com" not in body["rows"][0][1]


@pytest.mark.asyncio
async def test_execute_da_blocks_insert(
    client: AsyncClient, admin_user: User, da_user: User
):
    token = await _login(client, "da_user", "Dapass@123")
    res = await client.post(
        "/api/v1/query/execute",
        headers={"Authorization": f"Bearer {token}"},
        json={"sql": "INSERT INTO t VALUES (1)"},
    )
    assert res.status_code == 403
    assert res.json()["error"]["code"] == "forbidden"


@pytest.mark.asyncio
async def test_execute_records_history_success(
    client: AsyncClient, admin_user: User, da_user: User, monkeypatch
):
    async def fake_exec(sql, *, timeout_seconds=None, roles=None, cancel_key=None):
        return ["a"], ["int"], [[42]], 5

    monkeypatch.setattr(
        "app.services.query_service.execute_select", fake_exec
    )

    token = await _login(client, "da_user", "Dapass@123")
    await client.post(
        "/api/v1/query/execute",
        headers={"Authorization": f"Bearer {token}"},
        json={"sql": "SELECT 1 AS a FROM raw.t"},
    )
    res = await client.get(
        "/api/v1/query/history",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert res.status_code == 200, res.text
    body = res.json()
    assert body["total"] >= 1
    last = body["items"][0]
    assert last["status"] == "success"
    assert last["row_count"] == 1
    assert "raw.t" in (last["tables_accessed"] or [])


@pytest.mark.asyncio
async def test_execute_records_history_failed(
    client: AsyncClient, admin_user: User, da_user: User, monkeypatch
):
    async def fake_exec(sql, *, timeout_seconds=None, roles=None, cancel_key=None):
        raise RuntimeError("syntax error near 'SELEC'")

    monkeypatch.setattr(
        "app.services.query_service.execute_select", fake_exec
    )

    token = await _login(client, "da_user", "Dapass@123")
    res = await client.post(
        "/api/v1/query/execute",
        headers={"Authorization": f"Bearer {token}"},
        json={"sql": "SELECT bad FROM x"},
    )
    assert res.status_code == 400
    assert res.json()["error"]["code"] == "query_execution_error"

    h = await client.get(
        "/api/v1/query/history",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert h.status_code == 200
    items = h.json()["items"]
    assert items[0]["status"] == "failed"
    # [M11 P0-2 audit 2026-05-19] error_message bị sanitize trong history để
    # chặn schema reconnaissance; nguyên văn driver chỉ còn trong server log
    # với error_id để ops trace.
    err = items[0]["error_message"] or ""
    assert "mã lỗi:" in err


# ════════════════════════════════════════════════════════════════════════
# HTTP integration — /query/export RBAC
# ════════════════════════════════════════════════════════════════════════
@pytest.mark.asyncio
async def test_export_business_forbidden(
    client: AsyncClient, admin_user: User, business_user: User
):
    token = await _login(client, "biz_user", "Bizpass@123")
    res = await client.post(
        "/api/v1/query/export",
        headers={"Authorization": f"Bearer {token}"},
        json={"sql": "SELECT 1", "format": "csv"},
    )
    assert res.status_code == 403


@pytest.mark.asyncio
async def test_export_da_csv_ok(
    client: AsyncClient, admin_user: User, da_user: User, monkeypatch
):
    async def fake_exec(sql, *, timeout_seconds=None, roles=None, cancel_key=None):
        return ["id", "email"], ["int", "str"], [[1, "a@b.com"]], 5

    monkeypatch.setattr(
        "app.services.query_service.execute_select", fake_exec
    )

    token = await _login(client, "da_user", "Dapass@123")
    res = await client.post(
        "/api/v1/query/export",
        headers={"Authorization": f"Bearer {token}"},
        json={"sql": "SELECT id, email FROM raw.users", "format": "csv"},
    )
    assert res.status_code == 200, res.text
    assert res.headers["content-type"].startswith("text/csv")
    body = res.content.decode()
    assert "id,email" in body
    # Email phải đã masked cho DA
    assert "a@b.com" not in body


# ════════════════════════════════════════════════════════════════════════
# HTTP integration — /query/saved CRUD
# ════════════════════════════════════════════════════════════════════════
@pytest.mark.asyncio
async def test_saved_crud_full_cycle(client: AsyncClient, admin_user: User):
    token = await _login(client, "admin", "Admin@123456")
    headers = {"Authorization": f"Bearer {token}"}

    # Create
    res = await client.post(
        "/api/v1/query/saved",
        headers=headers,
        json={
            "name": "Top KH",
            "sql_text": "SELECT * FROM mart.customers LIMIT 10",
            "folder": "marketing",
            "visibility": "private",
        },
    )
    assert res.status_code == 201, res.text
    sq = res.json()
    assert sq["version"] == 1
    assert sq["previous_versions"] == []
    sq_id = sq["id"]

    # Duplicate name → 409
    dup = await client.post(
        "/api/v1/query/saved",
        headers=headers,
        json={"name": "Top KH", "sql_text": "SELECT 1"},
    )
    assert dup.status_code == 409

    # Update sql_text → version bump + previous_versions
    up = await client.put(
        f"/api/v1/query/saved/{sq_id}",
        headers=headers,
        json={"sql_text": "SELECT * FROM mart.customers LIMIT 50"},
    )
    assert up.status_code == 200
    body = up.json()
    assert body["version"] == 2
    assert len(body["previous_versions"]) == 1
    assert "LIMIT 10" in body["previous_versions"][0]["sql_text"]

    # List → có 1
    lst = await client.get("/api/v1/query/saved", headers=headers)
    assert lst.status_code == 200
    assert lst.json()["total"] == 1

    # Delete
    rm = await client.delete(f"/api/v1/query/saved/{sq_id}", headers=headers)
    assert rm.status_code == 204
    lst2 = await client.get("/api/v1/query/saved", headers=headers)
    assert lst2.json()["total"] == 0


@pytest.mark.asyncio
async def test_saved_shared_visible_to_others(
    client: AsyncClient, admin_user: User, da_user: User
):
    admin_token = await _login(client, "admin", "Admin@123456")
    # Admin tạo shared
    create = await client.post(
        "/api/v1/query/saved",
        headers={"Authorization": f"Bearer {admin_token}"},
        json={
            "name": "Doanh thu công khai",
            "sql_text": "SELECT 1",
            "visibility": "shared",
        },
    )
    assert create.status_code == 201
    sq_id = create.json()["id"]

    # DA login → thấy được
    da_token = await _login(client, "da_user", "Dapass@123")
    lst = await client.get(
        "/api/v1/query/saved",
        headers={"Authorization": f"Bearer {da_token}"},
    )
    assert lst.status_code == 200
    names = [i["name"] for i in lst.json()["items"]]
    assert "Doanh thu công khai" in names

    # DA không có quyền sửa
    up = await client.put(
        f"/api/v1/query/saved/{sq_id}",
        headers={"Authorization": f"Bearer {da_token}"},
        json={"sql_text": "SELECT 2"},
    )
    assert up.status_code == 403
