"""Connection CRUD + test_connection tests (M1).

Scope Phase 2.1:
- CRUD: list/create/get/update/delete
- AES round-trip: password được encrypt khi save, decrypt được lại
- RBAC: DA bị 403
- Test connection: PostgreSQL thật (DB test container) → success
- Test connection driver unsupported (sqlserver) → success=False rõ ràng

Conftest đã `TRUNCATE users CASCADE` sau mỗi test → connections cũng được dọn
(connections.created_by FK → users.id).
"""
import pytest
import pytest_asyncio
from httpx import AsyncClient
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.security import decrypt_password, encrypt_password, hash_password
from app.models.user import User


# ─── Helpers ─────────────────────────────────────────────────────────────
def _test_db_conninfo() -> dict:
    """Connection info của TEST DB — derive từ TEST_DATABASE_URL thay vì
    hard-code `root@postgres` (chỉ đúng ở dev env; .97 dùng dp_pg_test)."""
    from urllib.parse import urlparse

    u = urlparse(settings.TEST_DATABASE_URL.replace("+asyncpg", ""))
    return {
        "host": u.hostname or "postgres",
        "port": u.port or 5432,
        "database_name": (u.path or "/dataplatform_test").lstrip("/"),
        "username": u.username or "root",
        "password": u.password or "root_password",
    }

@pytest.fixture
def allow_internal_test_db(monkeypatch):
    """The test database lives on the compose network (a private address).
    The SSRF guard rightly blocks it unless allowed; these tests exercise the
    driver, not the guard, so they opt in explicitly."""
    monkeypatch.setattr(settings, "ALLOW_INTERNAL_DB_TEST", True)
    # A successful test fires a catalog crawl at the real Dagster, which then
    # fails on a connection that exists only in the test database.
    from app.services.catalog_service import CatalogService

    async def _no_crawl(self, *args, **kwargs):
        return None

    monkeypatch.setattr(CatalogService, "trigger_refresh_if_stale", _no_crawl)


async def _login(client: AsyncClient, username: str, password: str) -> str:
    res = await client.post(
        "/api/v1/auth/login", json={"username": username, "password": password}
    )
    assert res.status_code == 200, res.text
    return res.json()["access_token"]


async def _admin_token(client: AsyncClient) -> str:
    return await _login(client, "admin", "Admin@123456")


@pytest_asyncio.fixture
async def da_user(db_session: AsyncSession) -> User:
    """DA role — không có quyền connections."""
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


def _mk_payload(name: str = "pg_local", **overrides) -> dict:
    # [C1 2026-05-18] Auto-derive slug from name when not overridden.
    # Tests dùng name ASCII-safe nên simple lowercase + non-alphanum→_.
    import re as _re
    auto_slug = _re.sub(r"[^a-z0-9_]+", "_", name.lower()).strip("_") or "c_test"
    if not auto_slug[0].isalpha():
        auto_slug = "c_" + auto_slug
    base = {
        "name": name,
        "slug": auto_slug[:30],
        "db_type": "postgresql",
        **_test_db_conninfo(),
        "ssl_enabled": False,
        "conn_timeout": 10,
        "max_pool_size": 5,
        "roles": ["source"],
        "description": "Local PG",
    }
    base.update(overrides)
    return base


# ─── AES helper unit (no HTTP) ───────────────────────────────────────────
def test_aes_roundtrip():
    plain = "S3cret#Password!"
    ct, iv = encrypt_password(plain)
    assert isinstance(ct, bytes) and isinstance(iv, bytes)
    assert len(iv) == 12  # AES-GCM IV
    assert ct != plain.encode()
    assert decrypt_password(ct, iv) == plain


# ─── CRUD ────────────────────────────────────────────────────────────────
@pytest.mark.asyncio
async def test_create_connection(client: AsyncClient, admin_user: User):
    token = await _admin_token(client)
    res = await client.post(
        "/api/v1/connections",
        headers={"Authorization": f"Bearer {token}"},
        json=_mk_payload(name="conn_create"),
    )
    assert res.status_code == 201, res.text
    body = res.json()
    assert body["name"] == "conn_create"
    assert body["db_type"] == "postgresql"
    assert body["roles"] == ["source"]
    assert body["last_test_status"] == "untested"
    # KHÔNG được leak password / ciphertext / iv
    assert "password" not in body
    assert "encrypted_password" not in body
    assert "password_iv" not in body


@pytest.mark.asyncio
async def test_create_duplicate_name_conflict(client: AsyncClient, admin_user: User):
    token = await _admin_token(client)
    headers = {"Authorization": f"Bearer {token}"}
    r1 = await client.post("/api/v1/connections", headers=headers, json=_mk_payload("dup"))
    assert r1.status_code == 201, r1.text
    r2 = await client.post("/api/v1/connections", headers=headers, json=_mk_payload("dup"))
    assert r2.status_code == 409
    assert r2.json()["error"]["code"] == "conflict"


@pytest.mark.asyncio
async def test_invalid_db_type_422(client: AsyncClient, admin_user: User):
    token = await _admin_token(client)
    res = await client.post(
        "/api/v1/connections",
        headers={"Authorization": f"Bearer {token}"},
        json=_mk_payload(db_type="redis"),  # không nằm trong DB_TYPES
    )
    assert res.status_code == 422


@pytest.mark.asyncio
@pytest.mark.parametrize("db_type", ["singlestore", "starrocks", "s3", "mongodb"])
async def test_create_unsupported_source_type_rejected(
    client: AsyncClient, admin_user: User, db_type: str
):
    """Only types with a crawler/declared schema and a SeaTunnel generator may
    be created; the UI no longer offers the others either."""
    token = await _admin_token(client)
    res = await client.post(
        "/api/v1/connections",
        headers={"Authorization": f"Bearer {token}"},
        json=_mk_payload(name=f"x_{db_type}", db_type=db_type, port=3306),
    )
    assert res.status_code == 422, res.text
    assert "chưa hỗ trợ tạo" in res.text


@pytest.mark.asyncio
async def test_create_keeps_custom_sink_table_prefix(client: AsyncClient, admin_user: User):
    """The prefix typed on create used to be dropped (the ORM default
    replaced it with the slug)."""
    token = await _admin_token(client)
    res = await client.post(
        "/api/v1/connections",
        headers={"Authorization": f"Bearer {token}"},
        json=_mk_payload(name="billing_prod", sink_table_prefix="billing"),
    )
    assert res.status_code == 201, res.text
    body = res.json()
    assert body["slug"] == "billing_prod"
    assert body["sink_table_prefix"] == "billing"


def test_singlestore_jdbc_codegen_still_available():
    """Existing SingleStore connections keep generating JDBC config."""
    from app.services.codegen._jdbc import jdbc_driver, jdbc_url
    assert jdbc_driver("singlestore") == "com.mysql.cj.jdbc.Driver"
    assert jdbc_url("singlestore", "s2.host", 3306, "memsql") == "jdbc:mysql://s2.host:3306/memsql"


@pytest.mark.asyncio
async def test_list_with_filters(client: AsyncClient, admin_user: User):
    token = await _admin_token(client)
    headers = {"Authorization": f"Bearer {token}"}
    await client.post("/api/v1/connections", headers=headers,
                      json=_mk_payload(name="pg_one", db_type="postgresql"))
    await client.post("/api/v1/connections", headers=headers,
                      json=_mk_payload(name="my_one", db_type="mysql", port=3306))
    await client.post("/api/v1/connections", headers=headers,
                      json=_mk_payload(name="pg_sink", roles=["sink"]))

    # All
    r_all = await client.get("/api/v1/connections", headers=headers)
    assert r_all.status_code == 200
    assert r_all.json()["total"] == 3

    # Filter db_type
    r_pg = await client.get("/api/v1/connections?db_type=postgresql", headers=headers)
    assert r_pg.status_code == 200
    assert all(i["db_type"] == "postgresql" for i in r_pg.json()["items"])
    assert r_pg.json()["total"] == 2

    # Filter role=sink
    r_sink = await client.get("/api/v1/connections?role=sink", headers=headers)
    assert r_sink.status_code == 200
    assert r_sink.json()["total"] == 1
    assert r_sink.json()["items"][0]["name"] == "pg_sink"

    # Search
    r_search = await client.get("/api/v1/connections?search=my_", headers=headers)
    assert r_search.status_code == 200
    assert r_search.json()["total"] == 1


@pytest.mark.asyncio
async def test_update_partial(client: AsyncClient, admin_user: User):
    token = await _admin_token(client)
    headers = {"Authorization": f"Bearer {token}"}
    create = await client.post("/api/v1/connections", headers=headers,
                               json=_mk_payload("to_update"))
    conn_id = create.json()["id"]

    res = await client.put(
        f"/api/v1/connections/{conn_id}",
        headers=headers,
        json={"description": "Updated desc", "roles": ["source", "sink"]},
    )
    assert res.status_code == 200
    body = res.json()
    assert body["description"] == "Updated desc"
    assert sorted(body["roles"]) == ["sink", "source"]
    # Các field khác giữ nguyên
    assert body["host"] == _test_db_conninfo()["host"]


@pytest.mark.asyncio
async def test_update_password_reencrypts(
    client: AsyncClient, admin_user: User, db_session: AsyncSession
):
    """Update password → encrypted_password trong DB phải đổi và decrypt được giá trị mới."""
    from uuid import UUID

    from sqlalchemy import select

    from app.models.connection import Connection

    token = await _admin_token(client)
    headers = {"Authorization": f"Bearer {token}"}
    create = await client.post(
        "/api/v1/connections", headers=headers, json=_mk_payload("pwd_rotate")
    )
    conn_id = UUID(create.json()["id"])

    # Đọc lại từ DB (session khác)
    row = (await db_session.execute(
        select(Connection).where(Connection.id == conn_id)
    )).scalar_one()
    old_ct = bytes(row.encrypted_password)
    assert (
        decrypt_password(old_ct, bytes(row.password_iv))
        == _test_db_conninfo()["password"]
    )

    # Update password
    res = await client.put(
        f"/api/v1/connections/{conn_id}",
        headers=headers,
        json={"password": "NewRotated@456"},
    )
    assert res.status_code == 200

    # Refresh và verify (AsyncSession.expire_all là sync)
    db_session.expire_all()
    row2 = (await db_session.execute(
        select(Connection).where(Connection.id == conn_id)
    )).scalar_one()
    new_ct = bytes(row2.encrypted_password)
    assert new_ct != old_ct
    assert decrypt_password(new_ct, bytes(row2.password_iv)) == "NewRotated@456"


@pytest.mark.asyncio
async def test_delete(client: AsyncClient, admin_user: User):
    token = await _admin_token(client)
    headers = {"Authorization": f"Bearer {token}"}
    create = await client.post("/api/v1/connections", headers=headers,
                               json=_mk_payload("to_delete"))
    conn_id = create.json()["id"]

    del_res = await client.delete(f"/api/v1/connections/{conn_id}", headers=headers)
    assert del_res.status_code == 204

    get_res = await client.get(f"/api/v1/connections/{conn_id}", headers=headers)
    assert get_res.status_code == 404


# ─── RBAC ────────────────────────────────────────────────────────────────
@pytest.mark.asyncio
async def test_rbac_unauthenticated(client: AsyncClient, admin_user: User):
    res = await client.get("/api/v1/connections")
    assert res.status_code == 401


@pytest.mark.asyncio
async def test_rbac_da_forbidden(client: AsyncClient, admin_user: User, da_user: User):
    da_token = await _login(client, "da_user", "Dapass@123")
    headers = {"Authorization": f"Bearer {da_token}"}

    r_list = await client.get("/api/v1/connections", headers=headers)
    assert r_list.status_code == 403

    r_create = await client.post(
        "/api/v1/connections", headers=headers, json=_mk_payload("da_attempt")
    )
    assert r_create.status_code == 403


# ─── Test connection (real driver) ───────────────────────────────────────
@pytest.mark.asyncio
async def test_test_connection_inline_postgres_ok(
    client: AsyncClient, admin_user: User, allow_internal_test_db
):
    """Test thật tới container postgres (đang chạy ở host 'postgres' trong test env)."""
    token = await _admin_token(client)
    payload = {
        "db_type": "postgresql",
        **_test_db_conninfo(),
        "ssl_enabled": False,
        "conn_timeout": 10,
    }
    res = await client.post(
        "/api/v1/connections/test",
        headers={"Authorization": f"Bearer {token}"},
        json=payload,
    )
    assert res.status_code == 200, res.text
    body = res.json()
    assert body["success"] is True
    assert "postgresql" in body["message"].lower() or "kết nối" in body["message"].lower()
    assert body["server_version"] is not None
    assert body["latency_ms"] is not None and body["latency_ms"] >= 0


@pytest.mark.asyncio
async def test_test_connection_inline_wrong_password(
    client: AsyncClient, admin_user: User, allow_internal_test_db
):
    token = await _admin_token(client)
    res = await client.post(
        "/api/v1/connections/test",
        headers={"Authorization": f"Bearer {token}"},
        json={
            "db_type": "postgresql",
            **_test_db_conninfo(),
            "password": "wrong_password",
            "conn_timeout": 5,
        },
    )
    assert res.status_code == 200  # endpoint trả 200 + success=False
    body = res.json()
    assert body["success"] is False
    assert "thất bại" in body["message"].lower() or "fail" in body["message"].lower() \
        or "authentication" in body["message"].lower()


@pytest.mark.asyncio
async def test_test_connection_unsupported_driver(client: AsyncClient, admin_user: User):
    """[2026-06-10] sqlserver đã có pymssql driver, singlestore dùng aiomysql.
    Dùng `mongodb` (chưa có async driver) làm placeholder "chưa hỗ trợ"."""
    token = await _admin_token(client)
    res = await client.post(
        "/api/v1/connections/test",
        headers={"Authorization": f"Bearer {token}"},
        json={
            "db_type": "mongodb",
            "host": "x",
            "port": 27017,
            "database_name": "x",
            "username": "x",
            "password": "x",
        },
    )
    assert res.status_code == 200
    body = res.json()
    assert body["success"] is False
    assert "chưa hỗ trợ" in body["message"] or "not supported" in body["message"].lower()


@pytest.mark.asyncio
async def test_test_connection_by_id_persists_status(
    client: AsyncClient, admin_user: User, allow_internal_test_db
):
    token = await _admin_token(client)
    headers = {"Authorization": f"Bearer {token}"}
    create = await client.post("/api/v1/connections", headers=headers,
                               json=_mk_payload("to_test"))
    conn_id = create.json()["id"]
    assert create.json()["last_test_status"] == "untested"

    test_res = await client.post(f"/api/v1/connections/{conn_id}/test", headers=headers)
    assert test_res.status_code == 200
    assert test_res.json()["success"] is True

    # GET back → last_test_status được update
    get_res = await client.get(f"/api/v1/connections/{conn_id}", headers=headers)
    body = get_res.json()
    assert body["last_test_status"] == "success"
    assert body["last_test_at"] is not None
