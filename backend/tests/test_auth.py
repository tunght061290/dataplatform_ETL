"""Auth tests — scenarios theo openspec/specs/auth/spec.md."""
import pytest
from httpx import AsyncClient
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import hash_password
from app.models.user import User


@pytest.mark.asyncio
async def test_login_success(client: AsyncClient, admin_user: User):
    res = await client.post(
        "/api/v1/auth/login",
        json={"username": "admin", "password": "Admin@123456"},
    )
    assert res.status_code == 200, res.text
    data = res.json()
    assert "access_token" in data
    assert "refresh_token" in data
    assert data["token_type"] == "bearer"
    assert data["expires_in"] > 0
    assert data["user"]["username"] == "admin"
    assert "hashed_password" not in data["user"]
    assert data["user"]["roles"] == ["admin"]


@pytest.mark.asyncio
async def test_login_wrong_password(client: AsyncClient, admin_user: User):
    res = await client.post(
        "/api/v1/auth/login",
        # Module 1 P0 audit: password schema min_length=8 — "WRONG" gives 422
        # before auth check; dùng độ dài >=8 để qua validation, vẫn fail auth.
        json={"username": "admin", "password": "WRONG_pw1!"},
    )
    assert res.status_code == 401
    body = res.json()
    assert body["error"]["code"] == "unauthorized"
    assert body["error"]["message"] == "Sai tên đăng nhập hoặc mật khẩu"


@pytest.mark.asyncio
async def test_login_unknown_user(client: AsyncClient, admin_user: User):
    res = await client.post(
        "/api/v1/auth/login",
        json={"username": "ghost", "password": "whatever123"},
    )
    assert res.status_code == 401
    # KHÔNG được tiết lộ user không tồn tại
    assert res.json()["error"]["message"] == "Sai tên đăng nhập hoặc mật khẩu"


@pytest.mark.asyncio
async def test_login_inactive_user(client: AsyncClient, db_session: AsyncSession):
    user = User(
        username="disabled",
        email="disabled@example.com",
        full_name="Disabled",
        hashed_password=hash_password("Test@123456"),
        roles=["da"],
        is_active=False,
    )
    db_session.add(user)
    await db_session.commit()

    res = await client.post(
        "/api/v1/auth/login",
        json={"username": "disabled", "password": "Test@123456"},
    )
    assert res.status_code == 401
    assert res.json()["error"]["message"] == "Tài khoản đã bị vô hiệu hóa"


@pytest.mark.asyncio
async def test_get_me_with_token(client: AsyncClient, admin_user: User):
    login = await client.post(
        "/api/v1/auth/login",
        json={"username": "admin", "password": "Admin@123456"},
    )
    token = login.json()["access_token"]

    res = await client.get(
        "/api/v1/users/me",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert res.status_code == 200
    body = res.json()
    assert body["username"] == "admin"
    assert body["roles"] == ["admin"]
    assert "hashed_password" not in body


@pytest.mark.asyncio
async def test_get_me_without_token(client: AsyncClient):
    res = await client.get("/api/v1/users/me")
    assert res.status_code == 401


@pytest.mark.asyncio
async def test_get_me_invalid_token(client: AsyncClient):
    res = await client.get(
        "/api/v1/users/me",
        headers={"Authorization": "Bearer not.a.valid.token"},
    )
    assert res.status_code == 401
