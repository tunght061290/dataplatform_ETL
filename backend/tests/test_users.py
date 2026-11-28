"""User CRUD tests (M9 Admin)."""
import pytest
from httpx import AsyncClient

from app.models.user import User


async def _get_admin_token(client: AsyncClient) -> str:
    res = await client.post(
        "/api/v1/auth/login",
        json={"username": "admin", "password": "Admin@123456"},
    )
    assert res.status_code == 200, res.text
    return res.json()["access_token"]


@pytest.mark.asyncio
async def test_list_users_requires_admin(client: AsyncClient, admin_user: User):
    res = await client.get("/api/v1/users")
    assert res.status_code == 401  # no token

    token = await _get_admin_token(client)
    res = await client.get(
        "/api/v1/users", headers={"Authorization": f"Bearer {token}"}
    )
    assert res.status_code == 200
    body = res.json()
    assert body["total"] >= 1
    assert any(u["username"] == "admin" for u in body["items"])
    for u in body["items"]:
        assert "hashed_password" not in u


@pytest.mark.asyncio
async def test_create_user(client: AsyncClient, admin_user: User):
    token = await _get_admin_token(client)
    res = await client.post(
        "/api/v1/users",
        headers={"Authorization": f"Bearer {token}"},
        json={
            "username": "newuser",
            "email": "newuser@example.com",
            "full_name": "New User",
            "password": "Newpass@123",
            "roles": ["da"],
        },
    )
    assert res.status_code == 201, res.text
    body = res.json()
    assert body["username"] == "newuser"
    assert body["roles"] == ["da"]
    assert "hashed_password" not in body


@pytest.mark.asyncio
async def test_create_user_duplicate_username(client: AsyncClient, admin_user: User):
    token = await _get_admin_token(client)
    payload = {
        "username": "admin",  # đã tồn tại
        "email": "x@example.com",
        "full_name": "X",
        "password": "Newpass@123",
    }
    res = await client.post(
        "/api/v1/users",
        headers={"Authorization": f"Bearer {token}"},
        json=payload,
    )
    assert res.status_code == 409
    assert res.json()["error"]["code"] == "conflict"


@pytest.mark.asyncio
async def test_update_user(client: AsyncClient, admin_user: User):
    token = await _get_admin_token(client)
    # Create user
    create_res = await client.post(
        "/api/v1/users",
        headers={"Authorization": f"Bearer {token}"},
        json={
            "username": "edit_target",
            "email": "edit@example.com",
            "full_name": "Original",
            "password": "Editpass@123",
        },
    )
    user_id = create_res.json()["id"]

    res = await client.put(
        f"/api/v1/users/{user_id}",
        headers={"Authorization": f"Bearer {token}"},
        json={"full_name": "Updated Name", "roles": ["de"]},
    )
    assert res.status_code == 200
    body = res.json()
    assert body["full_name"] == "Updated Name"
    assert body["roles"] == ["de"]


@pytest.mark.asyncio
async def test_role_update_is_immediately_visible_to_target_only(
    client: AsyncClient,
    admin_user: User,
    monkeypatch: pytest.MonkeyPatch,
):
    """Regression: role writes commit before 200 and never leak target state
    into the admin actor's identity.

    The browser cookie belongs to the target while the update uses the admin
    Bearer token.  This reproduces the real two-session transition and also
    verifies Bearer priority over an unrelated cookie.
    """
    admin_token = await _get_admin_token(client)
    create_res = await client.post(
        "/api/v1/users",
        headers={"Authorization": f"Bearer {admin_token}"},
        json={
            "username": "role_target",
            "email": "role-target@example.com",
            "full_name": "Role Target",
            "password": "RoleTarget@123",
            "roles": ["da"],
        },
    )
    assert create_res.status_code == 201, create_res.text
    target_id = create_res.json()["id"]

    target_login = await client.post(
        "/api/v1/auth/login",
        json={"username": "role_target", "password": "RoleTarget@123"},
    )
    assert target_login.status_code == 200, target_login.text

    pushed: list[dict] = []

    async def capture_push(user, **kwargs):
        pushed.append({
            "id": str(user.id),
            "roles": list(user.roles or []),
            **kwargs,
        })

    monkeypatch.setattr(
        "app.api.v1.users.publish_user_access_changed",
        capture_push,
    )
    update_res = await client.put(
        f"/api/v1/users/{target_id}",
        headers={"Authorization": f"Bearer {admin_token}"},
        json={"roles": ["de"]},
    )
    assert update_res.status_code == 200, update_res.text
    assert update_res.json()["roles"] == ["de"]
    assert pushed == [{
        "id": target_id,
        "roles": ["de"],
        "previous_roles": ["da"],
        "reason": "roles_updated",
    }]

    # No logout/re-login and no retry: the target cookie sees the committed
    # role on the very first request.
    target_me = await client.get("/api/v1/users/me")
    assert target_me.status_code == 200, target_me.text
    assert target_me.json()["id"] == target_id
    assert target_me.json()["roles"] == ["de"]
    assert target_me.headers["cache-control"] == "no-store, private"
    assert "Cookie" in target_me.headers["vary"]

    target_modules = await client.get("/api/v1/role-access/me")
    assert target_modules.status_code == 200, target_modules.text
    assert "pipelines" in target_modules.json()["modules"]
    assert target_modules.headers["cache-control"] == "no-store, private"

    # The actor remains admin.  Updating another UUID must never overwrite
    # the current admin profile.
    admin_me = await client.get(
        "/api/v1/users/me",
        headers={"Authorization": f"Bearer {admin_token}"},
    )
    assert admin_me.status_code == 200, admin_me.text
    assert admin_me.json()["id"] == str(admin_user.id)
    assert admin_me.json()["roles"] == ["admin"]


@pytest.mark.asyncio
async def test_update_user_rejects_empty_roles(
    client: AsyncClient,
    admin_user: User,
):
    token = await _get_admin_token(client)
    response = await client.put(
        f"/api/v1/users/{admin_user.id}",
        headers={"Authorization": f"Bearer {token}"},
        json={"roles": []},
    )
    assert response.status_code == 422


@pytest.mark.asyncio
async def test_disable_enable_user(client: AsyncClient, admin_user: User):
    token = await _get_admin_token(client)
    create_res = await client.post(
        "/api/v1/users",
        headers={"Authorization": f"Bearer {token}"},
        json={
            "username": "toggle",
            "email": "toggle@example.com",
            "full_name": "T",
            "password": "Togglepass@1",
        },
    )
    user_id = create_res.json()["id"]

    disable_res = await client.post(
        f"/api/v1/users/{user_id}/disable",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert disable_res.status_code == 200
    assert disable_res.json()["is_active"] is False

    enable_res = await client.post(
        f"/api/v1/users/{user_id}/enable",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert enable_res.status_code == 200
    assert enable_res.json()["is_active"] is True


@pytest.mark.asyncio
async def test_delete_user_hard(client: AsyncClient, admin_user: User):
    """DELETE /users/{id} → hard delete, record không còn trong list."""
    token = await _get_admin_token(client)
    create_res = await client.post(
        "/api/v1/users",
        headers={"Authorization": f"Bearer {token}"},
        json={
            "username": "todelete",
            "email": "todelete@example.com",
            "full_name": "D",
            "password": "Deletepass@1",
        },
    )
    user_id = create_res.json()["id"]

    del_res = await client.delete(
        f"/api/v1/users/{user_id}",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert del_res.status_code == 204

    list_res = await client.get(
        "/api/v1/users",
        headers={"Authorization": f"Bearer {token}"},
    )
    ids = [u["id"] for u in list_res.json()["items"]]
    assert user_id not in ids
