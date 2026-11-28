"""Admin-defined roles: creation rules, inheritance, and menu narrowing.

The load-bearing case is `test_custom_role_inherits_base_role_at_guards`: a new
role key is unknown to every endpoint guard, so without inheritance it would
show its menus and then refuse every call behind them.
"""
import pytest
import pytest_asyncio
from httpx import AsyncClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.user import User
from app.modules.role_access import service as role_service


@pytest_asyncio.fixture(autouse=True)
async def _clean_custom_roles(db_session: AsyncSession):
    """Custom roles outlive the users TRUNCATE."""
    yield
    await db_session.execute(text("TRUNCATE TABLE custom_roles CASCADE"))
    await db_session.commit()


async def _admin_token(client: AsyncClient) -> str:
    res = await client.post(
        "/api/v1/auth/login",
        json={"username": "admin", "password": "Admin@123456"},
    )
    assert res.status_code == 200, res.text
    return res.json()["access_token"]


async def _create(client: AsyncClient, token: str, **overrides):
    payload = {
        "key": "de_1",
        "label": "DE hạn chế",
        "base_role": "de",
        "modules": ["dashboard", "connections", "pipelines"],
    }
    payload.update(overrides)
    return await client.post(
        "/api/v1/role-access/custom-roles",
        json=payload,
        headers={"Authorization": f"Bearer {token}"},
    )


@pytest.mark.asyncio
async def test_create_custom_role_keeps_only_chosen_modules(
    client: AsyncClient, admin_user: User
):
    token = await _admin_token(client)
    res = await _create(client, token)
    assert res.status_code == 201, res.text

    body = res.json()
    assert body["key"] == "de_1"
    assert body["base_role"] == "de"
    # `settings` is force-added: without it the account cannot reach its own
    # profile or change its password.
    assert set(body["modules"]) == {
        "dashboard",
        "connections",
        "pipelines",
        "settings",
    }
    assert "transform" not in body["modules"]


@pytest.mark.asyncio
async def test_custom_role_inherits_base_role_at_guards(
    client: AsyncClient, admin_user: User, db_session: AsyncSession
):
    token = await _admin_token(client)
    assert (await _create(client, token)).status_code == 201

    # A guard declared as require_roles("admin", "de") must accept de_1.
    resolved = await role_service.resolve_effective_roles(db_session, ["de_1"])
    assert resolved == ["de_1", "de"]
    # And must NOT invent access the base role never had.
    assert "admin" not in resolved


@pytest.mark.asyncio
async def test_role_created_by_another_worker_is_honoured(
    client: AsyncClient, admin_user: User, db_session: AsyncSession
):
    """The API runs several uvicorn workers. A role written by one of them must
    be usable by all of them, so resolution reads the database rather than a
    per-process cache that only the writing worker would have refreshed."""
    from app.models.custom_role import CustomRole

    # Insert directly: nothing in this process was told the role now exists.
    db_session.add(
        CustomRole(
            key="ops_oncall",
            label="Trực ca",
            base_role="de",
            modules=["dashboard", "pipelines", "settings"],
        )
    )
    await db_session.commit()

    resolved = await role_service.resolve_effective_roles(db_session, ["ops_oncall"])
    assert resolved == ["ops_oncall", "de"]
    assert "ops_oncall" in await role_service.known_role_keys(db_session)


@pytest.mark.asyncio
async def test_profile_exposes_effective_roles_for_the_ui(
    client: AsyncClient, admin_user: User, db_session: AsyncSession
):
    """The UI gates menus and buttons on this; `roles` alone hides screens the
    custom role is entitled to."""
    from app.core.security import hash_password

    token = await _admin_token(client)
    assert (await _create(client, token)).status_code == 201

    holder = User(
        username="vanhanh",
        email="vanhanh@example.com",
        full_name="Nguyen Van Hanh",
        hashed_password=hash_password("Hanh@123456"),
        roles=["de_1"],
        is_active=True,
    )
    db_session.add(holder)
    await db_session.commit()

    res = await client.post(
        "/api/v1/auth/login",
        json={"username": "vanhanh", "password": "Hanh@123456"},
    )
    holder_token = res.json()["access_token"]

    res = await client.get(
        "/api/v1/users/me", headers={"Authorization": f"Bearer {holder_token}"}
    )
    assert res.status_code == 200, res.text
    body = res.json()
    assert body["roles"] == ["de_1"]
    assert body["effective_roles"] == ["de_1", "de"]

    # And the guard actually lets the request through end to end.
    res = await client.get(
        "/api/v1/connections", headers={"Authorization": f"Bearer {holder_token}"}
    )
    assert res.status_code == 200, res.text


@pytest.mark.asyncio
async def test_custom_role_is_assignable_to_a_user(
    client: AsyncClient, admin_user: User
):
    token = await _admin_token(client)
    assert (await _create(client, token)).status_code == 201

    res = await client.post(
        "/api/v1/users",
        json={
            "username": "vanhanh",
            "email": "vanhanh@example.com",
            "full_name": "Nguyen Van Hanh",
            "password": "Hanh@123456",
            "roles": ["de_1"],
        },
        headers={"Authorization": f"Bearer {token}"},
    )
    assert res.status_code == 201, res.text
    assert res.json()["roles"] == ["de_1"]


@pytest.mark.asyncio
async def test_menu_for_custom_role_is_narrowed(
    client: AsyncClient, admin_user: User, db_session: AsyncSession
):
    token = await _admin_token(client)
    assert (await _create(client, token)).status_code == 201

    holder = User(
        username="vanhanh",
        email="vanhanh@example.com",
        full_name="Nguyen Van Hanh",
        hashed_password=admin_user.hashed_password,
        roles=["de_1"],
        is_active=True,
    )
    db_session.add(holder)
    await db_session.commit()

    modules = await role_service.modules_for_user(db_session, holder)
    assert modules == ["dashboard", "connections", "pipelines", "settings"]
    # The base role can see these; the custom role deliberately cannot.
    assert "transform" not in modules
    assert "monitoring" not in modules


@pytest.mark.asyncio
async def test_rejects_builtin_key_collision(client: AsyncClient, admin_user: User):
    token = await _admin_token(client)
    res = await _create(client, token, key="de")
    assert res.status_code == 400
    assert "dựng sẵn" in res.json()["detail"]


@pytest.mark.asyncio
async def test_rejects_inheriting_admin(client: AsyncClient, admin_user: User):
    token = await _admin_token(client)
    res = await _create(client, token, key="super_x", base_role="admin")
    assert res.status_code == 400
    assert "Vai trò nền không hợp lệ" in res.json()["detail"]


@pytest.mark.asyncio
async def test_rejects_module_the_base_role_cannot_serve(
    client: AsyncClient, admin_user: User
):
    token = await _admin_token(client)
    # `pipelines` serves admin/de only, so a da-based role would show a menu
    # whose API answers 403 — the cosmetic-toggle trap the matrix warns about.
    res = await _create(client, token, base_role="da", modules=["pipelines"])
    assert res.status_code == 400
    assert "pipelines" in res.json()["detail"]


@pytest.mark.asyncio
async def test_duplicate_key_rejected(client: AsyncClient, admin_user: User):
    token = await _admin_token(client)
    assert (await _create(client, token)).status_code == 201
    res = await _create(client, token)
    assert res.status_code == 400
    assert "đã tồn tại" in res.json()["detail"]


@pytest.mark.asyncio
async def test_delete_blocked_while_assigned(
    client: AsyncClient, admin_user: User, db_session: AsyncSession
):
    token = await _admin_token(client)
    assert (await _create(client, token)).status_code == 201

    holder = User(
        username="vanhanh",
        email="vanhanh@example.com",
        full_name="Nguyen Van Hanh",
        hashed_password=admin_user.hashed_password,
        roles=["de_1"],
        is_active=True,
    )
    db_session.add(holder)
    await db_session.commit()

    res = await client.delete(
        "/api/v1/role-access/custom-roles/de_1",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert res.status_code == 409
    assert "vanhanh" in res.json()["detail"]


@pytest.mark.asyncio
async def test_delete_succeeds_when_unassigned(
    client: AsyncClient, admin_user: User, db_session: AsyncSession
):
    token = await _admin_token(client)
    assert (await _create(client, token)).status_code == 201

    res = await client.delete(
        "/api/v1/role-access/custom-roles/de_1",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert res.status_code == 204
    # The inherited builtin goes with it — no lingering grant.
    assert await role_service.resolve_effective_roles(db_session, ["de_1"]) == ["de_1"]


@pytest.mark.asyncio
async def test_non_admin_cannot_manage_roles(
    client: AsyncClient, admin_user: User, db_session: AsyncSession
):
    from app.core.security import hash_password

    engineer = User(
        username="kysu",
        email="kysu@example.com",
        full_name="Ky Su",
        hashed_password=hash_password("Kysu@123456"),
        roles=["de"],
        is_active=True,
    )
    db_session.add(engineer)
    await db_session.commit()

    res = await client.post(
        "/api/v1/auth/login",
        json={"username": "kysu", "password": "Kysu@123456"},
    )
    token = res.json()["access_token"]
    res = await _create(client, token)
    assert res.status_code == 403
