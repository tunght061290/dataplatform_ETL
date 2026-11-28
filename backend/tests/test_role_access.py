import pytest
from sqlalchemy import delete

from app.core.security import hash_password
from app.models.user import User
from app.modules.role_access.service import DEFAULT_MATRIX, _normalise_matrix
from app.modules.settings.models import SystemSetting


async def _login(client, username: str, password: str) -> None:
    response = await client.post(
        "/api/v1/auth/login",
        json={"username": username, "password": password},
    )
    assert response.status_code == 200, response.text


def test_required_navigation_modules_cannot_be_removed():
    matrix = _normalise_matrix({"da": [], "viewer": ["workspace"]})
    assert matrix["da"] == ["dashboard", "settings"]
    assert matrix["viewer"] == ["workspace", "dashboard", "settings"]


@pytest.mark.asyncio
async def test_role_access_matrix_drives_effective_user_modules(
    client, db_session, admin_user,
):
    analyst = User(
        username="analyst",
        email="analyst@example.com",
        full_name="Analyst",
        hashed_password=hash_password("Analyst@123"),
        roles=["da"],
        is_active=True,
    )
    db_session.add(analyst)
    await db_session.commit()

    try:
        await _login(client, "admin", "Admin@123456")
        current = await client.get("/api/v1/role-access")
        assert current.status_code == 200
        body = current.json()
        assert "viewer" in {role["key"] for role in body["roles"]}
        assert "workspace" in body["matrix"]["da"]

        matrix = {key: list(value) for key, value in DEFAULT_MATRIX.items()}
        matrix["da"].remove("workspace")
        updated = await client.put(
            "/api/v1/role-access",
            json={"matrix": matrix},
        )
        assert updated.status_code == 200, updated.text
        assert "workspace" not in updated.json()["matrix"]["da"]
        # Admin is immutable even if a client submits an incomplete list.
        matrix["admin"] = ["dashboard"]
        updated = await client.put(
            "/api/v1/role-access",
            json={"matrix": matrix},
        )
        assert len(updated.json()["matrix"]["admin"]) == len(body["modules"])

        await _login(client, "analyst", "Analyst@123")
        mine = await client.get("/api/v1/role-access/me")
        assert mine.status_code == 200
        assert "dashboard" in mine.json()["modules"]
        assert "workspace" not in mine.json()["modules"]
        denied = await client.get("/api/v1/role-access")
        assert denied.status_code == 403
    finally:
        await db_session.execute(
            delete(SystemSetting).where(SystemSetting.section == "access")
        )
        await db_session.commit()


@pytest.mark.asyncio
async def test_role_access_rejects_api_incompatible_module(
    client, db_session, admin_user,
):
    try:
        await _login(client, "admin", "Admin@123456")
        invalid = await client.put(
            "/api/v1/role-access",
            json={"matrix": {"da": ["dashboard", "pipelines"]}},
        )
        assert invalid.status_code == 422
        assert "không có API tương thích" in invalid.text
    finally:
        await db_session.execute(
            delete(SystemSetting).where(SystemSetting.section == "access")
        )
        await db_session.commit()
