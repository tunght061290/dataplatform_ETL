"""Settings saved through one API worker must be what every worker reads next.

[2026-10-09] The API runs six uvicorn workers, each with its own in-process
copy of every settings section. A save invalidated only the worker that
served the PATCH, so the settings page re-read the pre-save copy through
another worker and the form snapped back: admins had to save twice. These
tests replay that by putting a second worker's stale copy back in place.
"""
from __future__ import annotations

import pytest
from httpx import AsyncClient

from app.models.user import User
from app.modules.settings import service as settings_service


async def _headers(client: AsyncClient) -> dict[str, str]:
    response = await client.post(
        "/api/v1/auth/login",
        json={"username": "admin", "password": "Admin@123456"},
    )
    assert response.status_code == 200, response.text
    return {"Authorization": f"Bearer {response.json()['access_token']}"}


def _routing(failure: bool) -> dict:
    return {"routing": {"batch": {"destination_ids": ["ops"], "failure": failure}}}


@pytest.mark.asyncio
async def test_a_worker_holding_the_old_copy_serves_the_saved_one(
    client: AsyncClient, admin_user: User, _no_live_redis: dict
) -> None:
    headers = await _headers(client)
    first = await client.patch("/api/v1/settings/telegram", headers=headers, json={"items": _routing(True)})
    assert first.status_code == 200, first.text

    # Another worker reads the section and keeps it (local copy + Redis payload).
    read = await client.get("/api/v1/settings/telegram", headers=headers)
    assert read.json()["items"]["routing"]["batch"]["failure"] is True
    stale_local = dict(settings_service._LOCAL_CACHE)
    stale_redis = {k: v for k, v in _no_live_redis.items() if not k.endswith(":ver")}
    assert stale_local, "the read should have cached the section"

    saved = await client.patch("/api/v1/settings/telegram", headers=headers, json={"items": _routing(False)})
    assert saved.status_code == 200, saved.text
    assert saved.json()["items"]["routing"]["batch"]["failure"] is False

    # The next GET lands on that other worker, which never saw the PATCH.
    settings_service._LOCAL_CACHE.update(stale_local)
    _no_live_redis.update(stale_redis)
    again = await client.get("/api/v1/settings/telegram", headers=headers)
    assert again.json()["items"]["routing"]["batch"]["failure"] is False
    all_sections = await client.get("/api/v1/settings", headers=headers)
    assert all_sections.json()["telegram"]["items"]["routing"]["batch"]["failure"] is False


@pytest.mark.asyncio
async def test_settings_still_load_when_redis_is_down(
    db_session, monkeypatch: pytest.MonkeyPatch
) -> None:
    svc = settings_service.SettingsService(db_session)
    await svc.upsert_section("telegram", _routing(True))
    await svc.commit()

    async def down(self):
        raise ConnectionError("redis down")

    monkeypatch.setattr(settings_service.SettingsService, "_get_redis", down)
    settings_service._LOCAL_CACHE.clear()
    reader = settings_service.SettingsService(db_session)
    items = await reader._load_section("telegram")
    assert items["routing"]["batch"]["failure"] is True
    # Without a version to compare, the in-process copy is used for its TTL.
    assert (await reader._load_section("telegram")) == items


@pytest.mark.asyncio
async def test_a_write_is_not_cached_before_it_commits(db_session, _no_live_redis: dict) -> None:
    """Other sessions still see the old rows until the commit; caching the
    uncommitted section (as the old upsert did) could publish a value that a
    rollback then discards."""
    writer = settings_service.SettingsService(db_session)
    out = await writer.upsert_section("telegram", _routing(False))
    assert out.items["routing"]["batch"]["failure"] is False
    assert not any(k.startswith("settings:") for k in _no_live_redis)
    assert not settings_service._LOCAL_CACHE
    await writer.commit()
    assert any(k.endswith(":telegram:ver") for k in _no_live_redis)
