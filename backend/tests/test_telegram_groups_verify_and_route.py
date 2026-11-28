"""Telegram groups configured on the settings page must actually receive alerts.

The SR build had no group editor and its "Kiểm tra" button never recorded a
verification, so a deployment configured only through the UI resolved every
destination as unverified and sent nothing. These tests pin the SS behaviour
that replaced it: a successful test stamps the saved group, and each group
receives only the outcomes ticked for it.
"""
from __future__ import annotations

import hashlib

import pytest
from httpx import AsyncClient

from app.models.user import User
from app.modules.notifications.dispatchers import channel_config
from app.modules.settings import api as settings_api
from app.modules.settings.schemas import TestResult


async def _headers(client: AsyncClient) -> dict[str, str]:
    response = await client.post(
        "/api/v1/auth/login",
        json={"username": "admin", "password": "Admin@123456"},
    )
    assert response.status_code == 200, response.text
    return {"Authorization": f"Bearer {response.json()['access_token']}"}


@pytest.mark.asyncio
async def test_successful_test_stamps_the_saved_group(
    client: AsyncClient, admin_user: User, monkeypatch
):
    headers = await _headers(client)
    saved = await client.patch(
        "/api/v1/settings/telegram",
        headers=headers,
        json={"items": {
            "bot_token": "123:abc",
            "destinations": [
                {"id": "ops", "name": "Vận hành", "chat_id": "-100111", "enabled": True},
                {"id": "etl", "name": "ETL", "chat_id": "-100222", "enabled": True},
            ],
        }},
    )
    assert saved.status_code == 200, saved.text

    async def _ok(req):
        return TestResult(ok=True, message="sent")

    monkeypatch.setattr(settings_api, "test_telegram", _ok)
    # The page sends the masked token back; the server restores the saved one.
    res = await client.post(
        "/api/v1/settings/test/telegram",
        headers=headers,
        json={"bot_token": "***", "chat_id": "-100222"},
    )
    assert res.status_code == 200, res.text
    assert res.json()["ok"] is True

    read = await client.get("/api/v1/settings/telegram", headers=headers)
    groups = {g["id"]: g for g in read.json()["items"]["destinations"]}
    expected = hashlib.sha256(b"123:abc|-100222").hexdigest()
    assert groups["etl"]["verified_fingerprint"] == expected
    assert "verified_fingerprint" not in groups["ops"]


@pytest.mark.asyncio
async def test_unsaved_chat_is_not_marked_verified(
    client: AsyncClient, admin_user: User, monkeypatch
):
    headers = await _headers(client)
    await client.patch(
        "/api/v1/settings/telegram",
        headers=headers,
        json={"items": {
            "bot_token": "123:abc",
            "destinations": [{"id": "ops", "name": "Vận hành", "chat_id": "-100111"}],
        }},
    )

    async def _ok(req):
        return TestResult(ok=True, message="sent")

    monkeypatch.setattr(settings_api, "test_telegram", _ok)
    res = await client.post(
        "/api/v1/settings/test/telegram",
        headers=headers,
        json={"bot_token": "***", "chat_id": "-100999"},
    )
    assert "Hãy Lưu rồi Kiểm tra lại" in res.json()["message"]
    read = await client.get("/api/v1/settings/telegram", headers=headers)
    assert "verified_fingerprint" not in read.json()["items"]["destinations"][0]


def _section(token: str = "123:abc") -> dict:
    def fp(chat: str) -> str:
        return hashlib.sha256(f"{token}|{chat}".encode()).hexdigest()

    return {
        "bot_token": token,
        "destinations": [
            {"id": "ops", "name": "Vận hành", "chat_id": "-1", "verified_fingerprint": fp("-1")},
            {"id": "etl", "name": "ETL", "chat_id": "-2", "verified_fingerprint": fp("-2")},
        ],
        "routing": {
            "batch": {
                "destination_ids": ["ops", "etl"],
                "success": True,
                "failure": True,
                "outcomes": {
                    "ops": {"success": False, "failure": True},
                    "etl": {"success": True, "failure": True},
                },
            },
        },
    }


@pytest.mark.asyncio
async def test_each_group_gets_only_its_ticked_outcomes(monkeypatch):
    async def _load(db, section):
        return _section()

    monkeypatch.setattr(channel_config, "_load_section", _load)
    _t, _b, on_failure = await channel_config.resolve_telegram_route(None, "batch", "failure")
    _t, _b, on_success = await channel_config.resolve_telegram_route(None, "batch", "success")
    assert sorted(d.id for d in on_failure) == ["etl", "ops"]
    assert [d.id for d in on_success] == ["etl"]
    assert all(d.verified for d in on_failure)
    assert await channel_config.telegram_route_enabled(None, "batch", "success") is True


@pytest.mark.asyncio
async def test_unconfigured_route_falls_back_to_first_group(monkeypatch):
    async def _load(db, section):
        value = _section()
        value["routing"] = {}
        return value

    monkeypatch.setattr(channel_config, "_load_section", _load)
    _t, _b, dests = await channel_config.resolve_telegram_route(None, "drift", "failure")
    assert [d.id for d in dests] == ["ops"]
