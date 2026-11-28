"""Refresh-token rotation must tolerate simultaneous browser tabs."""
import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from uuid import uuid4

import pytest

from app.core.exceptions import UnauthorizedException
from app.services.auth_service import (
    AuthService,
    _refresh_state_key,
)


class FakeRedis:
    def __init__(self, revoke_before_publish: bool = False):
        self.values: dict[str, str] = {}
        self.revoke_before_publish = revoke_before_publish

    async def get(self, key: str):
        return self.values.get(key)

    async def set(self, key: str, value: str, *, ex=None, nx=False):
        if nx and key in self.values:
            return False
        self.values[key] = value
        return True

    async def setex(self, key: str, _ttl: int, value: str):
        self.values[key] = value

    async def eval(
        self,
        _script: str,
        _numkeys: int,
        key: str,
        expected: str,
        value: str,
        _ttl: int,
    ):
        if self.revoke_before_publish:
            self.values[key] = "1"
        if self.values.get(key) != expected:
            return 0
        self.values[key] = value
        return 1

    async def aclose(self):
        return None


def _service():
    user = SimpleNamespace(id=uuid4(), roles=["admin"], is_active=True)
    repo = SimpleNamespace(get_by_id=AsyncMock(return_value=user))
    return AuthService(repo), user


@pytest.mark.asyncio
async def test_concurrent_refreshes_share_one_rotated_token_pair(engine):
    redis = FakeRedis()
    service, user = _service()
    payload = {"type": "refresh", "sub": str(user.id)}

    with (
        patch(
            "app.services.auth_service.decode_token",
            return_value=payload,
        ),
        patch(
            "app.services.auth_service._get_redis",
            new=AsyncMock(return_value=redis),
        ),
    ):
        first, second = await asyncio.gather(
            service.refresh("old-refresh"),
            service.refresh("old-refresh"),
        )

    assert first["refresh_token"] == second["refresh_token"]
    assert first["access_token"] == second["access_token"]


@pytest.mark.asyncio
async def test_rotated_token_is_rejected_after_grace_window(engine):
    redis = FakeRedis()
    service, user = _service()
    payload = {"type": "refresh", "sub": str(user.id)}

    with (
        patch(
            "app.services.auth_service.decode_token",
            return_value=payload,
        ),
        patch(
            "app.services.auth_service._get_redis",
            new=AsyncMock(return_value=redis),
        ),
    ):
        await service.refresh("old-refresh")
        key = _refresh_state_key("old-refresh")
        state = json.loads(redis.values[key])
        state["grace_until"] = 0
        redis.values[key] = json.dumps(state)

        with pytest.raises(UnauthorizedException):
            await service.refresh("old-refresh")


@pytest.mark.asyncio
async def test_logout_revocation_wins_over_inflight_rotation(engine):
    redis = FakeRedis(revoke_before_publish=True)
    service, user = _service()
    payload = {"type": "refresh", "sub": str(user.id)}

    with (
        patch(
            "app.services.auth_service.decode_token",
            return_value=payload,
        ),
        patch(
            "app.services.auth_service._get_redis",
            new=AsyncMock(return_value=redis),
        ),
    ):
        with pytest.raises(UnauthorizedException):
            await service.refresh("old-refresh")

    assert redis.values[_refresh_state_key("old-refresh")] == "1"
