"""Logout, disable, delete and password changes end sessions at once.

Before: only the refresh token could be revoked; an access token kept working
until it expired (30 min) after logout, after the user was disabled, or after
their password was reset by an admin.
"""
from __future__ import annotations

import pytest

from app.core.security import create_access_token, decode_token
from app.services import token_revocation as tr


class _FakeRedis:
    def __init__(self):
        self.data: dict[str, str] = {}

    async def setex(self, key, _ttl, value):
        self.data[key] = value

    async def get(self, key):
        return self.data.get(key)

    async def aclose(self):
        return None


@pytest.fixture
def redis(monkeypatch):
    fake = _FakeRedis()

    async def _get():
        return fake

    monkeypatch.setattr(tr, "get_auth_redis", _get)
    return fake


def _token(sub="11111111-1111-1111-1111-111111111111"):
    tok = create_access_token({"sub": sub, "roles": ["de"]})
    return tok, decode_token(tok)


@pytest.mark.asyncio
async def test_access_tokens_carry_their_own_nonce():
    _, a = _token()
    _, b = _token()
    assert a["jti"] != b["jti"] and "iat_ts" in a


@pytest.mark.asyncio
async def test_a_logged_out_access_token_is_revoked(redis):
    tok, payload = _token()
    assert not await tr.is_token_revoked(payload, raw_token=tok)
    await tr.blacklist_access_token(tok)
    assert await tr.is_token_revoked(payload, raw_token=tok)
    other_tok, other = _token()
    assert not await tr.is_token_revoked(other, raw_token=other_tok)


@pytest.mark.asyncio
async def test_revoking_a_user_ends_every_token_issued_before(redis):
    tok, payload = _token()
    await tr.revoke_user_tokens(payload["sub"])
    assert await tr.is_token_revoked(payload, raw_token=tok)
    new_tok, fresh = _token()  # issued after the cutoff
    fresh["iat_ts"] = fresh["iat_ts"] + 1
    assert not await tr.is_token_revoked(fresh, raw_token=new_tok)


@pytest.mark.asyncio
async def test_an_unreachable_redis_fails_open(monkeypatch):
    async def _down():
        raise ConnectionError("redis down")

    monkeypatch.setattr(tr, "get_auth_redis", _down)
    _, payload = _token()
    assert not await tr.is_token_revoked(payload)


def test_a_short_aes_key_is_refused(monkeypatch):
    from app.core import security

    monkeypatch.setattr(security.settings, "AES_KEY", "short-key")
    with pytest.raises(ValueError):
        security._aes_key_bytes()
