"""Regression tests for tester requests sent with masked saved secrets."""
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from app.modules.settings.api import _restore_masked_test_secrets
from app.modules.settings.schemas import (
    TestLdapRequest as LdapTestRequest,
    TestSmtpRequest as SmtpTestRequest,
    TestTelegramRequest as TelegramTestRequest,
)
from app.modules.settings.testers import test_ldap as run_ldap_test


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("section", "payload", "mapping", "saved", "field"),
    [
        (
            "smtp",
            SmtpTestRequest(
                host="smtp.internal",
                port=587,
                password="***",
                from_addr="data@example.com",
                to_addr="data@example.com",
            ),
            {"password": "password"},
            {"password": "smtp-secret"},
            "password",
        ),
        (
            "telegram",
            TelegramTestRequest(bot_token="***", chat_id="123"),
            {"bot_token": "bot_token"},
            {"bot_token": "telegram-secret"},
            "bot_token",
        ),
        (
            "ldap",
            LdapTestRequest(
                uri="ldap://directory:389",
                bind_dn="cn=reader",
                bind_password="***",
                user_base_dn="ou=users,dc=example,dc=com",
            ),
            {"bind_password": "bind_password"},
            {"bind_password": "ldap-secret"},
            "bind_password",
        ),
    ],
)
async def test_restore_masked_test_secret(
    section, payload, mapping, saved, field
):
    get_section = AsyncMock(return_value=SimpleNamespace(items=saved))
    with patch(
        "app.modules.settings.api.SettingsService",
        return_value=MagicMock(get_section=get_section),
    ):
        resolved = await _restore_masked_test_secrets(
            section, payload, mapping, MagicMock()
        )

    assert getattr(resolved, field) == next(iter(saved.values()))
    assert getattr(payload, field) == "***"  # request model stays immutable


@pytest.mark.asyncio
async def test_ldap_tester_verifies_certificate_for_both_binds():
    clients = []

    class FakeConnection:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        async def search(self, *_args, **_kwargs):
            return [{"dn": "uid=alice,ou=users,dc=example,dc=com"}]

    class FakeClient:
        def __init__(self, _uri):
            self.cert_policy = None
            clients.append(self)

        def set_cert_policy(self, policy):
            self.cert_policy = policy

        def set_credentials(self, *_args):
            return None

        def connect(self, **_kwargs):
            return FakeConnection()

    fake_bonsai = SimpleNamespace(
        LDAPClient=FakeClient,
        LDAPSearchScope=SimpleNamespace(SUBTREE="subtree"),
    )
    payload = LdapTestRequest(
        uri="ldaps://directory:636",
        bind_dn="cn=reader",
        bind_password="secret",
        user_base_dn="ou=users,dc=example,dc=com",
        cert_policy="demand",
        test_username="alice",
        test_password="alice-secret",
    )

    with patch.dict(sys.modules, {"bonsai": fake_bonsai}):
        result = await run_ldap_test(payload)

    assert result.ok is True
    assert len(clients) == 2
    assert [client.cert_policy for client in clients] == ["demand", "demand"]


@pytest.mark.asyncio
async def test_ldap_tester_rejects_never_policy_in_production():
    fake_bonsai = SimpleNamespace()
    payload = LdapTestRequest(
        uri="ldaps://directory:636",
        bind_dn="cn=reader",
        bind_password="secret",
        user_base_dn="ou=users,dc=example,dc=com",
        cert_policy="never",
    )

    with (
        patch.dict(sys.modules, {"bonsai": fake_bonsai}),
        patch("app.modules.settings.ldap_service.settings.ENVIRONMENT", "production"),
    ):
        result = await run_ldap_test(payload)

    assert result.ok is False
    assert "không được phép" in result.message


@pytest.mark.asyncio
async def test_telegram_route_unsaved_chat_id_uses_model_copy_update():
    from app.modules.settings.api import test_telegram_route
    from app.modules.settings.schemas import TestResult

    payload = TelegramTestRequest(bot_token="123:abc", chat_id="-100999")
    svc = MagicMock(
        get_section=AsyncMock(return_value=SimpleNamespace(items={"bot_token": "123:abc", "destinations": []}))
    )
    with (
        patch("app.modules.settings.api.SettingsService", return_value=svc),
        patch(
            "app.modules.settings.api.test_telegram",
            AsyncMock(return_value=TestResult(ok=True, message="ok", details={})),
        ),
    ):
        res = await test_telegram_route(payload, _=MagicMock(), db=MagicMock())

    assert res.ok is True
    assert "chưa trùng bản đã lưu" in res.message
