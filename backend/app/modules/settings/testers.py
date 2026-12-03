"""Connection testers — Sprint G3.

Pure async, never raise. Return TestResult{ok,message,detail}.
"""
from __future__ import annotations

import asyncio
from email.message import EmailMessage
from typing import Any

import httpx
import structlog

from .schemas import (
    TestLdapRequest,
    TestResult,
    TestSmtpRequest,
    TestTelegramRequest,
)

logger = structlog.get_logger(__name__)


async def test_smtp(req: TestSmtpRequest) -> TestResult:
    try:
        import aiosmtplib
    except ImportError:
        return TestResult(ok=False, message="aiosmtplib chưa cài")

    try:
        msg = EmailMessage()
        msg["From"] = req.from_addr
        msg["To"] = req.to_addr
        msg["Subject"] = "ETL Hub — SMTP test"
        msg.set_content("Đây là email kiểm tra cấu hình SMTP.")

        kwargs: dict[str, Any] = {"hostname": req.host, "port": req.port}
        if req.use_tls:
            kwargs["start_tls"] = True
        if req.user:
            kwargs["username"] = req.user
        if req.password:
            kwargs["password"] = req.password
        await aiosmtplib.send(msg, timeout=10, **kwargs)
        return TestResult(ok=True, message=f"Đã gửi tới {req.to_addr}")
    except Exception as e:  # noqa: BLE001
        return TestResult(ok=False, message=f"SMTP lỗi: {type(e).__name__}: {e}")


async def test_telegram(req: TestTelegramRequest) -> TestResult:
    # Test phải chứng minh bot thực sự gửi được message, không chỉ nhìn thấy
    # chat. Đây cũng chính là quyền mà HRM notification cần khi chạy thật.
    url = f"https://api.telegram.org/bot{req.bot_token}/sendMessage"
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            r = await client.post(
                url,
                json={
                    "chat_id": req.chat_id,
                    "text": "✅ ETL Hub: gửi thử Telegram thành công. Nhóm đã sẵn sàng nhận thông báo vận hành.",
                    "disable_web_page_preview": True,
                },
            )
            data = r.json() if r.content else {}
            if r.status_code == 200 and data.get("ok"):
                return TestResult(
                    ok=True,
                    message="Đã gửi tin nhắn thử tới Telegram",
                    detail={
                        "message_id": data.get("result", {}).get("message_id"),
                    },
                )
            return TestResult(
                ok=False,
                message=f"Telegram trả lỗi: {data.get('description') or r.status_code}",
                detail=data,
            )
    except Exception as e:  # noqa: BLE001
        return TestResult(ok=False, message=f"Telegram lỗi: {type(e).__name__}: {e}")


async def test_ldap(req: TestLdapRequest) -> TestResult:
    try:
        import bonsai
    except ImportError:
        return TestResult(
            ok=False, message="bonsai chưa cài. Rebuild image với requirements mới."
        )

    try:
        # Keep the tester on the same certificate policy as real LDAP auth.
        # In production `_resolve_cert_policy` rejects `never`, so an operator
        # cannot receive a false-positive test over a MITM-able connection.
        from .ldap_service import _resolve_cert_policy

        cert_policy = _resolve_cert_policy({"cert_policy": req.cert_policy})
        client = bonsai.LDAPClient(req.uri)
        if req.use_tls:
            client.set_cert_policy(cert_policy)
        client.set_credentials("SIMPLE", req.bind_dn, req.bind_password)
        async with client.connect(is_async=True, timeout=10) as conn:
            # Probe search
            user_filter = "(objectClass=*)"
            if req.test_username:
                user_filter = req.user_filter.replace("{username}", req.test_username)
            results = await conn.search(
                req.user_base_dn,
                bonsai.LDAPSearchScope.SUBTREE,
                user_filter,
                attrlist=["dn", "cn", "mail"],
                limit=5,
            )
            detail: dict[str, Any] = {
                "matched": len(results),
                "samples": [str(r.get("dn")) for r in results[:3]],
            }

            # Optional credential check
            if req.test_username and req.test_password and results:
                user_dn = str(results[0].get("dn"))
                user_client = bonsai.LDAPClient(req.uri)
                if req.use_tls:
                    user_client.set_cert_policy(cert_policy)
                user_client.set_credentials("SIMPLE", user_dn, req.test_password)
                try:
                    async with user_client.connect(is_async=True, timeout=10):
                        detail["bind_user"] = "ok"
                except Exception as e:  # noqa: BLE001
                    detail["bind_user"] = f"failed: {e}"
                    return TestResult(
                        ok=False,
                        message=f"Bind user thất bại: {e}",
                        detail=detail,
                    )

            return TestResult(ok=True, message="LDAP OK", detail=detail)
    except Exception as e:  # noqa: BLE001
        return TestResult(ok=False, message=f"LDAP lỗi: {type(e).__name__}: {e}")
