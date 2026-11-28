"""Audit middleware — Sprint G1 enhanced.

Logs structlog for every request (low-cost) and additionally persists key
events (AUTH_LOGIN, AUTH_LOGIN_FAILED, QUERY_EXECUTE, AUTH_LOGOUT) to
audit_logs via AuditService.

NEVER blocks/raises — failures are logged.
"""
from __future__ import annotations

import time
from typing import Callable

import structlog
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import Response

from app.core.database import AsyncSessionLocal
from app.core.request_ip import get_client_ip
from app.modules.audit.event_catalog import EVENT_LOOKUP
from app.modules.audit.schemas import CreateAuditLog
from app.modules.audit.service import AuditService

logger = structlog.get_logger("audit")


# Map (method, path-prefix) → audit event_type, status_from_http
import re

# (method, compiled-regex on path, event_type)
# Rule matching: re.match so the regex anchors at start; use `.*` or specific
# segments to handle UUIDs in path.
_AUDIT_RULES: list[tuple[str, re.Pattern[str], str]] = [
    ("POST", re.compile(r"^/api/v1/auth/login(/|$)"), "AUTH_LOGIN"),
    ("POST", re.compile(r"^/api/v1/auth/logout(/|$)"), "AUTH_LOGOUT"),
    ("POST", re.compile(r"^/api/v1/auth/refresh(/|$)"), "AUTH_TOKEN_REFRESH"),
    ("POST", re.compile(r"^/api/v1/auth/ldap/login(/|$)"), "AUTH_LDAP_LOGIN"),
    # Module 11 P0-5 audit 2026-05-19: success-path QUERY_EXECUTE giờ emit ở
    # service layer (kèm resource_id=query_history.id). Middleware vẫn giữ rule
    # cho failure path (4xx/5xx) — service không reach commit nên không emit;
    # mapping `_failure_event_for` chuyển sang QUERY_EXECUTE_FAILED. Logic
    # dedupe: middleware skip event_type=QUERY_EXECUTE khi status<400 ở
    # `_maybe_audit` bên dưới.
    ("POST", re.compile(r"^/api/v1/query/execute(/|$)"), "QUERY_EXECUTE"),
    ("POST", re.compile(r"^/api/v1/query/export(/|$)"), "QUERY_EXPORT_RESULT"),
    # User self-change password
    ("PUT", re.compile(r"^/api/v1/users/me/password$"), "AUTH_PASSWORD_CHANGE"),
    # ── Admin user CRUD — Module 10 P0-2 2026-05-19 (NHNN TT09 §6.2) ─────
    # User CRUD audit rules. More-specific routes (password, enable/disable)
    # MUST come before generic PUT/DELETE/{uuid} so they aren't shadowed.
    ("POST", re.compile(r"^/api/v1/users/[0-9a-f-]{36}/password$"), "ADMIN_USER_RESET_PASSWORD"),
    ("POST", re.compile(r"^/api/v1/users/[0-9a-f-]{36}/(enable|disable)$"), "ADMIN_USER_UPDATE"),
    ("POST", re.compile(r"^/api/v1/users/?$"), "ADMIN_USER_CREATE"),
    ("PUT", re.compile(r"^/api/v1/users/[0-9a-f-]{36}$"), "ADMIN_USER_UPDATE"),
    ("DELETE", re.compile(r"^/api/v1/users/[0-9a-f-]{36}$"), "ADMIN_USER_DELETE"),
    # ── Governance ops — Gap fix 2026-05-17 ───────────────────────────────
    # Catalog asset metadata
    ("PATCH", re.compile(r"^/api/v1/catalog/assets/.+/description$"), "ASSET_DESCRIPTION_CHANGE"),
    ("PATCH", re.compile(r"^/api/v1/catalog/assets/.+/tier$"), "ASSET_TIER_CHANGE"),
    ("PATCH", re.compile(r"^/api/v1/catalog/assets/.+/ownership$"), "ASSET_OWNER_CHANGE"),
    # Column tags
    ("POST", re.compile(r"^/api/v1/catalog/assets/.+/columns/[^/]+/tags$"), "COLUMN_TAG_ADD"),
    ("DELETE", re.compile(r"^/api/v1/catalog/assets/.+/columns/[^/]+/tags/.+$"), "COLUMN_TAG_REMOVE"),
    # Glossary — IMPORTANT: more-specific `/status` + `/move` routes MUST come before catch-all PATCH
    ("PATCH", re.compile(r"^/api/v1/catalog/glossary/terms/.+/status$"), "GLOSSARY_STATUS_CHANGE"),
    ("PATCH", re.compile(r"^/api/v1/catalog/glossary/terms/.+/move$"), "GLOSSARY_MOVE"),
    ("POST", re.compile(r"^/api/v1/catalog/glossary/terms/?$"), "GLOSSARY_CREATE"),
    ("PATCH", re.compile(r"^/api/v1/catalog/glossary/terms/.+$"), "GLOSSARY_UPDATE"),
    ("DELETE", re.compile(r"^/api/v1/catalog/glossary/terms/.+$"), "GLOSSARY_DELETE"),
    # Domain CRUD (banking biz buckets)
    ("POST", re.compile(r"^/api/v1/catalog/domains/?$"), "DOMAIN_CREATE"),
    ("PATCH", re.compile(r"^/api/v1/catalog/domains/[^/]+$"), "DOMAIN_UPDATE"),
    ("DELETE", re.compile(r"^/api/v1/catalog/domains/[^/]+$"), "DOMAIN_DELETE"),
    # DQ rules — `/enable` and `/run` more-specific than `{rule_id}` catch-all
    ("PATCH", re.compile(r"^/api/v1/dq/rules/[^/]+/enable$"), "DQ_RULE_TOGGLE"),
    ("POST", re.compile(r"^/api/v1/dq/rules/[^/]+/run$"), "DQ_RULE_RUN"),
    ("POST", re.compile(r"^/api/v1/dq/rules/run-asset$"), "DQ_RULE_RUN"),
    ("POST", re.compile(r"^/api/v1/dq/rules/?$"), "DQ_RULE_CREATE"),
    ("PATCH", re.compile(r"^/api/v1/dq/rules/[^/]+$"), "DQ_RULE_UPDATE"),
    ("DELETE", re.compile(r"^/api/v1/dq/rules/[^/]+$"), "DQ_RULE_DELETE"),
    # Pipelines (batch) — CDC pipelines already audited via service-layer log_event.
    # Module 4 P0-2 2026-05-19: thêm trigger + cancel cho NHNN TT09 compliance
    # (ai đã start/stop pipeline cấp credential nào). More-specific routes ordered
    # before generic POST `/pipelines` so /trigger and /cancel aren't mis-classified.
    # [M1a Source Readiness — mig 057] CRUD audit cho readiness checks.
    # More-specific routes (.../validate-sql, .../{check_id}) ordered BEFORE
    # generic POST `/pipelines/{id}/readiness-checks` để khỏi mis-classify.
    # validate-sql là probe-only, KHÔNG log (high-frequency editor probe; nó
    # không thay đổi state → không cần audit).
    ("PATCH", re.compile(r"^/api/v1/pipelines/[0-9a-f-]{36}/readiness-checks/[0-9a-f-]{36}$"), "READINESS_CHECK_UPDATE"),
    ("DELETE", re.compile(r"^/api/v1/pipelines/[0-9a-f-]{36}/readiness-checks/[0-9a-f-]{36}$"), "READINESS_CHECK_DELETE"),
    ("POST", re.compile(r"^/api/v1/pipelines/[0-9a-f-]{36}/readiness-checks/?$"), "READINESS_CHECK_CREATE"),
    ("POST", re.compile(r"^/api/v1/pipelines/[0-9a-f-]{36}/trigger$"), "PIPELINE_TRIGGER"),
    ("POST", re.compile(r"^/api/v1/pipelines/[0-9a-f-]{36}/runs/[0-9a-f-]{36}/cancel$"), "PIPELINE_RUN_CANCEL"),
    ("POST", re.compile(r"^/api/v1/pipelines/?$"), "PIPELINE_CREATE"),
    ("PUT", re.compile(r"^/api/v1/pipelines/[0-9a-f-]{36}$"), "PIPELINE_UPDATE"),
    ("DELETE", re.compile(r"^/api/v1/pipelines/[0-9a-f-]{36}$"), "PIPELINE_DELETE"),
    # Connection credential ops — Module 3 P0-2 2026-05-19 (NHNN TT09).
    # Test endpoints come BEFORE generic POST `/connections` so /test isn't
    # mis-classified as CREATE. Inline test (no id) vs id-bound test split
    # into separate event types.
    # Transform models — Module 5 P0-4 2026-05-19 (NHNN TT09).
    # DDL-like model lifecycle ops + schedule edits. More-specific /schedule
    # comes BEFORE generic PATCH so SCHEDULE event_type isn't shadowed by UPDATE.
    ("PATCH", re.compile(r"^/api/v1/transform/models/[0-9a-f-]{36}/schedule$"), "TRANSFORM_SCHEDULE"),
    ("POST", re.compile(r"^/api/v1/transform/models/?$"), "TRANSFORM_CREATE"),
    ("PUT", re.compile(r"^/api/v1/transform/models/[0-9a-f-]{36}/sql$"), "TRANSFORM_UPDATE"),
    ("PUT", re.compile(r"^/api/v1/transform/models/[0-9a-f-]{36}$"), "TRANSFORM_UPDATE"),
    ("PATCH", re.compile(r"^/api/v1/transform/models/[0-9a-f-]{36}(/.*)?$"), "TRANSFORM_UPDATE"),
    ("DELETE", re.compile(r"^/api/v1/transform/models/[0-9a-f-]{36}$"), "TRANSFORM_DELETE"),
    ("POST", re.compile(r"^/api/v1/connections/test$"), "CONNECTION_TEST_INLINE"),
    ("POST", re.compile(r"^/api/v1/connections/[0-9a-f-]{36}/test$"), "CONNECTION_TEST"),
    ("POST", re.compile(r"^/api/v1/connections/?$"), "CONNECTION_CREATE"),
    ("PUT", re.compile(r"^/api/v1/connections/[0-9a-f-]{36}$"), "CONNECTION_UPDATE"),
    ("DELETE", re.compile(r"^/api/v1/connections/[0-9a-f-]{36}$"), "CONNECTION_DELETE"),
    # Alert rules — Module 8 P0-3 2026-05-19 (NHNN TT09). ENABLE/DISABLE
    # event_types are emitted explicitly by service layer when `enabled`
    # field changes (PATCH body inspection); middleware here covers the
    # generic create/update/delete + acknowledge cases.
    ("POST", re.compile(r"^/api/v1/monitoring/incidents/[0-9a-f-]{36}/acknowledge$"), "ALERT_INCIDENT_ACKNOWLEDGE"),
    ("POST", re.compile(r"^/api/v1/monitoring/rules/?$"), "ALERT_RULE_CREATE"),
    ("PATCH", re.compile(r"^/api/v1/monitoring/rules/[0-9a-f-]{36}$"), "ALERT_RULE_UPDATE"),
    ("DELETE", re.compile(r"^/api/v1/monitoring/rules/[0-9a-f-]{36}$"), "ALERT_RULE_DELETE"),
    # Notifications — Module 9 P0-4 2026-05-19 (NHNN TT09 D-009).
    # Middleware-level mapping covers generic PATCH/POST routes; the
    # NOTIFICATION_PAUSE specialization is emitted explicitly by service when
    # `paused` flips false→true (matches Module 8 alert ENABLE/DISABLE pattern).
    ("POST", re.compile(r"^/api/v1/notifications/telegram/request-verify$"), "NOTIFICATION_TELEGRAM_VERIFY_REQUEST"),
    ("POST", re.compile(r"^/api/v1/notifications/telegram/verify$"), "NOTIFICATION_TELEGRAM_VERIFY"),
    ("PATCH", re.compile(r"^/api/v1/notifications/subscription$"), "NOTIFICATION_PREFERENCE_UPDATE"),
]


# [BUG-FIX 2026-05-16] Dùng `get_client_ip` để chỉ tin X-Forwarded-For khi
# peer nằm trong `settings.TRUSTED_PROXIES`. Tránh client tự inject XFF
# để che dấu trong audit log (vi phạm yêu cầu compliance bank/healthcare).
def _client_ip(request: Request) -> str | None:
    return get_client_ip(request)


def _match_rule(method: str, path: str) -> str | None:
    for m, pattern, event_type in _AUDIT_RULES:
        if method == m and pattern.match(path):
            return event_type
    return None


def _failure_event_for(event_type: str) -> str:
    """For login events, map success→failure variant."""
    if event_type == "AUTH_LOGIN":
        return "AUTH_LOGIN_FAILED"
    if event_type == "AUTH_LDAP_LOGIN":
        return "AUTH_LDAP_LOGIN_FAILED"
    if event_type == "QUERY_EXECUTE":
        return "QUERY_EXECUTE_FAILED"
    return event_type


class AuditMiddleware(BaseHTTPMiddleware):
    """Log mỗi HTTP request: method, path, status, duration, client_ip."""

    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        start = time.perf_counter()
        client_ip = _client_ip(request)
        user_agent = request.headers.get("user-agent")
        try:
            response: Response = await call_next(request)
        except Exception:
            duration_ms = (time.perf_counter() - start) * 1000
            logger.exception(
                "request_error",
                method=request.method,
                path=request.url.path,
                duration_ms=round(duration_ms, 2),
                client_ip=client_ip,
            )
            await self._maybe_audit(
                request, status_code=500, duration_ms=duration_ms,
                client_ip=client_ip, user_agent=user_agent, errored=True,
            )
            raise

        duration_ms = (time.perf_counter() - start) * 1000
        logger.info(
            "request",
            method=request.method,
            path=request.url.path,
            status=response.status_code,
            duration_ms=round(duration_ms, 2),
            client_ip=client_ip,
        )

        await self._maybe_audit(
            request,
            status_code=response.status_code,
            duration_ms=duration_ms,
            client_ip=client_ip,
            user_agent=user_agent,
            errored=False,
        )
        return response

    async def _maybe_audit(
        self,
        request: Request,
        *,
        status_code: int,
        duration_ms: float,
        client_ip: str | None,
        user_agent: str | None,
        errored: bool,
    ) -> None:
        event_type = _match_rule(request.method, request.url.path)
        if event_type is None:
            return

        is_failure = errored or status_code >= 400
        if is_failure:
            event_type = _failure_event_for(event_type)
        # Module 11 P0-5 audit 2026-05-19: success QUERY_EXECUTE giờ emit từ
        # service layer (kèm resource_id=query_history.id). Skip middleware-side
        # emit để tránh duplicate audit_log row. Failure path (QUERY_EXECUTE_FAILED)
        # vẫn đi qua middleware vì service raise trước khi commit ở success branch.
        if event_type == "QUERY_EXECUTE" and not is_failure:
            return
        if event_type not in EVENT_LOOKUP:
            return

        # Best-effort: read auth user attached by middleware/dependency, else None.
        # Prefer snapshot fields (set by `get_current_user` in core.permissions)
        # because the ORM instance is detached once the request session closes
        # — accessing user.id then raises DetachedInstanceError. The snapshot
        # is plain values so it survives session teardown.
        user_id = getattr(request.state, "current_user_id", None)
        username = getattr(request.state, "current_username", None)
        user_roles = getattr(request.state, "current_user_roles", None)
        if user_id is None and username is None:
            user = getattr(request.state, "current_user", None)
            if user is not None:
                try:
                    user_id = getattr(user, "id", None)
                    username = getattr(user, "username", None)
                    user_roles = list(getattr(user, "roles", []) or [])
                except Exception:  # noqa: BLE001
                    # Detached instance — give up and log without user.
                    user_id = None
                    username = None
                    user_roles = None

        # for AUTH_LOGIN, body may carry username — best-effort cached on state
        if username is None and event_type.startswith("AUTH_LOGIN"):
            username = getattr(request.state, "audit_login_username", None)

        try:
            async with AsyncSessionLocal() as db:
                svc = AuditService(db)
                await svc.log(
                    CreateAuditLog(
                        event_type=event_type,
                        status="failure" if is_failure else "success",
                        user_id=user_id,
                        username=username,
                        user_roles=user_roles,
                        client_ip=client_ip,
                        user_agent=user_agent,
                        http_method=request.method,
                        http_path=request.url.path,
                        http_status=status_code,
                        duration_ms=duration_ms,
                    )
                )
                await db.commit()
        except Exception:  # noqa: BLE001
            logger.exception("audit_middleware_persist_failed", event_type=event_type)
