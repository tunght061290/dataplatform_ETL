"""Settings API — Sprint G3.

Endpoints:
  GET    /settings                       — list all sections (mask secrets)
  GET    /settings/{section}             — one section (mask secrets)
  PATCH  /settings/{section}             — upsert items in section (admin)
  POST   /settings/test/smtp             — test SMTP
  POST   /settings/test/telegram         — test Telegram
  POST   /settings/test/llm              — test LLM
  POST   /settings/test/ldap             — test LDAP
  GET    /public/branding                — branding for login page (no auth)

  POST   /auth/ldap/login                — LDAP-backed login (returns JWT)
"""

import hashlib
import uuid
from datetime import datetime, timezone

import structlog
from fastapi import APIRouter, Depends, File, HTTPException, Request, Response, UploadFile, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings as cfg
from app.core.cookie_auth import set_auth_cookies
from app.core.database import get_db
from app.core.permissions import require_roles
from app.core.security import create_access_token, create_refresh_token
from app.middleware.rate_limit import limiter
from app.models.user import User
from app.modules.audit.schemas import CreateAuditLog
from app.modules.audit.service import AuditService

from .ldap_service import authenticate_user as ldap_authenticate
from .schemas import (
    LdapLoginRequest,
    PublicAppConfig,
    PublicBranding,
    SectionOut,
    SectionUpdate,
    TestLdapRequest,
    TestLlmRequest,
    TestResult,
    TestSmtpRequest,
    TestTelegramRequest,
)
from .branding_storage import (
    BrandingUploadError,
    MAX_FAVICON_BYTES,
    MAX_LOGO_BYTES,
    upload_favicon,
    upload_logo,
)
from .service import SettingsService
from .testers import test_ldap, test_llm, test_smtp, test_telegram

logger = structlog.get_logger()
router = APIRouter(prefix="/settings", tags=["settings"])
public_router = APIRouter(prefix="/public", tags=["public"])
ldap_login_router = APIRouter(prefix="/auth/ldap", tags=["auth"])


# 2026-05-18 cleanup: bỏ "security/data/i18n" — đều đọc từ ENV trong code
# (JWT TTL, rate limit, QUERY_AUTO_LIMIT, default locale) nên Save xong không
# có tác dụng. Để wire DB-driven lại phải có cache layer cho middleware/query
# service — defer v1.1.
_SECTIONS = ["branding", "smtp", "telegram", "ldap", "llm"]


@router.get("", response_model=dict[str, SectionOut])
async def list_sections(
    _: User = Depends(require_roles("admin")),
    db: AsyncSession = Depends(get_db),
):
    svc = SettingsService(db)
    return {s: await svc.get_section(s) for s in _SECTIONS}


@router.get("/{section}", response_model=SectionOut)
async def get_section(
    section: str,
    _: User = Depends(require_roles("admin")),
    db: AsyncSession = Depends(get_db),
):
    return await SettingsService(db).get_section(section)


@router.patch("/{section}", response_model=SectionOut)
async def update_section(
    section: str,
    payload: SectionUpdate,
    current_user: User = Depends(require_roles("admin")),
    db: AsyncSession = Depends(get_db),
):
    svc = SettingsService(db)
    result = await svc.upsert_section(section, payload.items, updated_by=current_user.id)
    await AuditService(db).log(
        CreateAuditLog(
            event_type="ADMIN_SETTINGS_UPDATE",
            user_id=current_user.id,
            username=current_user.username,
            user_roles=list(current_user.roles),
            resource_type="settings",
            resource_id=section,
            message=f"Updated section {section}",
            changes={"keys": list(payload.items.keys())},
        )
    )
    # Commit, then stamp a new cache version so every process (6 API workers,
    # the worker, Dagster) reads the new values on its next read.
    await svc.commit()
    return result


# ── testers ────────────────────────────────────────────────────────────────

async def _restore_masked_test_secrets(
    section: str,
    payload: TestSmtpRequest | TestTelegramRequest | TestLdapRequest | TestLlmRequest,
    field_map: dict[str, str],
    db: AsyncSession,
):
    """Replace UI mask placeholders with the saved decrypted values.

    Settings GET responses intentionally return ``***`` for secrets. Sending
    that literal to SMTP/Telegram/LDAP made every "Test" action fail after a
    page reload even though the saved credentials were valid.
    """
    masked_fields = [
        request_field
        for request_field in field_map
        if getattr(payload, request_field, None) == "***"
    ]
    if not masked_fields:
        return payload

    saved = (
        await SettingsService(db).get_section(section, mask_secrets=False)
    ).items
    updates: dict[str, str] = {}
    for request_field in masked_fields:
        value = saved.get(field_map[request_field])
        if not isinstance(value, str) or not value:
            raise HTTPException(
                status_code=422,
                detail=f"Chưa có secret đã lưu cho {section}.{field_map[request_field]}",
            )
        updates[request_field] = value
    return payload.model_copy(update=updates)


@router.post("/test/smtp", response_model=TestResult)
async def test_smtp_route(
    payload: TestSmtpRequest,
    _: User = Depends(require_roles("admin")),
    db: AsyncSession = Depends(get_db),
):
    payload = await _restore_masked_test_secrets(
        "smtp", payload, {"password": "password"}, db
    )
    return await test_smtp(payload)


@router.post("/test/telegram", response_model=TestResult)
async def test_telegram_route(
    payload: TestTelegramRequest,
    _: User = Depends(require_roles("admin")),
    db: AsyncSession = Depends(get_db),
):
    payload = await _restore_masked_test_secrets(
        "telegram", payload, {"bot_token": "bot_token"}, db
    )
    result = await test_telegram(payload)
    if result.ok:
        svc = SettingsService(db)
        saved = (await svc.get_section("telegram", mask_secrets=False)).items
        saved_chat = saved.get("ops_chat_id") or saved.get("test_chat_id")
        destinations = saved.get("destinations")
        matched_destination = False
        updated_destinations = []
        if isinstance(destinations, list):
            for item in destinations:
                if not isinstance(item, dict):
                    continue
                updated = dict(item)
                if (
                    saved.get("bot_token") == payload.bot_token
                    and str(item.get("chat_id") or "") == payload.chat_id
                ):
                    updated["verified_fingerprint"] = hashlib.sha256(
                        f"{payload.bot_token}|{payload.chat_id}".encode()
                    ).hexdigest()
                    updated["verified_at"] = datetime.now(timezone.utc).isoformat()
                    matched_destination = True
                updated_destinations.append(updated)
        if matched_destination:
            await svc.upsert_section(
                "telegram", {"destinations": updated_destinations}
            )
            await svc.commit()
        elif saved.get("bot_token") == payload.bot_token and str(saved_chat) == payload.chat_id:
            fingerprint = hashlib.sha256(
                f"{payload.bot_token}|{payload.chat_id}".encode()
            ).hexdigest()
            await svc.upsert_section(
                "telegram",
                {
                    "verified_fingerprint": fingerprint,
                    "verified_at": datetime.now(timezone.utc).isoformat(),
                },
            )
            await svc.commit()
        else:
            return result.model_copy(update={
                "message": (
                    "Đã gửi tin nhắn thử, nhưng cấu hình đang test chưa trùng "
                    "bản đã lưu. Hãy Lưu rồi Kiểm tra lại."
                ),
            })
    return result


@router.post("/test/llm", response_model=TestResult)
async def test_llm_route(
    payload: TestLlmRequest,
    _: User = Depends(require_roles("admin")),
    db: AsyncSession = Depends(get_db),
):
    # "***" = the key saved on the server: test with it (the UI could only
    # test a freshly typed key, never the stored one).
    payload = await _restore_masked_test_secrets("llm", payload, {"api_key": "api_key"}, db)
    return await test_llm(payload)


@router.post("/test/ldap", response_model=TestResult)
async def test_ldap_route(
    payload: TestLdapRequest,
    _: User = Depends(require_roles("admin")),
    db: AsyncSession = Depends(get_db),
):
    payload = await _restore_masked_test_secrets(
        "ldap", payload, {"bind_password": "bind_password"}, db
    )
    return await test_ldap(payload)


# ── branding asset upload ─────────────────────────────────────────────────
# Upload logo/favicon vào MinIO bucket `platform-assets` (public-read). Trả
# URL public để admin paste vào branding.{logo_url,favicon_url} qua PATCH.
# Tách thành 2 step (upload → PATCH) thay vì gộp: admin xem preview trước,
# có thể huỷ; nếu PATCH lỗi thì asset vẫn ở MinIO không phải re-upload.


async def _do_branding_upload(file: UploadFile, kind: str) -> dict:
    if file is None or file.filename is None:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Thiếu file",
        )
    # Read into memory — max size enforced ở storage helper.
    cap = MAX_LOGO_BYTES if kind == "logo" else MAX_FAVICON_BYTES
    body = await file.read(cap + 1)
    if len(body) > cap:
        raise HTTPException(
            status_code=status.HTTP_413_REQUEST_ENTITY_TOO_LARGE,
            detail=f"File quá lớn (tối đa {cap} bytes)",
        )
    try:
        if kind == "logo":
            url = upload_logo(body, file.content_type or "")
        else:
            url = upload_favicon(body, file.content_type or "")
    except BrandingUploadError as e:
        # BrandingUploadError messages are user-safe by class contract
        # (file type/size validation only — never wraps MinIO driver errors).
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST, detail=str(e)
        ) from e
    except Exception as e:
        # [P1-7 re-audit 2026-05-19] MinIO/S3 driver errors (Connection
        # refused, endpoint=..., bucket=...) propagate via the catch-all.
        # Sanitize for client; full traceback to structlog.
        error_id = uuid.uuid4().hex[:8]
        logger.exception(
            "branding_upload_error",
            error_id=error_id,
            kind=kind,
            error=str(e),
        )
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Tải lên thất bại — mã lỗi: {error_id}",
        ) from e
    return {"url": url}


@router.post("/branding/logo")
async def upload_branding_logo(
    file: UploadFile = File(...),
    _: User = Depends(require_roles("admin")),
):
    return await _do_branding_upload(file, "logo")


@router.post("/branding/favicon")
async def upload_branding_favicon(
    file: UploadFile = File(...),
    _: User = Depends(require_roles("admin")),
):
    return await _do_branding_upload(file, "favicon")


# ── public branding ────────────────────────────────────────────────────────

@public_router.get("/branding", response_model=PublicBranding)
async def get_branding(db: AsyncSession = Depends(get_db)):
    return await SettingsService(db).get_public_branding()


@public_router.get("/app-config", response_model=PublicAppConfig)
async def get_app_config():
    """Expose the managed Lake target without leaking connection details."""
    from app.core.lake_namespaces import ingest_namespace

    # Where new pipelines write: LAKE_INGEST_NAMESPACE (`raw_daily` on the
    # Lake since 2026-09-27).
    namespace = ingest_namespace()
    dialect = cfg.DATALAKE_DIALECT.lower()
    return PublicAppConfig(
        lakehouse_database=namespace,
        lakehouse_target_fingerprint=(
            f"{dialect}:{cfg.STARROCKS_ICEBERG_CATALOG}:{namespace}"
        ),
        lakehouse_service="",
        sink_kind="iceberg" if cfg.USE_ICEBERG_SINK else dialect,
        sink_label="StarRocks" if dialect == "starrocks" else "Lakehouse",
        cdc_max_tables_per_pipeline=cfg.CDC_MAX_TABLES_PER_PIPELINE,
        cdc_slot_size=cfg.CDC_SLOT_SIZE,
        batch_source_default_reader_budget=cfg.BATCH_SOURCE_DEFAULT_READER_BUDGET,
        batch_source_max_reader_budget=cfg.BATCH_SOURCE_MAX_READER_BUDGET,
        batch_source_small_table_concurrency=cfg.BATCH_SOURCE_SMALL_TABLE_CONCURRENCY,
    )


# ── LDAP login ─────────────────────────────────────────────────────────────

@ldap_login_router.post("/login")
# [P0-2 audit 2026-05-19] Same brute-force protection áp cho LDAP login —
# attacker không bypass được rate limit bằng cách switch sang tab LDAP.
@limiter.limit(cfg.RATE_LIMIT_LOGIN)
async def ldap_login(
    body: LdapLoginRequest,
    request: Request,
    response: Response,
    db: AsyncSession = Depends(get_db),
):
    request.state.audit_login_username = body.username
    user = await ldap_authenticate(db, body.username, body.password)
    await db.commit()
    # Stash user cho audit middleware (parity với /auth/login)
    request.state.current_user = user
    request.state.current_user_id = user.id
    request.state.current_username = user.username
    request.state.current_user_roles = list(user.roles or [])
    access = create_access_token({"sub": str(user.id), "roles": user.roles})
    refresh = create_refresh_token({"sub": str(user.id)})
    # [P0-1 audit 2026-05-19] httpOnly cookies cho browser; body vẫn trả token
    # cho non-browser/test clients (backward compat).
    set_auth_cookies(response, access, refresh)
    return {
        "access_token": access,
        "refresh_token": refresh,
        "token_type": "bearer",
        "expires_in": cfg.JWT_ACCESS_TOKEN_EXPIRE_MINUTES * 60,
        "user": {
            "id": str(user.id),
            "username": user.username,
            "email": user.email,
            "full_name": user.full_name,
            "roles": user.roles,
            "auth_source": user.auth_source,
        },
    }
