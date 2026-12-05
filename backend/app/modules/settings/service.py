"""SettingsService — Sprint G3.

In-process + Redis cache (TTL settings.SETTINGS_CACHE_TTL_SECONDS), both
stamped with a version kept in Redis. A write commits, then stamps a new
version, so every process (6 uvicorn workers, arq, Dagster) drops its copy on
the next read instead of serving the old one until the TTL runs out.
"""
from __future__ import annotations

import asyncio
import json
import time
import weakref
from typing import Any, Optional
from uuid import UUID, uuid4

import redis.asyncio as redis_async
import structlog
from croniter import croniter
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.exceptions import ValidationException
from app.core.security import (
    decrypt_secret_str,
    encrypt_secret_str,
    is_encrypted_secret,
)

from .models import SystemSetting
from .schemas import SectionOut

logger = structlog.get_logger(__name__)


_SECRET_KEYS = {
    "smtp.password",
    "telegram.bot_token",
    "ldap.bind_password",
}

# Module-level cache → {cache key: (expires_at, version, dict)}
#
# [2026-10-09] The version is new. Before it, a save invalidated only the
# worker that served the PATCH; the settings page re-read through any of the
# other five and got the pre-save copy for up to five minutes, so the form
# snapped back and admins had to save twice. Senders in other processes kept
# routing Telegram by the old config just as long.
_LOCAL_CACHE: dict[str, tuple[float, Optional[str], dict[str, Any]]] = {}
# One client per event loop: every read now asks Redis for the version, and a
# pool per request would open a connection per settings read.
_REDIS_BY_LOOP: "weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, Any]" = (
    weakref.WeakKeyDictionary()
)
_REDIS_TIMEOUT_SEC = 2


def _is_secret(section: str, key: str) -> bool:
    return f"{section}.{key}" in _SECRET_KEYS


class SettingsDecryptError(RuntimeError):
    """[P1-2 / 2026-05-28] Raised khi giá trị `is_encrypted_secret` nhưng
    decrypt_secret_str() fail (sai SECRET_KEY hoặc ciphertext corrupt).

    Trước đây swallow lỗi → trả về None → SMTP/LDAP/Telegram im lặng hỏng
    với user nhìn thấy "Lưu thành công" còn admin không biết key bị rotate
    nhầm. Bắt buộc surface để ops biết phải rollback SECRET_KEY.
    """


def _decrypt_section_secrets(section: str, items: dict[str, Any]) -> dict[str, Any]:
    """[M10 P0-1 deep re-audit 2026-05-19] Decrypt at-rest secrets in place
    when loading a section. Plaintext legacy rows pass through unchanged so
    fresh deploys (no migration backfill yet) keep working.

    [P1-2 / 2026-05-28] Decrypt failure NOW raises SettingsDecryptError thay
    vì trả None silent — đảm bảo ops phát hiện sai SECRET_KEY ngay lập tức.
    """
    out: dict[str, Any] = {}
    for k, v in items.items():
        if _is_secret(section, k) and is_encrypted_secret(v):
            try:
                out[k] = decrypt_secret_str(v)
            except Exception as exc:  # noqa: BLE001
                logger.error(
                    "settings_secret_decrypt_failed",
                    section=section,
                    key=k,
                    error=str(exc),
                )
                raise SettingsDecryptError(
                    f"Decrypt failed for {section}.{k} — check SECRET_KEY rotation"
                ) from exc
        else:
            out[k] = v
    return out


def _section_defaults(section: str) -> dict[str, Any]:
    """What a section's consumer falls back to while nothing is stored.

    Returned by `get_section` under the stored values, so the UI shows the
    configuration actually in effect instead of a hard-coded guess.
    """
    if section == "catalog_scheduling":
        return {
            "enabled": bool(settings.CATALOG_SCHEDULE_ENABLED),
            "cron": settings.CATALOG_SCHEDULE_CRON,
        }
    return {}


def _validate_section_items(section: str, items: dict[str, Any]) -> dict[str, Any]:
    """Reject values the section's consumer cannot use; normalise the rest."""
    if section == "catalog_scheduling" and "cron" in items:
        cron = str(items.get("cron") or "").strip()
        if len(cron.split()) != 5 or not croniter.is_valid(cron):
            raise ValidationException(
                "Biểu thức cron không hợp lệ — cần đúng 5 trường (phút giờ ngày tháng thứ)."
            )
        items = {**items, "cron": cron}
    return items


def _mask(value: Any) -> Any:
    if value in (None, "", []):
        return value
    return "***"


class SettingsService:
    def __init__(self, db: AsyncSession):
        self.db = db
        self._redis: Optional[redis_async.Redis] = None
        self._pending: set[str] = set()

    def _cache_key(self, section: str) -> str:
        """Isolate settings caches by the database backing this session.

        The API test suite intentionally uses ``dataplatform_test`` but shares
        the Redis service with the live container. A section-only key allowed
        a test read of an empty settings table to hide live Telegram config for
        up to five minutes. The database namespace makes that impossible.
        """
        try:
            database = self.db.get_bind().url.database
        except Exception:  # pragma: no cover - defensive fallback
            database = None
        return f"settings:{database or 'default'}:{section}"

    async def _get_redis(self) -> redis_async.Redis:
        if self._redis is None:
            loop = asyncio.get_running_loop()
            client = _REDIS_BY_LOOP.get(loop)
            if client is None:
                client = redis_async.from_url(
                    settings.REDIS_URL,
                    decode_responses=True,
                    socket_connect_timeout=_REDIS_TIMEOUT_SEC,
                    socket_timeout=_REDIS_TIMEOUT_SEC,
                )
                _REDIS_BY_LOOP[loop] = client
            self._redis = client
        return self._redis

    @staticmethod
    def _version_key(cache_key: str) -> str:
        return f"{cache_key}:ver"

    @staticmethod
    def _payload_key(cache_key: str) -> str:
        # Not `cache_key` itself: processes still on the old code read that
        # key as a bare items dict, and this payload wraps it with a version.
        return f"{cache_key}:v2"

    async def _version(self, cache_key: str) -> Optional[str]:
        """Current version, "" when never written, None when Redis is down."""
        try:
            r = await self._get_redis()
            value = await r.get(self._version_key(cache_key))
        except Exception:  # noqa: BLE001
            logger.warning("settings_cache_version_failed", key=cache_key)
            return None
        return str(value) if value is not None else ""

    # ── read ─────────────────────────────────────────────────────────────
    async def get_section(
        self, section: str, *, mask_secrets: bool = True
    ) -> SectionOut:
        stored = await self._load_section(section)
        items = {
            **_section_defaults(section),
            **{k: v for k, v in stored.items() if v is not None},
        }
        return self._section_out(section, items, mask_secrets=mask_secrets)

    @staticmethod
    def _section_out(
        section: str, items: dict[str, Any], *, mask_secrets: bool
    ) -> SectionOut:
        masked_keys: list[str] = []
        out: dict[str, Any] = {}
        for k, v in items.items():
            if mask_secrets and _is_secret(section, k):
                out[k] = _mask(v)
                masked_keys.append(k)
            else:
                out[k] = v
        return SectionOut(section=section, items=out, masked_keys=masked_keys)

    async def _load_section(self, section: str) -> dict[str, Any]:
        cache_key = self._cache_key(section)
        # Read the version before any data: a write that commits in between
        # bumps it, so whatever this read caches is already marked stale.
        version = await self._version(cache_key)
        now = time.time()

        # 1) in-process — trusted only at the current version. With Redis
        #    down there is no version to compare; fall back to the TTL.
        hit = _LOCAL_CACHE.get(cache_key)
        if hit and hit[0] > now and (version is None or hit[1] == version):
            return dict(hit[2])

        # 2) Redis
        if version is not None:
            try:
                r = await self._get_redis()
                cached = await r.get(self._payload_key(cache_key))
                payload = json.loads(cached) if cached else None
                if isinstance(payload, dict) and payload.get("version") == version:
                    items = _decrypt_section_secrets(section, payload.get("items") or {})
                    _LOCAL_CACHE[cache_key] = (
                        now + settings.SETTINGS_CACHE_TTL_SECONDS,
                        version,
                        items,
                    )
                    return dict(items)
            except SettingsDecryptError:
                raise
            except Exception:  # noqa: BLE001
                logger.warning("settings_cache_read_failed", section=section)

        # 3) DB
        items = await self._read_db(section)

        # write through caches — preserve ciphertext in Redis (so a compromised
        # Redis snapshot leaks nothing). In-process cache stores decrypted to
        # avoid per-request AES on hot paths.
        _LOCAL_CACHE[cache_key] = (
            now + settings.SETTINGS_CACHE_TTL_SECONDS,
            version,
            items,
        )
        if version is not None:
            try:
                encrypted_for_cache = {
                    k: (encrypt_secret_str(v) if _is_secret(section, k) and v else v)
                    for k, v in items.items()
                }
                r = await self._get_redis()
                await r.setex(
                    self._payload_key(cache_key),
                    settings.SETTINGS_CACHE_TTL_SECONDS,
                    json.dumps(
                        {"version": version, "items": encrypted_for_cache},
                        default=str,
                    ),
                )
            except Exception:  # noqa: BLE001
                pass
        return dict(items)

    async def _read_db(self, section: str) -> dict[str, Any]:
        rows = (
            await self.db.execute(
                select(SystemSetting).where(SystemSetting.section == section)
            )
        ).scalars().all()
        # [M10 P0-1] DB rows may be enveloped (enc:v1:…); decrypt before
        # any consumer touches the dict. Redis stores ciphertext too — we
        # decrypt on read in both branches so cache invariants line up.
        return _decrypt_section_secrets(section, {r.key: r.value for r in rows})

    async def get_value(self, section: str, key: str) -> Any:
        items = await self._load_section(section)
        return items.get(key)

    # ── write ────────────────────────────────────────────────────────────
    async def upsert_section(
        self,
        section: str,
        new_items: dict[str, Any],
        *,
        updated_by: Optional[UUID] = None,
    ) -> SectionOut:
        new_items = _validate_section_items(section, new_items)
        existing = (
            await self.db.execute(
                select(SystemSetting).where(SystemSetting.section == section)
            )
        ).scalars().all()
        by_key = {r.key: r for r in existing}

        for k, v in new_items.items():
            # Preserve secret value when client sent the masked placeholder.
            if _is_secret(section, k) and v == "***":
                continue
            secret = _is_secret(section, k)
            # [M10 P0-1 deep re-audit 2026-05-19] Encrypt secret values at
            # rest. Pass-through for empty/None (encrypt_secret_str handles).
            stored = encrypt_secret_str(v) if secret and isinstance(v, str) else v
            if k in by_key:
                by_key[k].value = stored
                by_key[k].is_secret = secret
                by_key[k].updated_by = updated_by
            else:
                self.db.add(
                    SystemSetting(
                        section=section,
                        key=k,
                        value=stored,
                        is_secret=secret,
                        updated_by=updated_by,
                    )
                )

        await self.db.flush()
        # Caches are invalidated by `commit()`, not here: before the commit
        # other sessions still read the old rows and would cache them again
        # under a fresh version. The reply is built from this transaction.
        self._pending.add(section)
        items = await self._read_db(section)
        return self._section_out(section, items, mask_secrets=True)

    async def commit(self) -> None:
        """Commit the session, then make every process drop its cached copy."""
        await self.db.commit()
        sections, self._pending = self._pending, set()
        for section in sections:
            await self._invalidate(section)

    async def _invalidate(self, section: str) -> None:
        cache_key = self._cache_key(section)
        _LOCAL_CACHE.pop(cache_key, None)
        try:
            r = await self._get_redis()
            await r.set(self._version_key(cache_key), uuid4().hex)
            await r.delete(self._payload_key(cache_key), cache_key)
        except Exception:  # noqa: BLE001
            # Other processes now keep the old copy until the TTL expires,
            # as they did before versioning; say so instead of staying quiet.
            logger.warning("settings_cache_invalidate_failed", section=section)

    # ── public (no auth) ────────────────────────────────────────────────
    async def get_public_branding(self) -> dict[str, Any]:
        items = await self._load_section("branding")
        # [P1-3 audit 2026-05-19] LDAP enabled khi admin đã bật flag VÀ có
        # uri+bind_dn — tránh hiện tab LDAP khi config dở dang.
        ldap_items = await self._load_section("ldap")
        ldap_enabled = bool(
            ldap_items.get("enabled")
            and ldap_items.get("uri")
            and ldap_items.get("bind_dn")
        )
        return {
            "app_name": items.get("app_name") or "ETL Hub",
            "logo_url": items.get("logo_url"),
            "favicon_url": items.get("favicon_url"),
            "primary_color": items.get("primary_color") or "#0ea5e9",
            "ldap_enabled": ldap_enabled,
        }
