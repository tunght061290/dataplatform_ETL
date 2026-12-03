"""Resolve channel (SMTP / Telegram) config preferring DB over env.

[2026-05-31] Fix lỗ hổng "Test passes but never sends":
  - Settings UI (`SystemSettingsPage`) lưu SMTP/Telegram vào DB (`system_settings`).
  - Nút "Kiểm tra" gọi testers.py dùng PAYLOAD form → luôn pass nếu user gõ đúng.
  - NHƯNG dispatcher thật (email.py / telegram.py) trước đây CHỈ đọc `settings.*`
    (env). Nếu env trống → alert thật không bao giờ gửi dù UI báo "OK".

Giờ dispatcher đọc DB trước, fallback env theo TỪNG key (chỉ override khi giá
trị DB non-empty → không phá vỡ deploy đang chạy bằng env). Secrets được
SettingsService giải mã sẵn khi đọc.

Cache: SettingsService có in-proc + Redis TTL (`SETTINGS_CACHE_TTL_SECONDS`),
nên đổi config trong UI sẽ áp dụng sau tối đa 1 TTL — chấp nhận được cho kênh
thông báo.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings


def _pick(db_val, env_val):
    """DB thắng chỉ khi non-empty; ngược lại fallback env."""
    if db_val is None:
        return env_val
    if isinstance(db_val, str) and db_val.strip() == "":
        return env_val
    return db_val


async def _load_section(db: AsyncSession, section: str) -> dict:
    try:
        from app.modules.settings.service import SettingsService

        svc = SettingsService(db)
        # get_value/_load_section trả về dict đã giải mã secret.
        return await svc._load_section(section)  # noqa: SLF001
    except Exception:  # noqa: BLE001
        # DB lỗi / chưa cấu hình → để dispatcher dùng env như cũ.
        return {}


@dataclass
class SmtpConfig:
    host: str
    port: int
    user: str
    password: str
    use_tls: bool
    from_addr: str


async def resolve_smtp(db: AsyncSession) -> SmtpConfig:
    s = await _load_section(db, "smtp")
    host = _pick(s.get("host"), settings.SMTP_HOST) or ""
    port_raw = _pick(s.get("port"), settings.SMTP_PORT)
    try:
        port = int(port_raw) if port_raw not in (None, "") else settings.SMTP_PORT
    except (TypeError, ValueError):
        port = settings.SMTP_PORT
    use_tls_raw = _pick(s.get("use_tls"), settings.SMTP_USE_TLS)
    if isinstance(use_tls_raw, str):
        use_tls = use_tls_raw.strip().lower() in ("1", "true", "yes", "on")
    else:
        use_tls = bool(use_tls_raw)
    return SmtpConfig(
        host=host,
        port=port,
        user=_pick(s.get("user"), settings.SMTP_USER) or "",
        password=_pick(s.get("password"), settings.SMTP_PASSWORD) or "",
        use_tls=use_tls,
        from_addr=_pick(s.get("from"), settings.SMTP_FROM) or settings.SMTP_FROM,
    )


@dataclass
class TelegramConfig:
    bot_token: str
    api_base: str
    operational_chat_id: str
    verified: bool


@dataclass(frozen=True)
class TelegramDestination:
    id: str
    name: str
    chat_id: str
    enabled: bool
    verified: bool


def _fingerprint(token: str, chat_id: str) -> str:
    return hashlib.sha256(f"{token}|{chat_id}".encode()).hexdigest()


def _destinations(section: dict, bot_token: str) -> list[TelegramDestination]:
    raw = section.get("destinations")
    result: list[TelegramDestination] = []
    if isinstance(raw, list):
        for index, item in enumerate(raw):
            if not isinstance(item, dict):
                continue
            chat_id = str(item.get("chat_id") or "").strip()
            destination_id = str(item.get("id") or f"telegram-{index + 1}").strip()
            if not chat_id or not destination_id:
                continue
            result.append(
                TelegramDestination(
                    id=destination_id,
                    name=str(item.get("name") or f"Nhóm Telegram {index + 1}"),
                    chat_id=chat_id,
                    enabled=bool(item.get("enabled", True)),
                    verified=bool(
                        bot_token
                        and item.get("verified_fingerprint")
                        == _fingerprint(bot_token, chat_id)
                    ),
                )
            )
    if result:
        return result

    # Backward-compatible virtual destination for the existing single-chat UI.
    legacy_chat = section.get("ops_chat_id") or section.get("test_chat_id")
    if legacy_chat:
        chat_id = str(legacy_chat)
        return [
            TelegramDestination(
                id="operations",
                name="Vận hành",
                chat_id=chat_id,
                enabled=True,
                verified=bool(
                    section.get("verified_fingerprint")
                    == _fingerprint(bot_token, chat_id)
                ),
            )
        ]
    return []


async def resolve_telegram_route(
    db: AsyncSession, route_key: str, outcome: str | None = None
) -> tuple[str, str, list[TelegramDestination]]:
    """Resolve one operational route while preserving the legacy HRM chat.

    With `outcome`, only groups that want that outcome are returned: since
    2026-10-09 each group switches "failure"/"success" on its own.
    """
    section = await _load_section(db, "telegram")
    token = _pick(section.get("bot_token"), settings.TELEGRAM_BOT_TOKEN) or ""
    destinations = _destinations(section, token)
    routing = section.get("routing") if isinstance(section.get("routing"), dict) else {}
    route = routing.get(route_key) if isinstance(routing.get(route_key), dict) else {}
    selected_ids = route.get("destination_ids") if isinstance(route, dict) else None
    if not isinstance(selected_ids, list):
        # [2026-09-07] A route nobody has configured yet falls back to the
        # first destination — for every route, not just snapshot_ssh.
        #
        # `telegram_route_enabled` already treats `failure` as on by default,
        # so the intent was always "failures reach the ops chat out of the
        # box". But this line only resolved a destination for snapshot_ssh,
        # which left `batch` and `transform` enabled-but-undeliverable: the
        # dispatcher found zero destinations and returned without a trace.
        # On this deployment that meant only HRM (snapshot_ssh) ever reached
        # Telegram while three daily 05:00 batch jobs notified nothing.
        #
        # An explicitly saved empty list still means "none" — the isinstance
        # check above keeps "never configured" and "cleared by an admin"
        # apart.
        selected_ids = [destinations[0].id] if destinations else []
    selected = {
        str(item) for item in selected_ids
    }
    resolved = [
        item for item in destinations
        if item.enabled and item.id in selected
    ]
    if outcome is not None:
        resolved = [
            item for item in resolved
            if _outcome_on(route, route_key, outcome, item.id)
        ]
    return token, settings.TELEGRAM_API_BASE, resolved


# Recovery ("success") notices are chatter on data routes but essential on
# infra: whoever was paged for a dead service needs the all-clear without
# opening the app. Failures are on by default everywhere.
_SUCCESS_ON_BY_DEFAULT = frozenset({"infra"})


def default_route_enabled(route_key: str, outcome: str) -> bool:
    if outcome == "failure":
        return True
    return route_key in _SUCCESS_ON_BY_DEFAULT


def _outcome_on(
    route: dict, route_key: str, outcome: str, destination_id: str | None = None
) -> bool:
    # [2026-10-09] The settings page is per group (pick a group, tick what it
    # receives), so outcomes live under `outcomes[<group id>]`. Routes saved
    # before that only carry the route-wide `success`/`failure`.
    per_group = route.get("outcomes")
    if (
        destination_id is not None
        and isinstance(per_group, dict)
        and isinstance(per_group.get(destination_id), dict)
    ):
        return bool(per_group[destination_id].get(outcome, False))
    if route_key == "snapshot_ssh" and not route:
        return True
    return bool(route.get(outcome, default_route_enabled(route_key, outcome)))


async def telegram_route_enabled(
    db: AsyncSession, route_key: str, outcome: str
) -> bool:
    section = await _load_section(db, "telegram")
    routing = section.get("routing") if isinstance(section.get("routing"), dict) else {}
    route = routing.get(route_key) if isinstance(routing.get(route_key), dict) else {}
    selected = route.get("destination_ids")
    if isinstance(route.get("outcomes"), dict) and isinstance(selected, list):
        return any(
            _outcome_on(route, route_key, outcome, str(item)) for item in selected
        )
    return _outcome_on(route, route_key, outcome)


async def resolve_telegram(db: AsyncSession) -> TelegramConfig:
    s = await _load_section(db, "telegram")
    # `test_chat_id` là key cũ đã có trên production. Giữ fallback để bản
    # nâng cấp dùng được ngay; UI mới lưu cùng recipient dưới tên rõ nghĩa hơn.
    operational_chat_id = (
        _pick(s.get("ops_chat_id"), None)
        or _pick(s.get("test_chat_id"), None)
        or settings.HEALTH_ALERT_CHAT_ID
        or ""
    )
    bot_token = _pick(s.get("bot_token"), settings.TELEGRAM_BOT_TOKEN) or ""
    expected_fingerprint = _fingerprint(bot_token, str(operational_chat_id))
    # ENV-managed config is treated as provisioned by operations. DB-managed
    # config must have passed a real sendMessage test for this exact bot/chat.
    env_managed = bool(
        not s.get("bot_token")
        and not s.get("ops_chat_id")
        and not s.get("test_chat_id")
        and settings.TELEGRAM_BOT_TOKEN
        and settings.HEALTH_ALERT_CHAT_ID
    )
    _token, _base, snapshot_destinations = await resolve_telegram_route(
        db, "snapshot_ssh"
    )
    if snapshot_destinations:
        operational_chat_id = snapshot_destinations[0].chat_id
    destination_verified = bool(
        snapshot_destinations and snapshot_destinations[0].verified
    )
    return TelegramConfig(
        bot_token=bot_token,
        api_base=settings.TELEGRAM_API_BASE,
        operational_chat_id=str(operational_chat_id),
        verified=bool(
            bot_token
            and operational_chat_id
            and (
                env_managed
                or destination_verified
                or s.get("verified_fingerprint") == expected_fingerprint
            )
        ),
    )


async def channels_ready(db: AsyncSession) -> dict[str, bool]:
    """Which delivery channels can send at all right now.

    A channel the platform has no server for (SMTP host empty, no Telegram
    bot token) cannot deliver, whatever a subscription asks for. Dispatch
    leaves it out instead of trying and logging a failure per notification
    (2026-12-02: every warning+ event wrote "SMTP not configured" errors and
    a NOTIFICATION_DISPATCH_FAILED audit row on a stack without email).
    """
    smtp = await resolve_smtp(db)
    telegram = await resolve_telegram(db)
    return {
        "in_app": True,
        "email": bool(smtp.host),
        "telegram": bool(telegram.bot_token),
    }
