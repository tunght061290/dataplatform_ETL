"""Arq cron — keep the sync flags complete, writing only what changed.

The runs write a table's flag when it starts and when it ends. Every five
minutes this rebuilds the recent days from the platform's records (Postgres)
and sends each store only the rows it was not sent yet: a new day's seeds, a
write a run lost, a run something else ended. On a quiet tick neither store
is touched (until 04/11/2026 every recent row was rewritten each tick: some
335,000 rows a day into each store for under 1,000 changes, and on the
SingleStore platform the rewrite timed out whenever its cluster was slow).
See `orchestration.assets._sync_flag`.

A store that stays behind alerts the infra route: which tables, since when,
why, and whether the other store is current; and again once it has caught up.

Writing is not being right: every hour `sync_flag_audit` reads both stores,
sends back only the rows they lack or hold otherwise, and checks the flags
against the runs and schedules (`orchestration.assets._sync_flag_audit`);
each new finding is sent once.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Optional

import structlog

logger = structlog.get_logger(__name__)

_BEHIND_PREFIX = "dp:sync_flag:behind:"
_ALERTED_PREFIX = "dp:sync_flag:behind_alerted:"
_KEEP_SEC = 8 * 24 * 3600
# A store behind this long alerts, and again every six hours while it stays so;
# a write that fails once and goes through on the next tick is not news.
_ALERT_AFTER = timedelta(minutes=30)
_ALERT_EVERY = timedelta(hours=6)
_LABEL = {"starrocks": "StarRocks (SYNC_FLAG)", "oracle": "DB61 (TBL_SYNC_FLAG_SR)"}
_TITLE = {"starrocks": "Bảng cờ Lake trên StarRocks", "oracle": "Bảng cờ Lake trên DB61"}
_MAX_TABLES = 15


def _stores() -> tuple[str, ...]:
    from orchestration.assets._sync_flag import _stores

    return _stores()


def _lagging(result: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Store → why and which table-days, for each store missing rows the records say it holds."""
    if result.get("skipped"):
        return {}
    if result.get("error"):
        why = f"không dựng được cờ từ dữ liệu gốc: {result['error']}"
        return {store: {"why": why, "tables": []} for store in _stores()}
    out = {}
    for store in _stores():
        status = result.get(store)
        behind = ((result.get("sent") or {}).get(store) or {}).get("behind") or []
        if behind or status not in (None, "ok"):
            out[store] = {"why": None if status in (None, "ok") else status, "tables": behind}
    return out


def _when(raw: Any) -> Optional[datetime]:
    if isinstance(raw, bytes):
        raw = raw.decode()
    try:
        return datetime.fromisoformat(raw) if raw else None
    except ValueError:
        return None


def _local(at: datetime) -> datetime:
    from orchestration.assets._sync_flag import _tz

    return at.astimezone(_tz())


async def _alert(store: str, since: datetime, now: datetime, lag: dict[str, dict[str, Any]]) -> None:
    from app.modules.notifications.emit import emit_event_standalone
    from app.modules.notifications.schemas import NotificationEvent

    info = lag[store]
    tables = info["tables"]
    minutes = int((now - since).total_seconds() // 60)
    head = f"Từ {_local(since):%H:%M %d/%m} ({minutes} phút), {_LABEL[store]} "
    lines = [head + (f"chưa nhận được cờ mới của {len(tables)} bảng-ngày:" if tables else "không ghi được.")]
    lines += [f"• {t}" for t in tables[:_MAX_TABLES]]
    if len(tables) > _MAX_TABLES:
        lines.append(f"… và {len(tables) - _MAX_TABLES} bảng-ngày khác")
    if info["why"]:
        lines.append(f"Lỗi: {info['why']}")
    if tables:
        lines.append("Cờ các bảng khác ở đây vẫn đúng.")
    for other in _stores():
        if other != store:
            lines.append(f"{_LABEL[other]}: {'cũng đang chậm' if other in lag else 'vẫn cập nhật đủ'}.")
    lines.append("Cờ được ghi bù tự động khi kho trả lời lại.")
    await emit_event_standalone(NotificationEvent(
        event_type="ALERT_FIRING", severity="error", resource_type="system",
        resource_id=f"sync_flag:{store}", resource_name="SYNC_FLAG",
        title=f"{_TITLE[store]} chậm cập nhật", body="\n".join(lines),
    ))


async def _recovered(store: str, since: Optional[datetime], now: datetime) -> None:
    from app.modules.notifications.emit import emit_event_standalone
    from app.modules.notifications.schemas import NotificationEvent

    took = f", sau {int((now - since).total_seconds() // 60)} phút chậm" if since else ""
    await emit_event_standalone(NotificationEvent(
        event_type="ALERT_RESOLVED", severity="info", resource_type="system",
        resource_id=f"sync_flag:{store}", resource_name="SYNC_FLAG",
        title=f"{_TITLE[store]} đã cập nhật lại",
        body=f"{_LABEL[store]} đã nhận đủ cờ lúc {_local(now):%H:%M}{took}.",
    ))


async def _track(redis: Any, result: dict[str, Any], now: Optional[datetime] = None) -> None:
    """Remember since when each store is behind; alert on a long spell and on its end."""
    if redis is None:
        return
    now = now or datetime.now(timezone.utc)
    lag = _lagging(result)
    for store in _stores():
        since_key, alerted_key = _BEHIND_PREFIX + store, _ALERTED_PREFIX + store
        try:
            if store in lag:
                await redis.set(since_key, now.isoformat(), ex=_KEEP_SEC, nx=True)
                since = _when(await redis.get(since_key)) or now
                last = _when(await redis.get(alerted_key))
                if now - since >= _ALERT_AFTER and (last is None or now - last >= _ALERT_EVERY):
                    await _alert(store, since, now, lag)
                    await redis.set(alerted_key, now.isoformat(), ex=_KEEP_SEC)
                continue
            since = _when(await redis.getdel(since_key))
            if _when(await redis.getdel(alerted_key)) is not None:
                await _recovered(store, since, now)
        except Exception as exc:  # noqa: BLE001 — the alert never fails the sync
            logger.warning("sync_flag_alert_failed", store=store, error=str(exc)[:200])


async def sync_flag_maintenance(ctx: dict) -> dict[str, Any]:
    from orchestration.assets._sync_flag import maintain

    redis = ctx.get("redis")
    result = await maintain(redis=redis)
    if _lagging(result):
        logger.warning("sync_flag_maintenance_incomplete", **result)
    await _track(redis, result)
    return result


# ─── hourly audit ───────────────────────────────────────────────────────────
# A finding is reported once; it is remembered past the audit's window.
_SEEN_PREFIX = "dp:sync_flag:audit:"
_SEEN_TTL = 9 * 24 * 3600
_MAX_LINES = 30


async def _new_findings(redis: Any, findings: list) -> list:
    if redis is None:
        return list(findings)
    fresh = []
    for finding in findings:
        try:
            if await redis.set(_SEEN_PREFIX + finding.key, "1", ex=_SEEN_TTL, nx=True):
                fresh.append(finding)
        except Exception as exc:  # noqa: BLE001 — better twice than never
            logger.warning("sync_flag_audit_seen_failed", error=str(exc)[:200])
            fresh.append(finding)
    return fresh


def _audit_body(findings: list) -> str:
    by_kind: dict[str, list[str]] = {}
    for finding in findings:
        by_kind.setdefault(finding.kind, []).append(finding.text)
    lines: list[str] = []
    for kind, texts in by_kind.items():
        lines.append(f"• {kind} ({len(texts)}):")
        lines += [f"   – {t}" for t in texts]
    if len(lines) > _MAX_LINES:
        lines = lines[:_MAX_LINES] + [f"… và {len(lines) - _MAX_LINES} dòng khác (xem log sync_flag_audit_findings)."]
    return "\n".join(lines)


async def _audit_alert(findings: list) -> None:
    from app.modules.notifications.emit import emit_event_standalone
    from app.modules.notifications.schemas import NotificationEvent

    await emit_event_standalone(NotificationEvent(
        event_type="ALERT_FIRING", severity="warning", resource_type="system",
        resource_id="sync_flag_audit", resource_name="SYNC_FLAG",
        title=f"Bảng cờ SYNC_FLAG (Lake): {len(findings)} sai lệch mới", body=_audit_body(findings),
    ))


async def sync_flag_audit(ctx: dict) -> dict[str, Any]:
    """Rebuild the last days' flags, check them against the records, report what is new."""
    from orchestration.assets._sync_flag_audit import run_audit

    result = await run_audit(redis=ctx.get("redis"))
    findings = result.pop("findings", [])
    summary = {**result, "findings": len(findings)}
    if findings:
        logger.warning("sync_flag_audit_findings", items=[f"{f.kind}: {f.text}" for f in findings][:200])
    fresh = await _new_findings(ctx.get("redis"), findings)
    if fresh:
        try:
            await _audit_alert(fresh)
        except Exception as exc:  # noqa: BLE001 — the audit never fails the worker
            logger.warning("sync_flag_audit_alert_failed", error=str(exc)[:200])
    summary["new"] = len(fresh)
    return summary
