"""Fail-soft operational Telegram notifications for direct Snapshot SSH sync.

This channel is intentionally platform-level: one bot + one operations chat in
System Settings. HRM pipelines should not each duplicate Telegram credentials.
"""
from __future__ import annotations

import asyncio
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Any, Literal
from zoneinfo import ZoneInfo

import httpx
import structlog
from sqlalchemy.ext.asyncio import AsyncSession

from app.modules.notifications.dispatchers.channel_config import resolve_telegram_route

logger = structlog.get_logger(__name__)
VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")


@dataclass(frozen=True)
class HrmTelegramResult:
    status: Literal["sent", "skipped", "failed"]
    message: str

    def to_dict(self) -> dict[str, str]:
        return asdict(self)


async def hrm_telegram_ready(db: AsyncSession) -> bool:
    token, _api_base, destinations = await resolve_telegram_route(
        db, "snapshot_ssh"
    )
    return bool(
        token.strip()
        and destinations
        and all(item.chat_id.strip() and item.verified for item in destinations)
    )


def _line(label: str, value: Any) -> str:
    return f"{label}: {value if value not in (None, '') else '—'}"


def _as_datetime(value: datetime | str | None) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        parsed = value
    else:
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def _format_vn_time(value: datetime | str | None) -> str | None:
    parsed = _as_datetime(value)
    return parsed.astimezone(VN_TZ).strftime("%d/%m/%Y %H:%M:%S") if parsed else None


def _format_duration(
    started_at: datetime | str | None,
    completed_at: datetime | str | None,
) -> str | None:
    started = _as_datetime(started_at)
    completed = _as_datetime(completed_at)
    if started is None or completed is None:
        return None
    seconds = max(0, int((completed - started).total_seconds()))
    hours, remainder = divmod(seconds, 3600)
    minutes, seconds = divmod(remainder, 60)
    parts = []
    if hours:
        parts.append(f"{hours} giờ")
    if minutes or hours:
        parts.append(f"{minutes} phút")
    parts.append(f"{seconds} giây")
    return " ".join(parts)


def build_hrm_message(
    *,
    succeeded: bool,
    pipeline_name: str,
    run_number: int,
    snapshot_key: str | None,
    result: dict[str, Any] | None = None,
    error: str | None = None,
    stage: str | None = None,
    target_database: str | None = None,
    source_code: str | None = None,
    started_at: datetime | str | None = None,
    completed_at: datetime | str | None = None,
) -> str:
    data = result or {}
    target = data.get("target_database") or target_database or "—"
    source = data.get("source_code") or source_code or "—"
    timing_lines = []
    formatted_start = _format_vn_time(started_at)
    formatted_end = _format_vn_time(completed_at)
    formatted_duration = _format_duration(started_at, completed_at)
    if formatted_start:
        timing_lines.append(_line("Bắt đầu", formatted_start))
    if formatted_end:
        timing_lines.append(_line("Hoàn tất" if succeeded else "Kết thúc", formatted_end))
    if formatted_duration:
        timing_lines.append(_line("Thời gian chạy", formatted_duration))
    if succeeded:
        quality = data.get("quality_log") if isinstance(data.get("quality_log"), dict) else {}
        quality_text = (
            f"{quality.get('status')} · {quality.get('rows', 0)} bảng"
            if quality and quality.get("status") != "SKIPPED"
            else "Không cấu hình"
        )
        lines = [
            "✅ SNAPSHOT SSH ĐỒNG BỘ THÀNH CÔNG",
            _line("Pipeline", pipeline_name),
            _line("Mã nguồn", source),
            _line("Run", f"#{run_number}"),
            _line("Snapshot", snapshot_key),
            *timing_lines,
            _line("Đích", target),
            _line("Đối soát", data.get("reconciliation_status", "MATCH")),
            _line("Quality log", quality_text),
            _line("Số bảng", data.get("table_count")),
            _line("Rows nguồn", data.get("source_row_count")),
            _line("Rows đích", data.get("target_row_count")),
            _line("Chênh lệch", data.get("diff_count")),
            _line("DQ errors", data.get("dq_error_count")),
        ]
    else:
        safe_error = (error or "Không rõ lỗi").replace("\x00", " ")[:1500]
        lines = [
            "❌ SNAPSHOT SSH ĐỒNG BỘ THẤT BẠI",
            _line("Pipeline", pipeline_name),
            _line("Mã nguồn", source),
            _line("Run", f"#{run_number}"),
            _line("Snapshot", snapshot_key or "chưa xác định"),
            *timing_lines,
            _line("Giai đoạn", stage),
            _line("Đích", target),
            _line("Lỗi", safe_error),
        ]
    return "\n".join(lines)


async def send_hrm_telegram(
    db: AsyncSession,
    *,
    succeeded: bool,
    pipeline_name: str,
    run_number: int,
    snapshot_key: str | None,
    result: dict[str, Any] | None = None,
    error: str | None = None,
    stage: str | None = None,
    target_database: str | None = None,
    source_code: str | None = None,
    started_at: datetime | str | None = None,
    completed_at: datetime | str | None = None,
) -> HrmTelegramResult:
    """Try to notify operations; notification failure never changes load result."""
    bot_token, api_base, destinations = await resolve_telegram_route(
        db, "snapshot_ssh"
    )
    if not bot_token.strip() or not destinations:
        return HrmTelegramResult(
            status="skipped",
            message="Chưa cấu hình nhóm Telegram cho Snapshot SSH",
        )
    unverified = [item.name for item in destinations if not item.verified]
    if unverified:
        return HrmTelegramResult(
            status="failed",
            message="Nhóm Telegram chưa gửi thử thành công: " + ", ".join(unverified),
        )

    url = f"{api_base.rstrip('/')}/bot{bot_token}/sendMessage"
    text = build_hrm_message(
        succeeded=succeeded,
        pipeline_name=pipeline_name,
        run_number=run_number,
        snapshot_key=snapshot_key,
        result=result,
        error=error,
        stage=stage,
        target_database=target_database,
        source_code=source_code,
        started_at=started_at,
        completed_at=completed_at,
    )
    sent: list[str] = []
    failed: list[str] = []
    for destination in destinations:
        payload = {
            "chat_id": destination.chat_id,
            "text": text,
            "disable_web_page_preview": True,
        }
        last_error = "Không gửi được Telegram"
        for attempt, delay in enumerate((0, 1, 3), start=1):
            if delay:
                await asyncio.sleep(delay)
            try:
                async with httpx.AsyncClient(timeout=10) as client:
                    response = await client.post(url, json=payload)
                body = response.json() if response.content else {}
                if response.status_code == 200 and body.get("ok"):
                    sent.append(destination.name)
                    break
                last_error = str(
                    body.get("description") or f"HTTP {response.status_code}"
                )
                if response.status_code < 500 and response.status_code != 429:
                    break
            except Exception as exc:  # noqa: BLE001 - fail-soft by design
                last_error = f"{type(exc).__name__}: {exc}"
            last_error = last_error.replace(bot_token, "***")
            logger.warning(
                "hrm_telegram_retry",
                destination_id=destination.id,
                attempt=attempt,
                error=last_error[:300],
            )
        else:
            last_error = last_error.replace(bot_token, "***")
        if destination.name not in sent:
            failed.append(f"{destination.name}: {last_error[:200]}")

    if failed:
        return HrmTelegramResult(
            status="failed",
            message=(
                f"Đã gửi {len(sent)}/{len(destinations)} nhóm; lỗi: "
                + "; ".join(failed)
            )[:500],
        )
    return HrmTelegramResult(
        status="sent",
        message=f"Đã gửi tới {len(sent)} nhóm Telegram: {', '.join(sent)}",
    )
