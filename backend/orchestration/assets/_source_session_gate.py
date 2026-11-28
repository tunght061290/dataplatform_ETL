"""Wait until a session-capped source has room for a wave before submitting it.

An Oracle account's SESSIONS_PER_USER is shared with whoever else logs in as
that account. TTS_COE_view allows five; on 24–25/09 another system held two to
four of them through the working day, so a four-reader wave was refused with
ORA-02391 as soon as its readers connected. Each refusal failed the whole run,
and the retries that followed re-read tens of millions of rows only to be
refused again.

The account's own quota is the only thing that knows how many sessions are
free, and the platform cannot read V$SESSION. So the gate asks the quota
directly: it opens as many sessions as the wave will use, closes them at once,
and only then lets the wave go. If the quota refuses, the wave waits — with
the run's heartbeat kept alive — and asks again. The window between the probe
closing and the readers connecting is a few seconds, so the gate cannot
promise the readers their sessions; it removes the common case, and a refusal
that still happens is retried by the caller.

Only sources with a known, finite session ceiling are gated (the profile limit
recorded on the connection by `source_sessions.ensure_source_session_limit`).
"""
from __future__ import annotations

import asyncio
import json
import re
import time
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Optional

import asyncpg

from app.core.config import settings

# Oracle's ways of saying "no session for you right now": the per-account
# profile limit, and the instance-wide session and process limits.
_SESSION_REFUSAL_RE = re.compile(r"ORA-0(2391|0018|0020)\b")


def is_session_refusal(error_text: str) -> bool:
    return bool(_SESSION_REFUSAL_RE.search(error_text or ""))


def wave_session_need(hocon: str) -> Optional[int]:
    """Sessions a wave's sources open at start, from its rendered job.

    Each JDBC source opens one session per reader, plus one for the split
    enumerator when it must discover its own bounds (a partition column with
    no bounds given). None when the job cannot be read.
    """
    try:
        cfg = json.loads(hocon)
    except (TypeError, ValueError):
        return None
    sources = cfg.get("source")
    if isinstance(sources, dict):
        sources = [sources]
    if not isinstance(sources, list):
        return None
    need = 0
    for block in sources:
        if not isinstance(block, dict):
            continue
        if str(block.get("plugin_name") or "").casefold() != "jdbc":
            continue
        need += max(1, int(block.get("parallelism") or 1))
        if block.get("partition_column") and not (
            block.get("partition_lower_bound") and block.get("partition_upper_bound")
        ):
            need += 1
    return need or None


def wave_sink_tables(hocon: str) -> Optional[list[str]]:
    """Physical sink tables a wave writes, in order; None when unreadable."""
    try:
        cfg = json.loads(hocon)
    except (TypeError, ValueError):
        return None
    sinks = cfg.get("sink")
    if isinstance(sinks, dict):
        sinks = [sinks]
    if not isinstance(sinks, list):
        return None
    out: list[str] = []
    for block in sinks:
        table = block.get("table") if isinstance(block, dict) else None
        if table and str(table) not in out:
            out.append(str(table))
    return out or None


_WORKING_SUFFIX_RE = re.compile(r"(_v\d+|__rr_[0-9a-fA-F]{8})$")


def base_table_name(physical: str) -> str:
    """`X_v2` / `X__rr_1a2b3c4d` → `X`: the name a table run is recorded under."""
    return _WORKING_SUFFIX_RE.sub("", physical)


@dataclass
class SourceQuota:
    limit: int
    params: dict[str, Any]


async def source_quota(pipeline_id: str) -> Optional[SourceQuota]:
    """The pipeline source's hard session ceiling and how to log in, if any."""
    from app.core.security import decrypt_password

    dsn = settings.DATABASE_URL.replace("postgresql+asyncpg://", "postgresql://", 1)
    conn = await asyncpg.connect(dsn)
    try:
        row = await conn.fetchrow(
            """
            SELECT c.db_type, c.host, c.port, c.database_name, c.username,
                   c.encrypted_password, c.password_iv, c.extra
            FROM pipelines p JOIN connections c ON c.id = p.source_connection_id
            WHERE p.id = $1::uuid
            """,
            pipeline_id,
        )
    finally:
        await conn.close()
    if row is None or str(row["db_type"] or "").lower() != "oracle":
        return None
    extra = row["extra"]
    if isinstance(extra, str):
        try:
            extra = json.loads(extra)
        except ValueError:
            extra = {}
    raw_limit = (extra or {}).get("source_sessions_per_user")
    try:
        limit = int(raw_limit)
    except (TypeError, ValueError):
        return None  # unlimited or unknown: nothing to gate
    if limit < 1 or not row["encrypted_password"]:
        return None
    return SourceQuota(
        limit=limit,
        params={
            "host": row["host"],
            "port": row["port"],
            "service": row["database_name"],
            "user": row["username"],
            "password": decrypt_password(
                bytes(row["encrypted_password"]), bytes(row["password_iv"])
            ),
        },
    )


def _probe_sync(params: dict[str, Any], need: int) -> tuple[bool, int, str]:
    """Open `need` sessions, close them all; (all opened, how many, refusal)."""
    from app.services.codegen.numeric_profile import _connect_oracle_sync

    opened: list[Any] = []
    refusal = ""
    try:
        for _ in range(need):
            try:
                opened.append(_connect_oracle_sync(params))
            except Exception as exc:  # noqa: BLE001
                text = " ".join(str(exc).split())
                if is_session_refusal(text):
                    refusal = text[:200]
                    break
                raise
    finally:
        for session in opened:
            try:
                session.close()
            except Exception:  # noqa: BLE001
                pass
    return (not refusal, len(opened), refusal)


async def wait_for_sessions(
    quota: SourceQuota,
    need: int,
    *,
    heartbeat: Callable[[], Awaitable[None]],
    canceled: Callable[[], Awaitable[bool]],
    log: Callable[[str], None],
    label: str,
    max_wait_sec: Optional[int] = None,
) -> dict[str, Any]:
    """Block until `need` sessions can be opened on the source, or give up.

    Returns what happened, for the run's log and metadata. Never raises for a
    refusal: the caller submits either way, and a refusal at submit is handled
    like any other.
    """
    need = max(1, min(int(need), quota.limit))
    budget = (
        settings.BATCH_SOURCE_SESSION_WAIT_MAX_SEC
        if max_wait_sec is None else max_wait_sec
    )
    waits = (30, 60, 120)
    started = time.monotonic()
    attempt = 0
    while True:
        attempt += 1
        try:
            ok, opened, refusal = await asyncio.to_thread(
                _probe_sync, quota.params, need
            )
        except Exception as exc:  # noqa: BLE001 — not a quota answer
            log(f"{label}: không kiểm được session nguồn ({type(exc).__name__}); gửi đợt luôn")
            return {"outcome": "probe_error", "attempts": attempt}
        waited = round(time.monotonic() - started)
        if ok:
            if attempt > 1:
                log(f"{label}: nguồn đã đủ {need}/{quota.limit} session sau {waited}s chờ — gửi đợt")
            return {"outcome": "free", "attempts": attempt, "waited_sec": waited}
        held_elsewhere = quota.limit - opened
        if await canceled():
            return {"outcome": "canceled", "attempts": attempt, "waited_sec": waited}
        if waited >= budget:
            log(
                f"{label}: sau {waited}s nguồn vẫn chỉ mở được {opened}/{need} session "
                f"(nơi khác đang giữ khoảng {held_elsewhere}/{quota.limit}); gửi đợt, "
                "có thể bị từ chối"
            )
            return {"outcome": "gave_up", "attempts": attempt, "waited_sec": waited,
                    "held_elsewhere": held_elsewhere}
        pause = min(waits[min(attempt - 1, len(waits) - 1)], max(1, budget - waited))
        log(
            f"{label}: tài khoản nguồn đang bị nơi khác giữ khoảng {held_elsewhere}/"
            f"{quota.limit} session, đợt này cần {need} — đợi {pause}s rồi kiểm lại"
        )
        await heartbeat()
        slept = 0
        while slept < pause:
            step = min(15, pause - slept)
            await asyncio.sleep(step)
            slept += step
            await heartbeat()
