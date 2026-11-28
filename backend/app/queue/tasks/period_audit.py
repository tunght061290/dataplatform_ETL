"""Arq cron — the period audit (OpenSpec 012). See `app.modules.period_audit`."""
from __future__ import annotations

from typing import Any


async def period_audit(ctx: dict) -> dict[str, Any]:
    from app.modules.period_audit.service import run_period_audit

    return await run_period_audit()
