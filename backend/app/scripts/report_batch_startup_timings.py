"""Report p50/p95 batch startup timings from the latest pipeline runs.

Usage inside the API container:
    python -m app.scripts.report_batch_startup_timings --limit 100

The first deployment naturally reports partial coverage: old runs predate the
phase timestamps.  The script prints sample count per metric so an empty p95 is
never mistaken for zero latency.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import math
from datetime import datetime
from typing import Any, Iterable

import asyncpg

from app.core.config import settings


def _parse_ts(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None


def _duration_ms(start: Any, end: Any) -> float | None:
    lo, hi = _parse_ts(start), _parse_ts(end)
    if lo is None or hi is None:
        return None
    return max(0.0, (hi - lo).total_seconds() * 1000)


def _percentile(values: list[float], percentile: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    index = max(0, math.ceil(percentile * len(ordered)) - 1)
    return round(ordered[index], 2)


def summarize(rows: Iterable[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    samples: dict[str, list[float]] = {}
    for row in rows:
        raw = row.get("metadata")
        metadata = json.loads(raw) if isinstance(raw, str) else dict(raw or {})
        phase_map = metadata.get("startup_phase_ms") or {}
        for name, value in phase_map.items():
            try:
                samples.setdefault(f"api.{name}", []).append(float(value))
            except (TypeError, ValueError):
                continue
        direct = {
            "api.total": metadata.get("trigger_total_ms"),
            "api.enqueue": metadata.get("enqueue_total_ms"),
            "dispatch.accept_to_prepare": _duration_ms(
                metadata.get("dispatch_accepted_at"),
                metadata.get("preparation_started_at"),
            ),
            "dagster.accept_to_worker": _duration_ms(
                metadata.get("dagster_accepted_at"),
                metadata.get("worker_started_at"),
            ),
            "worker.pre_submit": metadata.get("worker_pre_submit_ms"),
            "dagster.accept_to_seatunnel_submit": _duration_ms(
                metadata.get("dagster_accepted_at"),
                metadata.get("seatunnel_submitted_at"),
            ),
            "seatunnel.submit_to_first_row": _duration_ms(
                metadata.get("seatunnel_submitted_at"), row.get("data_started_at")
            ),
            "enqueue.start_to_seatunnel_submit": _duration_ms(
                metadata.get("enqueue_started_at"),
                metadata.get("seatunnel_submitted_at"),
            ),
            # Works for legacy runs too, though it includes API + queue time.
            "legacy.created_to_worker": _duration_ms(
                row.get("created_at"), row.get("started_at")
            ),
        }
        for name, value in direct.items():
            if value is not None:
                samples.setdefault(name, []).append(float(value))
    return {
        name: {
            "samples": len(values),
            "p50_ms": _percentile(values, 0.50),
            "p95_ms": _percentile(values, 0.95),
            "max_ms": round(max(values), 2),
        }
        for name, values in sorted(samples.items())
    }


async def _load(limit: int) -> list[dict[str, Any]]:
    dsn = settings.DATABASE_URL.replace(
        "postgresql+asyncpg://", "postgresql://", 1
    )
    conn = await asyncpg.connect(dsn)
    try:
        rows = await conn.fetch(
            """
            SELECT r.metadata, r.created_at, r.started_at, r.data_started_at
            FROM pipeline_runs r
            JOIN pipelines p ON p.id=r.pipeline_id
            WHERE p.pipeline_type='batch'
            ORDER BY r.created_at DESC
            LIMIT $1
            """,
            limit,
        )
        return [dict(row) for row in rows]
    finally:
        await conn.close()


async def _main(limit: int) -> None:
    rows = await _load(limit)
    print(json.dumps({"runs_scanned": len(rows), "metrics": summarize(rows)}, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--limit", type=int, default=100)
    args = parser.parse_args()
    asyncio.run(_main(max(1, min(args.limit, 10_000))))
