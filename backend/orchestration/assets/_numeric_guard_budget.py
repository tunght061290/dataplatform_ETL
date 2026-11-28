"""Keep the numeric guard from holding a run hostage to a scan it cannot finish.

The guard proves a table's NUMBER columns fit their DECIMAL casts with one full
scan of the source, allowed `NUMERIC_GUARD_TIMEOUT_SEC`. On a big enough table
the scan never ends in time; the guard then lets the run through anyway, but
left the columns marked for review, so every later run waited the full timeout
again for the same non-answer (CSS.PHANGIAO_KH, 217 GB, 30 minutes per run,
01/10). A table over the scan budget is now skipped up front, and a scan that
times out is recorded so the next run does not repeat it. Either way the reason
is written next to the columns; nothing claims they were verified.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Optional

import asyncpg

from orchestration.assets._pipeline_run_db import asyncpg_dsn


def is_timeout(exc: BaseException) -> bool:
    """The driver's own call timeout, as opposed to a dropped connection."""
    text = str(exc)
    return isinstance(exc, TimeoutError) or "DPY-4024" in text or "ORA-03156" in text


async def source_table_sizes(pipeline_id: str) -> dict[tuple[str, str], int]:
    """Estimated source size per (schema, table) of the pipeline, from the catalog."""
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        rows = await conn.fetch(
            """
            SELECT COALESCE(pt.source_schema, '') AS schema_name,
                   pt.source_table, stc.size_bytes_est
            FROM pipelines p
            JOIN pipeline_tables pt ON pt.pipeline_id = p.id
            JOIN source_table_cache stc
              ON stc.connection_id = p.source_connection_id
             AND stc.schema_name = COALESCE(pt.source_schema, '')
             AND stc.table_name = pt.source_table
            WHERE p.id = $1::uuid AND stc.size_bytes_est IS NOT NULL
            """,
            pipeline_id,
        )
    finally:
        await conn.close()
    return {
        (r["schema_name"].upper(), r["source_table"].upper()): int(r["size_bytes_est"])
        for r in rows
    }


def over_scan_budget(size_bytes: Optional[int], budget_gb: float) -> bool:
    return bool(size_bytes) and budget_gb > 0 and size_bytes > budget_gb * 1024 ** 3


async def waive_guard_review(
    pipeline_table_id: Optional[str], columns: list[str], reason: str
) -> None:
    """Clear the review markers without claiming a guard ran.

    `checked_at` moves forward so the review falls due again only after
    `BATCH_NUMERIC_PROFILE_TTL_DAYS`, not on the very next run.
    """
    if not pipeline_table_id or not columns:
        return
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        row = await conn.fetchrow(
            "SELECT numeric_profile FROM pipeline_tables WHERE id=$1::uuid",
            pipeline_table_id,
        )
        if row is None or not row["numeric_profile"]:
            return
        profile = json.loads(row["numeric_profile"])
        profile_cols = dict(profile.get("columns", {}))
        now = datetime.now(timezone.utc).isoformat()
        for name in columns:
            current = profile_cols.get(name)
            if not isinstance(current, dict):
                continue
            profile_cols[name] = {
                **current,
                "needs_review": False,
                "guard_waived_at": now,
                "guard_waived_reason": reason[:300],
            }
        profile["columns"] = profile_cols
        profile["checked_at"] = now
        if not any(isinstance(v, dict) and v.get("needs_review") for v in profile_cols.values()):
            profile.pop("review_due_at", None)
        await conn.execute(
            "UPDATE pipeline_tables SET numeric_profile=$1::jsonb WHERE id=$2::uuid",
            json.dumps(profile),
            pipeline_table_id,
        )
    finally:
        await conn.close()
