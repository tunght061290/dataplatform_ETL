"""`batch_publish_intents` rows for the Iceberg write-audit-publish.

One open row per serving table (unique partial index), written before the
branch is forked and closed when the branch is published or dropped. Column
use on Iceberg (see migration 111): ``database_name`` namespace,
``base_table`` serving table, ``candidate_table`` staging branch,
``backup_table`` rollback tag ('' when none), ``detail`` the fork evidence.

Phases: ``pending`` (forked, loading or loaded) → ``base_moved`` (verified,
the ``main`` move is being sent) → ``published`` (``main`` moved, refs not yet
tidied) → ``resolved``; or ``abandoned`` (branch dropped, ``main`` untouched).
"""
from __future__ import annotations

import json
from typing import Any, Optional

import asyncpg

from orchestration.assets._pipeline_run_db import asyncpg_dsn

OPEN_PHASES = ("pending", "base_moved", "published")
# A run in one of these still owns its intents; anything else is finished or
# gone, and its open intents are the healer's.
ACTIVE_RUN_STATUSES = ("pending", "queued", "running", "waiting_source", "canceling")


class IntentConflict(RuntimeError):
    """Another live run already has this serving table staged."""


def _row(record: asyncpg.Record) -> dict[str, Any]:
    row = dict(record)
    detail = row.get("detail")
    row["detail"] = json.loads(detail) if isinstance(detail, str) else dict(detail or {})
    for key in ("id", "run_id", "pipeline_table_id", "table_run_id"):
        if row.get(key) is not None:
            row[key] = str(row[key])
    return row


async def upsert(
    run_id: str, namespace: str, table: str, *, branch: str, tag: str, detail: dict[str, Any],
) -> str:
    """Open (or, for a redelivery of the same run, reopen) the table's intent."""
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        async with conn.transaction():
            current = await conn.fetchrow(
                """
                SELECT i.id, i.run_id, r.status AS run_status
                FROM batch_publish_intents i
                LEFT JOIN pipeline_runs r ON r.id = i.run_id
                WHERE i.database_name = $1 AND i.base_table = $2
                  AND i.phase = ANY($3::text[])
                FOR UPDATE OF i
                """,
                namespace, table, list(OPEN_PHASES),
            )
            if current is not None and str(current["run_id"]) != run_id:
                raise IntentConflict(
                    f"Bảng {namespace}.{table} đang được run {current['run_id']} "
                    f"({current['run_status'] or 'không rõ'}) nạp qua nhánh tạm"
                )
            if current is not None:
                await conn.execute(
                    """
                    UPDATE batch_publish_intents
                    SET phase='pending', candidate_table=$2, backup_table=$3,
                        detail=$4::jsonb, validated_rows=NULL, updated_at=now()
                    WHERE id=$1
                    """,
                    current["id"], branch, tag, json.dumps(detail, default=str),
                )
                return str(current["id"])
            return str(await conn.fetchval(
                """
                INSERT INTO batch_publish_intents (
                    pipeline_table_id, run_id, table_run_id, database_name, base_table,
                    candidate_table, backup_table, candidate_version, phase, detail
                )
                SELECT
                    (SELECT ptr.pipeline_table_id FROM pipeline_table_runs ptr
                      WHERE ptr.run_id = $1::uuid AND lower(ptr.sink_table) = lower($3::text)
                      LIMIT 1),
                    $1::uuid,
                    (SELECT ptr.id FROM pipeline_table_runs ptr
                      WHERE ptr.run_id = $1::uuid AND lower(ptr.sink_table) = lower($3::text)
                      LIMIT 1),
                    $2::text, $3::text, $4::text, $5::text, 1, 'pending', $6::jsonb
                RETURNING id
                """,
                run_id, namespace, table, branch, tag, json.dumps(detail, default=str),
            ))
    finally:
        await conn.close()


async def merge_detail(intent_id: str, patch: dict[str, Any]) -> None:
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        await conn.execute(
            "UPDATE batch_publish_intents SET detail = detail || $2::jsonb, "
            "updated_at = now() WHERE id = $1::uuid",
            intent_id, json.dumps(patch, default=str),
        )
    finally:
        await conn.close()


async def set_phase(
    intent_id: str,
    phase: str,
    *,
    detail: Optional[dict[str, Any]] = None,
    validated_rows: Optional[int] = None,
) -> None:
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        await conn.execute(
            """
            UPDATE batch_publish_intents
            SET phase = $2::text,
                detail = detail || $3::jsonb,
                validated_rows = COALESCE($4::bigint, validated_rows),
                updated_at = now(),
                resolved_at = CASE WHEN $2::text IN ('resolved', 'abandoned') THEN now()
                                   ELSE resolved_at END
            WHERE id = $1::uuid
            """,
            intent_id, phase, json.dumps(detail or {}, default=str), validated_rows,
        )
    finally:
        await conn.close()


async def open_for_run(
    run_id: str,
    *,
    tables: Optional[list[str]] = None,
    phases: tuple[str, ...] = OPEN_PHASES,
) -> list[dict[str, Any]]:
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        rows = await conn.fetch(
            """
            SELECT * FROM batch_publish_intents
            WHERE run_id = $1::uuid AND phase = ANY($2::text[])
              AND ($3::text[] IS NULL OR lower(base_table) = ANY($3::text[]))
            ORDER BY base_table
            """,
            run_id, list(phases), [t.casefold() for t in tables] if tables is not None else None,
        )
        return [_row(r) for r in rows]
    finally:
        await conn.close()


async def table_runs(run_id: str) -> dict[str, dict[str, Any]]:
    """This run's table outcomes keyed by the casefolded sink table."""
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        rows = await conn.fetch(
            "SELECT sink_table, status, rows_written, rows_errored "
            "FROM pipeline_table_runs WHERE run_id = $1::uuid",
            run_id,
        )
        return {str(r["sink_table"]).casefold(): dict(r) for r in rows}
    finally:
        await conn.close()


async def demote(run_id: str, tables: list[str], *, status: str, message: str) -> int:
    """A table that loaded but was not published is not a success."""
    if not tables:
        return 0
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        result = await conn.execute(
            """
            UPDATE pipeline_table_runs
            SET status = $3::text, error_message = $4::text,
                finished_at = COALESCE(finished_at, now())
            WHERE run_id = $1::uuid AND lower(sink_table) = ANY($2::text[])
              AND status NOT IN ('failed', 'canceled', 'skipped')
            """,
            run_id, [t.casefold() for t in tables], status, message[:1500],
        )
        await conn.execute(
            """
            UPDATE pipeline_runs r SET
                tables_succeeded = (SELECT COUNT(*) FROM pipeline_table_runs
                                    WHERE run_id = r.id AND status = 'success'),
                tables_failed = (SELECT COUNT(*) FROM pipeline_table_runs
                                 WHERE run_id = r.id AND status IN ('failed', 'canceled'))
            WHERE r.id = $1::uuid
            """,
            run_id,
        )
        return int(result.split()[-1])
    finally:
        await conn.close()


async def orphaned(min_age_seconds: int) -> list[dict[str, Any]]:
    """Open intents whose run is no longer alive to finish them."""
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        rows = await conn.fetch(
            """
            SELECT i.*, r.status AS run_status
            FROM batch_publish_intents i
            LEFT JOIN pipeline_runs r ON r.id = i.run_id
            WHERE i.phase = ANY($1::text[])
              AND i.updated_at < now() - make_interval(secs => $2)
              AND (r.id IS NULL OR r.status <> ALL($3::text[]))
            ORDER BY i.created_at
            """,
            list(OPEN_PHASES), float(min_age_seconds), list(ACTIVE_RUN_STATUSES),
        )
        return [_row(r) for r in rows]
    finally:
        await conn.close()


async def cleanup_backlog(tag_retention_days: int, limit: int) -> list[dict[str, Any]]:
    """Closed intents whose branch removal failed, or whose rollback tag expired."""
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        rows = await conn.fetch(
            """
            SELECT * FROM batch_publish_intents
            WHERE phase IN ('resolved', 'abandoned')
              AND (detail->>'cleanup' = 'pending'
                   OR (backup_table <> '' AND COALESCE(detail->>'tag_removed', '') = ''
                       AND resolved_at < now() - make_interval(days => $1)))
            ORDER BY resolved_at
            LIMIT $2
            """,
            tag_retention_days, limit,
        )
        return [_row(r) for r in rows]
    finally:
        await conn.close()
