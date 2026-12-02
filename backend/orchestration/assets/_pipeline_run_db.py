"""DB helpers cho `ingest_pipeline` op (asyncpg trực tiếp, không dùng SQLA).

Tách khỏi `seatunnel.py` để giữ file <300 dòng (CLAUDE.md rule). Module này
KHÔNG có dagster dependency — chỉ là raw asyncpg utilities cho asset.
"""
import asyncio
import contextlib
import json
import logging
import time
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Optional

import asyncpg

from app.core.config import settings

logger = logging.getLogger(__name__)

# Sprint E1 — Prometheus metrics (import lazy bên trong fn để tránh side-effects
# khi orchestration được load bởi Dagster code-location process).


def asyncpg_dsn() -> str:
    """Convert SQLAlchemy `postgresql+asyncpg://...` → asyncpg DSN."""
    return settings.DATABASE_URL.replace(
        "postgresql+asyncpg://", "postgresql://", 1
    )


# [SS fork 2026-08-07] Removed `datalake_dsn()` helper — trước dùng
# settings.DATALAKE_USER/PASSWORD (root/root_password, legacy PG datalake của
# stack SR). Sink SS truy cập qua aiomysql + LAKEHOUSE_URL creds; hàm helper
# đã xoá vì mọi call site đã migrate (truncate_full_load_targets,
# _query_max_watermark_singlestore).


async def mark_running(run_id: str) -> None:
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        await conn.execute(
            "UPDATE pipeline_runs SET status='running', started_at=$1, "
            "heartbeat_at=$1 WHERE id=$2::uuid",
            datetime.now(timezone.utc),
            run_id,
        )
    finally:
        await conn.close()


async def update_heartbeat(run_id: str) -> None:
    """[088 / 2026-06-11 liveness] Nhịp tim của ingest poll loop. Sweeper
    chỉ reap khi heartbeat stale (op chết thật) — run batch dài hợp lệ có
    heartbeat tươi sẽ không bao giờ bị reap nhầm (sự cố b4c38dcd).
    Best-effort: lỗi PG transient không được giết poll loop."""
    try:
        conn = await asyncpg.connect(asyncpg_dsn())
        try:
            await conn.execute(
                "UPDATE pipeline_runs SET heartbeat_at=$1 WHERE id=$2::uuid",
                datetime.now(timezone.utc),
                run_id,
            )
        finally:
            await conn.close()
    except Exception:  # noqa: BLE001 — heartbeat lỗi ≠ run lỗi
        pass


async def numeric_profiles_by_table_id(table_ids: list[str]) -> dict[str, dict[str, Any]]:
    """``{pipeline_table_id: numeric_profile}`` as stored now; missing ids are left out."""
    ids = [str(t) for t in table_ids if t]
    if not ids:
        return {}
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        rows = await conn.fetch(
            "SELECT id::text AS id, numeric_profile FROM pipeline_tables WHERE id = ANY($1::uuid[])",
            ids,
        )
    finally:
        await conn.close()
    out: dict[str, dict[str, Any]] = {}
    for row in rows:
        raw = row["numeric_profile"]
        if isinstance(raw, str):
            try:
                raw = json.loads(raw)
            except ValueError:
                raw = None
        out[row["id"]] = raw if isinstance(raw, dict) else {}
    return out


async def update_numeric_profile_columns(
    pipeline_table_id: str, corrections: dict[str, dict[str, Any]],
) -> None:
    """[2026-06-11 numeric fidelity] Self-heal từ deferred guard: merge
    corrections {COL: {p, s, origin, ...}} vào pipeline_tables.numeric_profile
    → run KẾ TIẾP codegen đúng kiểu (scheduled tự lành, manual 1 click)."""
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        row = await conn.fetchrow(
            "SELECT numeric_profile FROM pipeline_tables WHERE id=$1::uuid",
            pipeline_table_id,
        )
        if row is None:
            return
        # A table moved into a new pipeline stores JSON null until its first run.
        profile = (json.loads(row["numeric_profile"]) if row["numeric_profile"] else None) or {}
        cols = dict(profile.get("columns") or {})
        reviewed_at = datetime.now(timezone.utc).isoformat()
        cols.update({
            name: {
                **value,
                "needs_review": False,
                "last_guarded_at": reviewed_at,
            }
            for name, value in corrections.items()
        })
        profile["columns"] = cols
        profile["checked_at"] = reviewed_at
        profile.pop("review_due_at", None)
        await conn.execute(
            "UPDATE pipeline_tables SET numeric_profile=$1::jsonb "
            "WHERE id=$2::uuid",
            json.dumps(profile),
            pipeline_table_id,
        )
    finally:
        await conn.close()

    # Sprint E1 — Prometheus
    try:
        from app.core.metrics import pipeline_runs_active
        pipeline_runs_active.inc()
    except Exception:
        pass


async def mark_numeric_profile_reviewed(
    pipeline_table_id: str, columns: list[str]
) -> None:
    """Clear risk-review markers after a successful exact guard query.

    A failed/timeout guard deliberately leaves the markers intact so the next
    run retries instead of treating an unverified profile as fresh.
    """
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        row = await conn.fetchrow(
            "SELECT numeric_profile FROM pipeline_tables WHERE id=$1::uuid",
            pipeline_table_id,
        )
        if row is None:
            return
        profile = json.loads(row["numeric_profile"]) if row["numeric_profile"] else {}
        profile_cols = dict(profile.get("columns", {}))
        reviewed_at = datetime.now(timezone.utc).isoformat()
        for name in columns:
            current = profile_cols.get(name)
            if not isinstance(current, dict):
                continue
            current = dict(current)
            current["needs_review"] = False
            current["last_guarded_at"] = reviewed_at
            profile_cols[name] = current
        profile["columns"] = profile_cols
        profile["checked_at"] = reviewed_at
        if not any(
            isinstance(value, dict) and value.get("needs_review")
            for value in profile_cols.values()
        ):
            profile.pop("review_due_at", None)
        await conn.execute(
            "UPDATE pipeline_tables SET numeric_profile=$1::jsonb "
            "WHERE id=$2::uuid",
            json.dumps(profile),
            pipeline_table_id,
        )
    finally:
        await conn.close()


async def run_metadata(run_id: str) -> dict[str, Any]:
    """The run's metadata as recorded so far; {} when absent."""
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        raw = await conn.fetchval(
            "SELECT metadata FROM pipeline_runs WHERE id=$1::uuid", run_id,
        )
    finally:
        await conn.close()
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except ValueError:
            return {}
    return raw if isinstance(raw, dict) else {}


async def merge_run_metadata(run_id: str, patch: dict[str, Any]) -> None:
    """Atomically merge top-level observability/delivery metadata."""
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        await conn.execute(
            "UPDATE pipeline_runs SET metadata="
            "COALESCE(metadata, '{}'::jsonb) || $1::jsonb "
            "WHERE id=$2::uuid",
            json.dumps(patch, default=str),
            run_id,
        )
    finally:
        await conn.close()


async def record_abandoned_seatunnel_job(
    run_id: str,
    job_name: str,
    *,
    reason: str = "submit_unconfirmed",
) -> None:
    """Atomically record a SeaTunnel jobName abandoned by this run (e.g.
    `BATCH_SUBMIT_UNCONFIRMED`). Concurrent table jobs in the same run merge
    into `metadata->'abandoned_seatunnel_jobs'` without overwriting siblings,
    so `batch_orphan_job_reaper` can stop a delayed job even while the parent
    run is still `running` for other tables."""
    entry = {
        job_name: {
            "abandoned_at": datetime.now(timezone.utc).isoformat(),
            "reason": reason,
        }
    }
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        await conn.execute(
            """
            UPDATE pipeline_runs
            SET metadata = jsonb_set(
                COALESCE(metadata, '{}'::jsonb),
                '{abandoned_seatunnel_jobs}',
                COALESCE(metadata->'abandoned_seatunnel_jobs', '{}'::jsonb) || $1::jsonb,
                true
            )
            WHERE id = $2::uuid
            """,
            json.dumps(entry, default=str),
            run_id,
        )
    finally:
        await conn.close()


async def record_post_run_delivery(
    run_id: str,
    channel: str,
    status: str,
    *,
    detail: Optional[dict[str, Any]] = None,
) -> None:
    """Persist idempotent repair state in the existing JSONB metadata bag."""
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        async with conn.transaction():
            raw = await conn.fetchval(
                "SELECT metadata FROM pipeline_runs WHERE id=$1::uuid FOR UPDATE",
                run_id,
            )
            metadata = json.loads(raw) if isinstance(raw, str) else dict(raw or {})
            deliveries = dict(metadata.get("post_run_delivery") or {})
            previous = dict(deliveries.get(channel) or {})
            deliveries[channel] = {
                "status": status,
                "attempts": int(previous.get("attempts") or 0) + 1,
                "updated_at": datetime.now(timezone.utc).isoformat(),
                **({"detail": detail} if detail else {}),
            }
            metadata["post_run_delivery"] = deliveries
            await conn.execute(
                "UPDATE pipeline_runs SET metadata=$1::jsonb WHERE id=$2::uuid",
                json.dumps(metadata, default=str),
                run_id,
            )
    finally:
        await conn.close()


async def mark_telegram_pending(run_id: str) -> None:
    """Open the delivery ledger for a run that ended outside `mark_terminal`.

    `batch_post_run_repair` replays only runs carrying this entry, so a run
    failed by the readiness gate gets the same second chance as any other.
    """
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        await conn.execute(
            """
            UPDATE pipeline_runs
            SET metadata = COALESCE(metadata, '{}'::jsonb) || jsonb_build_object(
                'batch_telegram', COALESCE(metadata->'batch_telegram',
                    '{"version":1,"status":"pending","attempts":0}'::jsonb))
            WHERE id=$1::uuid
            """,
            run_id,
        )
    finally:
        await conn.close()


async def mark_terminal(
    run_id: str,
    *,
    status: str,
    rows_read: int,
    rows_written: int,
    rows_errored: int,
    bytes_read: int,
    bytes_written: int,
    error_message: Optional[str],
    started_ts: float,
) -> None:
    from app.services.batch_failure import batch_error_message
    error_message = batch_error_message(error_message)
    duration = max(0, int(time.time() - started_ts))
    pipeline_id: Optional[str] = None
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        await conn.execute(
            """
            UPDATE pipeline_runs
            SET status=$1::varchar, finished_at=$2, duration_seconds=$3,
                rows_read=$4, rows_written=$5, rows_errored=$6,
                bytes_read=$7, bytes_written=$8, error_message=$9,
                -- Both uses of $1 are cast to the column's own type. Without
                -- that, the assignment deduces varchar and the comparison
                -- against bare literals deduces text, and asyncpg refuses the
                -- statement outright: "inconsistent types deduced for
                -- parameter $1". This is the last write of every batch run, so
                -- the failure lands after the data has already been promoted —
                -- every pipeline reported failed while serving correct data.
                metadata = CASE
                    WHEN $1::varchar IN ('success','failed','partial_success')
                    THEN COALESCE(metadata, '{}'::jsonb) || jsonb_build_object(
                        'batch_telegram', COALESCE(metadata->'batch_telegram',
                            '{"version":1,"status":"pending","attempts":0}'::jsonb))
                    ELSE metadata END
            WHERE id=$10::uuid
            """,
            status,
            datetime.now(timezone.utc),
            duration,
            int(rows_read),
            int(rows_written),
            int(rows_errored),
            int(bytes_read) if bytes_read else None,
            int(bytes_written) if bytes_written else None,
            error_message,
            run_id,
        )
        row = await conn.fetchrow(
            "SELECT pipeline_id FROM pipeline_runs WHERE id=$1::uuid",
            run_id,
        )
        if row:
            pipeline_id = str(row["pipeline_id"])
    finally:
        await conn.close()

    # Sprint E1 — Prometheus metrics
    try:
        from app.core.metrics import (
            pipeline_runs_active,
            pipeline_runs_total,
            pipeline_run_duration_seconds,
            pipeline_rows_processed_total,
        )
        pipeline_runs_active.dec()
        if pipeline_id:
            pipeline_runs_total.labels(
                pipeline_id=pipeline_id, status=status
            ).inc()
            pipeline_run_duration_seconds.labels(
                pipeline_id=pipeline_id
            ).observe(float(duration))
            pipeline_rows_processed_total.labels(
                pipeline_id=pipeline_id, direction="read"
            ).inc(int(rows_read or 0))
            pipeline_rows_processed_total.labels(
                pipeline_id=pipeline_id, direction="written"
            ).inc(int(rows_written or 0))
    except Exception:
        pass

    # Sprint F1 — Notification dispatch on terminal status. Proposal 002
    # adds 'partial_success' so operators get an inbox/email when some
    # tables of a multi-table batch landed and others did not (actionable
    # via the "Retry failed tables" button).
    if pipeline_id and status in ("success", "failed", "partial_success"):
        try:
            from app.modules.notifications.emit import emit_event_standalone
            from app.modules.notifications.schemas import NotificationEvent

            await _emit_pipeline_terminal_event(
                pipeline_id=pipeline_id,
                run_id=run_id,
                status=status,
                rows_written=rows_written,
                error_message=error_message,
            )
        except Exception:
            pass


async def _emit_pipeline_terminal_event(
    *,
    pipeline_id: str,
    run_id: str,
    status: str,
    rows_written: int,
    error_message: Optional[str],
    operational_only: bool = False,
) -> None:
    """Lookup pipeline owner/name and emit PIPELINE_SUCCESS/FAILED."""
    from app.modules.notifications.emit import emit_event_standalone
    from app.modules.notifications.schemas import NotificationEvent

    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        row = await conn.fetchrow(
            "SELECT name, created_by FROM pipelines WHERE id=$1::uuid",
            pipeline_id,
        )
    finally:
        await conn.close()

    from app.services.batch_failure import batch_error_message
    error_message = batch_error_message(error_message)
    name = row["name"] if row else pipeline_id
    owner = row["created_by"] if row else None
    try:
        alert = await _alert_context(run_id, error_message)
    except Exception:  # noqa: BLE001 — the alert still goes out without it
        alert = {}
    source_wait = alert.get("kind") == "source_not_ready"

    if status == "success":
        loaded = await _lookup_loaded_tables(run_id)
        listed = _describe_loaded(loaded)
        body = f"Đã ghi {rows_written:,} bản ghi"
        body += f" vào {len(loaded)} bảng:\n{listed}" if listed else "."
        event = NotificationEvent(
            event_type="PIPELINE_SUCCESS",
            severity="info",
            resource_type="pipeline",
            resource_id=pipeline_id,
            resource_name=name,
            owner_user_id=owner,
            title=f"✅ Pipeline thành công: {name}",
            body=body,
            action_url=f"/pipelines/{pipeline_id}/runs/{run_id}",
            event_metadata={
                "run_id": run_id,
                "rows_written": rows_written,
                "loaded_tables": [name for name, _ in loaded],
                "alert": alert,
            },
        )
    elif status == "partial_success":
        # [Proposal 002 / 2026-05-28] Mixed outcome — actionable.
        # Action URL deep-links to the run detail page where the user can
        # see the per-table grid + click "Retry failed tables". The body
        # surfaces the failed table count so the inbox preview is useful
        # at a glance.
        succ, fail = await _lookup_run_table_counts(run_id)
        failed_names = await _lookup_failed_table_names(run_id)
        listed = _describe_tables(failed_names)
        event = NotificationEvent(
            event_type="PIPELINE_PARTIAL_SUCCESS",
            severity="warning",
            resource_type="pipeline",
            resource_id=pipeline_id,
            resource_name=name,
            owner_user_id=owner,
            title=f"⚠️ Pipeline một phần thành công: {name}",
            body=(
                f"{succ} bảng OK, {fail} bảng lỗi"
                + (f": {listed}." if listed else ".")
                + " Mở run detail để chạy lại các bảng lỗi."
            ),
            action_url=f"/pipelines/{pipeline_id}/runs/{run_id}",
            event_metadata={
                "run_id": run_id,
                "tables_succeeded": succ,
                "tables_failed": fail,
                "failed_tables": failed_names,
                "alert": alert,
            },
        )
    else:
        failed_names = await _lookup_failed_table_names(run_id)
        listed = _describe_tables(failed_names)
        detail = error_message or "Pipeline kết thúc với trạng thái failed."
        event = NotificationEvent(
            event_type="PIPELINE_FAILED",
            # The source not being ready yet is a delay, not a broken load:
            # nothing was read, nothing was written, and it heals itself the
            # moment the upstream flag lands.
            severity="warning" if source_wait else "error",
            resource_type="pipeline",
            resource_id=pipeline_id,
            resource_name=name,
            owner_user_id=owner,
            title=(f"🟡 Chờ nguồn quá hạn: {name}" if source_wait
                   else f"❌ Pipeline thất bại: {name}"),
            body=(
                f"Bảng chưa xong ({len(failed_names)}): {listed}.\n{detail}"
                if listed else detail
            ),
            action_url=f"/pipelines/{pipeline_id}/runs/{run_id}",
            event_metadata={
                "run_id": run_id,
                "error": error_message,
                "failed_tables": failed_names,
                "alert": alert,
            },
        )
    if operational_only:
        from app.core.database import AsyncSessionLocal
        from app.modules.notifications.operational import dispatch_operational_event
        async with AsyncSessionLocal() as session:
            await dispatch_operational_event(session, event)
    else:
        await emit_event_standalone(event)


def _iso(value) -> Optional[str]:
    return value.isoformat() if value is not None else None


async def _alert_context(run_id: str, error_message: Optional[str]) -> dict:
    """What a team chat needs to read one run without opening the UI.

    Which attempt this was — the scheduled run, its automatic retry, the
    reconciler's catch-up or somebody's manual run — when it ran, and for
    every table that did not land, why and since when its data is stale.
    Without these, four alerts about one bad morning read as four outages,
    and an alert about the source not being ready reads as a broken load.
    """
    from app.services.batch_failure import describe_batch_failure

    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        run = await conn.fetchrow(
            """
            SELECT r.pipeline_id::text AS pipeline_id, r.triggered_by, r.is_retry,
                   r.run_number, r.created_at, r.started_at, r.finished_at,
                   r.metadata->>'scheduled_occurrence' AS occurrence,
                   parent.metadata->>'scheduled_occurrence' AS parent_occurrence,
                   r.metadata->'readiness'->>'failed_check_id' AS readiness_check_id,
                   r.metadata->'readiness'->>'elapsed_s' AS readiness_elapsed_s,
                   p.schedule_type, u.username, u.full_name
            FROM pipeline_runs r
            JOIN pipelines p ON p.id = r.pipeline_id
            LEFT JOIN pipeline_runs parent ON parent.id = r.parent_run_id
            LEFT JOIN users u ON u.id = r.triggered_by_user
            WHERE r.id = $1::uuid
            """,
            run_id,
        )
        if run is None:
            return {}
        occurrence = run["occurrence"] or run["parent_occurrence"]
        attempt = None
        if run["triggered_by"] == "reconcile" and occurrence:
            attempt = await conn.fetchval(
                """
                SELECT count(*) FROM pipeline_runs
                WHERE pipeline_id = $1::uuid AND triggered_by = 'reconcile'
                  AND metadata->>'scheduled_occurrence' = $2::text
                  AND created_at <= $3
                """,
                run["pipeline_id"],
                occurrence,
                run["created_at"],
            )
        tables = await conn.fetch(
            """
            SELECT COALESCE(tr.source_table, tr.sink_table) AS name, tr.status,
                   tr.error_message, pt.last_success_at
            FROM pipeline_table_runs tr
            LEFT JOIN pipeline_tables pt ON pt.id = tr.pipeline_table_id
            WHERE tr.run_id = $1::uuid
            ORDER BY tr.ordinal
            """,
            run_id,
        )
        # The reconciler only reloads pipelines that have loaded on their own
        # before; a failure it will not retry has to be posted at once.
        reconcilable = await conn.fetchval(
            """
            SELECT EXISTS (
                SELECT 1 FROM pipeline_runs r
                JOIN pipeline_table_runs tr ON tr.run_id = r.id
                WHERE r.pipeline_id = $1::uuid AND r.triggered_by <> 'manual'
                  AND tr.status = 'success')
            """,
            run["pipeline_id"],
        )
        check_name = None
        if run["readiness_check_id"]:
            check_name = await conn.fetchval(
                "SELECT name FROM pipeline_readiness_checks WHERE id::text = $1::text",
                run["readiness_check_id"],
            )
    finally:
        await conn.close()

    failed = []
    for table in tables:
        if table["status"] == "success":
            continue
        reason = None
        if table["error_message"]:
            described = describe_batch_failure(table["error_message"])
            reason = described.summary + (
                "" if described.code == "BATCH_EXECUTION_FAILED" else f" [{described.code}]"
            )
        failed.append({
            "table": str(table["name"] or "?"),
            "status": table["status"],
            "reason": reason,
            "last_success_at": _iso(table["last_success_at"]),
        })
    source_wait = str(error_message or "").lstrip().startswith("Readiness timeout")
    try:
        waited = int(float(run["readiness_elapsed_s"])) if run["readiness_elapsed_s"] else None
    except ValueError:
        waited = None
    return {
        "system": settings.TELEGRAM_SYSTEM_LABEL,
        "trigger": str(run["triggered_by"] or ""),
        "is_retry": bool(run["is_retry"]),
        "run_number": run["run_number"],
        "user": run["full_name"] or run["username"],
        "scheduled": str(run["schedule_type"] or "") == "cron",
        "occurrence": occurrence,
        "started_at": _iso(run["started_at"] or run["created_at"]),
        "finished_at": _iso(run["finished_at"]) or datetime.now(timezone.utc).isoformat(),
        "attempt": int(attempt) if attempt else None,
        "max_attempts": int(settings.BATCH_FRESHNESS_MAX_ATTEMPTS),
        "reconcile_enabled": bool(settings.BATCH_FRESHNESS_RECONCILE_ENABLED),
        "reconcilable": bool(reconcilable),
        "tables_total": len(tables),
        "tables_ok": sum(1 for table in tables if table["status"] == "success"),
        "failed": failed[:_ALERT_TABLE_LIMIT],
        "failed_count": len(failed),
        "kind": "source_not_ready" if source_wait else None,
        "readiness_check": check_name,
        "readiness_wait_s": waited,
    }


async def _lookup_run_table_counts(run_id: str) -> tuple[int, int]:
    """Read tables_succeeded / tables_failed for the notification body."""
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        row = await conn.fetchrow(
            "SELECT tables_succeeded, tables_failed FROM pipeline_runs WHERE id=$1::uuid",
            run_id,
        )
        if not row:
            return 0, 0
        return int(row["tables_succeeded"] or 0), int(row["tables_failed"] or 0)
    finally:
        await conn.close()


# Enough names to act on without turning a phone alert into a wall of text.
_ALERT_TABLE_LIMIT = 12


async def _lookup_failed_table_names(run_id: str) -> list[str]:
    """Which tables of this run did not finish, in the operator's order.

    A count alone ("3 bảng lỗi") sends the operator to the UI to find out
    which — the alert is the thing they read at 4am on a phone, so it has to
    name them.
    """
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        rows = await conn.fetch(
            """
            SELECT source_table, sink_table
            FROM pipeline_table_runs
            WHERE run_id=$1::uuid AND status <> 'success'
            ORDER BY ordinal
            """,
            run_id,
        )
    finally:
        await conn.close()
    return [
        str(row["source_table"] or row["sink_table"] or "?") for row in rows
    ]


def _describe_tables(names: list[str]) -> str:
    """`a, b, c` — truncated with a count so the tail is never silently lost."""
    if not names:
        return ""
    shown = ", ".join(names[:_ALERT_TABLE_LIMIT])
    extra = len(names) - _ALERT_TABLE_LIMIT
    return f"{shown} và {extra} bảng khác" if extra > 0 else shown


async def _lookup_loaded_tables(run_id: str) -> list[tuple[str, int]]:
    """Which tables this run loaded, and how many rows each took.

    A run total on its own does not tell the operator what actually landed.
    A fourteen-table pipeline reporting "3,646,045 rows" leaves them opening
    the UI to find out whether the table they care about is among them —
    which is the question the alert exists to answer.
    """
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        rows = await conn.fetch(
            """
            SELECT source_table, sink_table, rows_written
            FROM pipeline_table_runs
            WHERE run_id=$1::uuid AND status='success'
            ORDER BY ordinal
            """,
            run_id,
        )
    finally:
        await conn.close()
    return [
        (str(row["source_table"] or row["sink_table"] or "?"),
         int(row["rows_written"] or 0))
        for row in rows
    ]


# Higher than the failure cap: this is the list an operator checks to confirm
# the table they care about actually landed, so truncating it defeats the
# point. The live pipelines top out at fourteen tables and Telegram allows far
# more text than this costs.
_SUCCESS_TABLE_LIMIT = 25


def _describe_loaded(tables: list[tuple[str, int]]) -> str:
    """One line per table, capped, with the remainder counted rather than cut."""
    if not tables:
        return ""
    shown = [f"• {name}: {rows:,}" for name, rows in tables[:_SUCCESS_TABLE_LIMIT]]
    extra = len(tables) - _SUCCESS_TABLE_LIMIT
    if extra > 0:
        shown.append(f"• … và {extra} bảng khác")
    return "\n".join(shown)


async def update_progress(
    run_id: str,
    *,
    rows_read: int,
    rows_written: int,
    rows_errored: int,
    bytes_read: int,
    bytes_written: int,
) -> None:
    """Cập nhật incremental metrics trong khi poll (mỗi 3s) — cho FE realtime.
    Chỉ update khi status='running' để tránh race ghi đè terminal status.

    [2026-06-23] data_started_at: set lần đầu thấy rows_written > 0. FE tính
    rec/s = rows / (now - data_started_at) thay vì started_at → loại bỏ
    30-60s overhead (numeric probe / submit) làm con số sai thấp 2-5×."""
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        await conn.execute(
            """
            UPDATE pipeline_runs
            SET rows_read=$1, rows_written=$2, rows_errored=$3,
                bytes_read=$4, bytes_written=$5, heartbeat_at=NOW(),
                data_started_at = CASE
                    -- [2026-06-24] $2 ép bigint cả 2 nơi: gán cột (bigint) +
                    -- so sánh. Nếu để `$2 > 0`, asyncpg suy $2 = int4 từ literal
                    -- 0 nhưng bigint từ cột → AmbiguousParameterError, làm MỌI
                    -- run batch chết ngay ở update_progress đầu tiên.
                    WHEN data_started_at IS NULL AND $2 > 0::bigint THEN NOW()
                    ELSE data_started_at
                END
            WHERE id=$6::uuid AND status='running'
            """,
            int(rows_read),
            int(rows_written),
            int(rows_errored),
            int(bytes_read) if bytes_read else None,
            int(bytes_written) if bytes_written else None,
            run_id,
        )
    finally:
        await conn.close()


async def is_cancel_requested(run_id: str) -> bool:
    """API set status='canceling' → asset detect và call stop_job."""
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        row = await conn.fetchrow(
            "SELECT status FROM pipeline_runs WHERE id=$1::uuid", run_id
        )
        return bool(row and row["status"] == "canceling")
    finally:
        await conn.close()


async def run_still_open(run_id: str) -> Optional[str]:
    """The run's status while nothing has finalized it yet, else None."""
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        row = await conn.fetchrow(
            "SELECT status FROM pipeline_runs WHERE id=$1::uuid", run_id
        )
    finally:
        await conn.close()
    status = row["status"] if row else None
    return status if status in ("pending", "queued", "running", "canceling") else None


async def aggregate_table_run_status(run_id: str) -> str:
    """Recompute the run's status from its table runs after a late failure.

    Used when a step after the load (range replace, promotion) fails one table:
    the run is `partial_success` when others landed, `failed` when none did.
    """
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        counts = await conn.fetchrow(
            """
            SELECT COUNT(*) FILTER (WHERE status = 'success') AS succeeded,
                   COUNT(*) FILTER (WHERE status IN ('failed', 'canceled')) AS failed,
                   COUNT(*) AS total
            FROM pipeline_table_runs WHERE run_id = $1::uuid
            """,
            run_id,
        )
        succeeded = int(counts["succeeded"] or 0)
        failed = int(counts["failed"] or 0)
        total = int(counts["total"] or 0)
        await conn.execute(
            "UPDATE pipeline_runs SET tables_succeeded=$1, tables_failed=$2 "
            "WHERE id=$3::uuid",
            succeeded, failed, run_id,
        )
    finally:
        await conn.close()
    if total and succeeded == total:
        return "success"
    return "partial_success" if succeeded else "failed"


async def mark_table_runs_terminal(
    run_id: str,
    *,
    status: str,
    total_rows_read: int,
    total_rows_written: int,
    started_ts: float,
    error_message: Optional[str] = None,
    keep_published: bool = False,
) -> None:
    """[D-028] Terminal fallback when exact per-table metrics are unavailable.

    Never divide aggregate counters equally across tables: that fabricates
    values (the historical 117,414 × 3 UI bug). A single-table run can safely
    inherit the aggregate; multi-table rows stay zero/unknown until an exact
    sink-aware finalizer supplies them.

    ``keep_published`` leaves ``success`` rows alone: a later wave that fails
    before submitting must not relabel the tables earlier waves already
    published — the retry planner would reload them for nothing.
    """
    duration = max(0, int(time.time() - started_ts))
    now = datetime.now(timezone.utc)
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        rows = await conn.fetch(
            "SELECT id FROM pipeline_table_runs WHERE run_id=$1::uuid"
            + (" AND status <> 'success'" if keep_published else ""),
            run_id,
        )
        n = len(rows)
        if n == 0:
            # Pipeline cũ (chưa migrate) hoặc trigger trước khi backfill.
            return
        r_read = int(total_rows_read) if n == 1 else 0
        r_written = int(total_rows_written) if n == 1 else 0
        for row in rows:
            await conn.execute(
                """
                UPDATE pipeline_table_runs
                SET status=$1::varchar, finished_at=$2, duration_seconds=$3,
                    rows_read=$4, rows_written=$5, error_message=$6,
                    started_at = COALESCE(started_at, $7)
                WHERE id=$8
                """,
                status,
                now,
                duration,
                r_read,
                r_written,
                error_message,
                datetime.fromtimestamp(started_ts, tz=timezone.utc),
                row["id"],
            )
        succeeded = n if status == "success" else 0
        failed = n if status in ("failed", "canceled") else 0
        if keep_published:
            kept = await conn.fetchval(
                "SELECT COUNT(*) FROM pipeline_table_runs "
                "WHERE run_id=$1::uuid AND status='success'",
                run_id,
            )
            succeeded += int(kept or 0) if status != "success" else 0
        await conn.execute(
            """
            UPDATE pipeline_runs
            SET tables_succeeded=$1, tables_failed=$2
            WHERE id=$3::uuid
            """,
            succeeded,
            failed,
            run_id,
        )
    finally:
        await conn.close()


async def mark_table_runs_preflight_failed(
    run_id: str,
    *,
    table_errors: dict[str, str],
    started_ts: float,
) -> None:
    """Finalize preflight per table without copying one error to every row.

    Tables that actually violate the sink contract become ``failed`` and are
    eligible for targeted retry. Other tables become ``canceled`` because the
    all-or-nothing job was never submitted; they are not reported as failures.
    """
    duration = max(0, int(time.time() - started_ts))
    now = datetime.now(timezone.utc)
    started_at = datetime.fromtimestamp(started_ts, tz=timezone.utc)
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        async with conn.transaction():
            rows = await conn.fetch(
                """
                SELECT id, sink_table
                FROM pipeline_table_runs
                WHERE run_id=$1::uuid
                ORDER BY ordinal
                """,
                run_id,
            )
            failed = 0
            for row in rows:
                table_error = table_errors.get(str(row["sink_table"]))
                if table_error:
                    status = "failed"
                    error = table_error
                    failed += 1
                else:
                    status = "canceled"
                    error = (
                        "Không chạy vì preflight của bảng khác lỗi; SeaTunnel "
                        "chưa được submit và dữ liệu đích chưa bị thay đổi."
                    )
                await conn.execute(
                    """
                    UPDATE pipeline_table_runs
                    SET status=$1::varchar, finished_at=$2, duration_seconds=$3,
                        rows_read=0, rows_written=0, error_message=$4,
                        started_at=COALESCE(started_at, $5)
                    WHERE id=$6
                    """,
                    status,
                    now,
                    duration,
                    error,
                    started_at,
                    row["id"],
                )
            await conn.execute(
                """
                UPDATE pipeline_runs
                SET tables_succeeded=0, tables_failed=$1
                WHERE id=$2::uuid
                """,
                failed,
                run_id,
            )
    finally:
        await conn.close()


# Identifier validator — MySQL-wire DDL does not parameterize table names.
# Restrict to characters already enforced at create/update time.
def _safe_ident(name: str) -> str:
    if not name or not all(c.isalnum() or c == "_" for c in name):
        raise ValueError(f"Invalid SQL identifier: {name!r}")
    return name


async def begin_full_load_maintenance(run_id: str, targets: list[str]) -> list[str]:
    """Atomically claim physical targets before the destructive boundary.

    Rows are locked in deterministic order so overlapping pipelines cannot
    both pass preflight and TRUNCATE the same SingleStore table.  All targets
    are claimed or none are.
    """
    safe_targets = sorted({_safe_ident(name) for name in targets})
    if not safe_targets or settings.USE_ICEBERG_SINK:
        return []
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        async with conn.transaction():
            await conn.executemany(
                """
                INSERT INTO batch_table_refresh_states(target_table, state)
                VALUES($1, 'ready')
                ON CONFLICT (target_table) DO NOTHING
                """,
                [(name,) for name in safe_targets],
            )
            rows = await conn.fetch(
                """
                SELECT target_table, active_run_id
                FROM batch_table_refresh_states
                WHERE target_table = ANY($1::text[])
                ORDER BY target_table
                FOR UPDATE
                """,
                safe_targets,
            )
            busy = [
                row["target_table"]
                for row in rows
                if row["active_run_id"] is not None
                and str(row["active_run_id"]) != run_id
            ]
            if busy:
                raise RuntimeError(
                    "Bảng đích đang được full-load bởi run khác: "
                    + ", ".join(busy)
                )
            await conn.execute(
                """
                UPDATE batch_table_refresh_states
                SET state='maintenance', active_run_id=$1::uuid,
                    state_changed_at=NOW(), maintenance_started_at=NOW(),
                    truncate_started_at=NULL, truncated_at=NULL,
                    error_message=NULL
                WHERE target_table = ANY($2::text[])
                """,
                run_id,
                safe_targets,
            )
        return safe_targets
    finally:
        await conn.close()


async def mark_full_load_refresh_state(
    run_id: str,
    state: str,
    *,
    targets: Optional[list[str]] = None,
    error_message: Optional[str] = None,
) -> int:
    """Move targets owned by ``run_id`` through the refresh state machine."""
    if state not in {"maintenance", "loading", "verifying", "failed"}:
        raise ValueError(f"Invalid batch refresh state: {state}")
    safe_targets = (
        sorted({_safe_ident(name) for name in targets}) if targets is not None else None
    )
    if safe_targets == [] or settings.USE_ICEBERG_SINK:
        return 0
    clauses = ["active_run_id=$1::uuid"]
    args: list[Any] = [run_id, state, error_message]
    if safe_targets is not None:
        clauses.append("target_table = ANY($4::text[])")
        args.append(safe_targets)
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        result = await conn.execute(
            f"""
            UPDATE batch_table_refresh_states
            SET state=$2::varchar, state_changed_at=NOW(), error_message=$3::text,
                truncate_started_at=CASE
                    WHEN $2::varchar='maintenance' THEN NOW()
                    ELSE truncate_started_at END,
                truncated_at=CASE
                    WHEN $2::varchar='loading' THEN NOW() ELSE truncated_at END,
                active_run_id=CASE WHEN $2::varchar='failed'
                    THEN NULL ELSE active_run_id END
            WHERE {' AND '.join(clauses)}
            """,
            *args,
        )
        return int(result.rsplit(" ", 1)[-1])
    finally:
        await conn.close()


async def ensure_sink_namespace(pipeline_id: str) -> None:
    """Đảm bảo Iceberg namespace (`sink_database`) tồn tại TRƯỚC khi SeaTunnel
    sink createTable.

    SeaTunnel Iceberg connector chỉ `createTable` chứ KHÔNG `createNamespace`
    → nếu namespace bị xoá / chưa bootstrap thì submit-job fail với
    `NoSuchNamespaceException` (Handle save mode failed). CDC service đã
    `ensure_namespace` (cdc_oracle.pipeline_service); batch trước đây ngầm dựa vào
    bootstrap `init-starrocks.sh` nên fragile. Self-heal cho parity với CDC.
    Idempotent — `ensure_namespace` swallow AlreadyExists. (audit 2026-05-31)
    """
    if not settings.USE_ICEBERG_SINK:
        return
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        ns = await conn.fetchval(
            "SELECT sink_database FROM pipelines WHERE id=$1::uuid", pipeline_id
        )
    finally:
        await conn.close()
    if not ns:
        return
    # ensure_namespace là sync PyIceberg REST call → chạy trong thread để không
    # block event loop của Dagster op.
    from app.integrations.iceberg_client import ensure_namespace

    await asyncio.to_thread(ensure_namespace, ns)


async def truncate_full_load_targets(
    pipeline_id: str,
    *,
    targets: Optional[list[str]] = None,
) -> list[str]:
    """[Fix duplicate-key 2026-05-14] TRUNCATE sink tables trước khi SeaTunnel
    submit cho `sync_mode='full_load'`.

    Nguyên nhân gốc: SeaTunnel JDBC sink với `generate_sink_sql=true` chỉ
    generate INSERT, không có TRUNCATE step → run thứ 2 collision PK.

    Hành vi:
    - `targets` được truyền từ API → chỉ TRUNCATE đúng bảng full-load thuộc
      subset của run. `[]` nghĩa là incremental/backfill, tuyệt đối không
      fallback về mode cấp pipeline.
    - `targets=None` → compatibility cho run config cũ: resolve per-table mode
      từ metadata, không lấy pipeline mode rồi truncate toàn bộ như trước.
    - Pipeline không có pipeline_tables (lazy/pattern chưa expand) → skip.
    - USE_ICEBERG_SINK=true → skip (Iceberg sink dùng SeaTunnel `data_save_mode`
      để overwrite; không có PG sink table để TRUNCATE — stress-test 2026-05-20).

    Returns: list tên bảng vật lý đã truncate (cho logging).
    """
    # [stress-test 2026-05-20 / fullload-iceberg fix 2026-05-26] Iceberg sink
    # bypass TRUNCATE: sink data nằm trong MinIO/Iceberg, không có PG sink.
    # SeaTunnel Iceberg connector handle overwrite qua `data_save_mode=DROP_DATA`
    # trong HOCON (template `seatunnel_iceberg_sink.hocon.j2` render
    # conditional theo `sync_mode` — full_load=DROP_DATA, incremental=APPEND_DATA).
    # Trước 2026-05-26 template hardcode APPEND_DATA → bypass này gây cộng dồn
    # rows mỗi run (bug 28x explosion).
    if settings.USE_ICEBERG_SINK:
        return []

    if targets is not None:
        # [] is a meaningful contract: this run contains no full-load table.
        if not targets:
            return []
        sink_tables = [_safe_ident(name) for name in targets]
    else:
        meta = await asyncpg.connect(asyncpg_dsn())
        try:
            pipe = await meta.fetchrow(
                """
                SELECT sync_mode, sink_table
                FROM pipelines WHERE id=$1::uuid
                """,
                pipeline_id,
            )
            if not pipe:
                return []
            rows = await meta.fetch(
                """
                SELECT sink_table, sync_mode, sink_version
                FROM pipeline_tables
                WHERE pipeline_id=$1::uuid
                ORDER BY ordinal
                """,
                pipeline_id,
            )
            if rows:
                sink_tables = []
                for row in rows:
                    effective_mode = row["sync_mode"] or pipe["sync_mode"]
                    if effective_mode != "full_load":
                        continue
                    base = _safe_ident(row["sink_table"])
                    version = row["sink_version"] or 1
                    sink_tables.append(
                        base if version <= 1 else f"{base}_v{version}"
                    )
            elif pipe["sync_mode"] == "full_load" and pipe["sink_table"]:
                sink_tables = [_safe_ident(pipe["sink_table"])]
            else:
                sink_tables = []
            if not sink_tables:
                return []
        finally:
            await meta.close()

    # Full-load contract: retain the validated target schema and remove rows
    # with TRUNCATE.  Schema evolution belongs to the non-destructive preflight
    # above this function; DROP+recreate here would erase keys/distribution,
    # grants and other SingleStore table options.
    #
    # Sink = SingleStore (MySQL wire), aiomysql qua LAKEHOUSE_URL creds
    # (BỎ settings.DATALAKE_* cũ = root/root_password sai). Namespace flat:
    # bảng vật lý sống bare trong LAKEHOUSE_DATABASE, không schema layer.
    import aiomysql

    from app.core.starrocks_dsn import parse_starrocks_dsn

    cfg = parse_starrocks_dsn(settings.STARROCKS_URL)
    from app.core.lakehouse_dsn import managed_lakehouse_database

    lakehouse_db = managed_lakehouse_database()
    if not lakehouse_db:
        raise RuntimeError(
            "LAKEHOUSE_DATABASE chưa cấu hình — không thể TRUNCATE sink SS"
        )
    connect_kwargs = cfg.aiomysql_kwargs(
        connect_timeout=30, include_db=False
    )
    connect_kwargs["db"] = lakehouse_db
    conn = await aiomysql.connect(**connect_kwargs)
    try:
        cur = await conn.cursor()
        try:
            # Pre-filter: only TRUNCATE existing tables. On the first run the
            # JDBC sink creates the table, so there is nothing to truncate.
            in_placeholders = ", ".join(["%s"] * len(sink_tables))
            await cur.execute(
                f"SELECT TABLE_NAME FROM information_schema.tables "
                f"WHERE TABLE_SCHEMA=%s AND TABLE_NAME IN ({in_placeholders})",
                (lakehouse_db, *sink_tables),
            )
            existing = {row[0] for row in await cur.fetchall()}
            targets = [t for t in sink_tables if t in existing]
            if not targets:
                return []
        finally:
            await cur.close()
    finally:
        conn.close()

    async def _table_is_empty(table: str, timeout: float) -> bool:
        """Resolve the ambiguous result of a client-side DDL timeout.

        SingleStore DDL is distributed.  Closing a client after its local
        timeout does not prove that the already-started TRUNCATE failed.  An
        exact ``LIMIT 1`` probe is cheap and distinguishes the only state we
        require (empty) without a full COUNT scan.
        """
        verify_conn = await aiomysql.connect(**connect_kwargs)
        try:
            verify_cur = await verify_conn.cursor()
            try:
                await asyncio.wait_for(
                    verify_cur.execute(f"SELECT 1 FROM `{table}` LIMIT 1"),
                    timeout=timeout,
                )
                return await verify_cur.fetchone() is None
            finally:
                await verify_cur.close()
        finally:
            verify_conn.close()

    async def _blocked_query_detail(table: str) -> str:
        """Best-effort lock evidence for the operator-facing error message."""
        diag_conn = None
        try:
            diag_conn = await aiomysql.connect(**connect_kwargs)
            diag_cur = await diag_conn.cursor()
            try:
                await asyncio.wait_for(
                    diag_cur.execute(
                        "SELECT BLOCKING_TYPE, BLOCKING_QUERY_TEXT "
                        "FROM information_schema.MV_BLOCKED_QUERIES "
                        "WHERE UPPER(QUERY_TEXT) LIKE %s LIMIT 1",
                        (f"%{table.upper()}%",),
                    ),
                    timeout=2.0,
                )
                row = await diag_cur.fetchone()
                if row:
                    blocker = " ".join(str(value or "") for value in row)
                    return blocker[:300]
            finally:
                await diag_cur.close()
        except Exception as exc:  # noqa: BLE001 - diagnostics must not mask DDL
            logger.warning(
                "singlestore_truncate_lock_diagnostic_unavailable table=%s error=%s",
                table,
                exc,
            )
        finally:
            if diag_conn is not None:
                diag_conn.close()
        # MV_BLOCKED_QUERIES needs the cluster-wide PROCESS privilege, which the
        # lakehouse owner does not grant to this application user. Naming the
        # session that holds the lock is therefore permanently out of reach —
        # state that as a fact rather than as an action the operator cannot
        # take. The DDL liveness probe below still separates the two causes
        # that actually change what the operator does.
        return "không xem được phiên đang giữ khoá (thiếu quyền PROCESS)"

    async def _ddl_is_globally_stuck(probe_timeout: float) -> Optional[bool]:
        """Can *any* DDL run on this database right now?

        Deliberately not a pre-flight gate: a scratch table cannot predict a
        lock on a specific target, and probing every healthy run would add a
        distributed DDL round-trip for nothing.  Run only after the real
        TRUNCATE has already failed, to attribute the failure correctly.

        A blocked target and a database whose DDL queue is stuck produce the
        same operator-facing symptom but need completely different responses,
        and the message used to name only the table — sending the operator to
        investigate a table that was never the problem.

        Returns True when even a trivial DDL cannot complete, False when one
        can, and None when the probe itself could not be evaluated.
        """
        probe = "_dp_ddl_liveness_probe"
        probe_conn = None
        try:
            probe_conn = await aiomysql.connect(**connect_kwargs)
            probe_cur = await probe_conn.cursor()
            try:
                await asyncio.wait_for(
                    probe_cur.execute(
                        f"CREATE TABLE IF NOT EXISTS `{probe}` (id INT)"
                    ),
                    timeout=probe_timeout,
                )
            except asyncio.TimeoutError:
                return True
            # Best-effort cleanup; a leftover empty probe table is harmless and
            # `IF NOT EXISTS` makes the next probe reuse it.
            with contextlib.suppress(Exception):
                await asyncio.wait_for(
                    probe_cur.execute(f"DROP TABLE IF EXISTS `{probe}`"),
                    timeout=probe_timeout,
                )
            await probe_cur.close()
            return False
        except Exception as exc:  # noqa: BLE001 - diagnostics must not mask DDL
            logger.warning(
                "singlestore_ddl_liveness_probe_failed error=%s", exc
            )
            return None
        finally:
            if probe_conn is not None:
                probe_conn.close()

    async def _execute_truncate(table: str) -> None:
        ddl_conn = await aiomysql.connect(**connect_kwargs)
        try:
            ddl_cur = await ddl_conn.cursor()
            try:
                await ddl_cur.execute(f"TRUNCATE TABLE `{table}`")
            finally:
                await ddl_cur.close()
        finally:
            ddl_conn.close()

    # TRUNCATE takes a table DDL lock and may wait for existing DML. Running
    # multiple distributed DDL statements concurrently made the client result
    # ambiguous in production: both targets became empty but one coroutine
    # timed out, so the run was incorrectly failed. Serialize this tiny control
    # plane phase; data loading itself remains parallel inside SeaTunnel.
    truncated: list[str] = []
    timeout = max(
        1.0, float(settings.BATCH_SINGLESTORE_TRUNCATE_TIMEOUT_SEC)
    )
    attempts = max(1, int(settings.BATCH_SINGLESTORE_TRUNCATE_ATTEMPTS))
    for table in targets:
        started = time.monotonic()
        # Do not enqueue an unnecessary distributed DDL against an already
        # empty recovery target. Besides saving startup time, this prevents a
        # timed-out TRUNCATE from executing late after the reload has begun.
        # LIMIT 1 is exact for emptiness and does not scan/count the table.
        if await _table_is_empty(
            table, timeout=min(5.0, max(1.0, timeout / 4.0))
        ):
            logger.info(
                "singlestore_truncate_skipped_already_empty table=%s "
                "elapsed_s=%.3f",
                table,
                time.monotonic() - started,
            )
            truncated.append(table)
            continue
        # The lakehouse is a shared cluster: another team's long analytical
        # query holds a read lock that a distributed TRUNCATE has to queue
        # behind.  One attempt then failed the whole run — including sibling
        # tables that were free — for a blocker that typically clears in
        # seconds.  Retry a bounded number of times before failing closed.
        for attempt in range(1, attempts + 1):
            task = asyncio.create_task(_execute_truncate(table))
            done, _ = await asyncio.wait({task}, timeout=timeout)
            if task in done:
                # Propagate the real server-side error, if any.
                await task
                logger.info(
                    "singlestore_truncate_completed table=%s attempt=%d "
                    "elapsed_s=%.3f",
                    table,
                    attempt,
                    time.monotonic() - started,
                )
                break

            blocker = await _blocked_query_detail(table)
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

            # A distributed TRUNCATE can finish on the server just as the
            # client deadline expires. Accept only an exact, independently
            # verified empty table; otherwise fail closed and never submit the
            # sink job against an unknown target state.
            try:
                empty = await _table_is_empty(
                    table, timeout=min(5.0, max(1.0, timeout / 4.0))
                )
            except Exception:  # noqa: BLE001 - converted to deterministic error
                empty = False
            if empty:
                logger.warning(
                    "singlestore_truncate_client_timeout_but_empty table=%s "
                    "attempt=%d elapsed_s=%.3f blocker=%s",
                    table,
                    attempt,
                    time.monotonic() - started,
                    blocker,
                )
                break
            if attempt >= attempts:
                stuck = await _ddl_is_globally_stuck(
                    min(20.0, max(5.0, timeout / 3.0))
                )
                if stuck:
                    raise RuntimeError(
                        f"DDL trên database SingleStore `{lakehouse_db}` đang kẹt "
                        "toàn cục: ngay cả CREATE TABLE trên bảng nháp cũng "
                        f"không xong. Bảng `{table}` KHÔNG phải nguyên nhân — "
                        "đọc dữ liệu vẫn bình thường. Cần DBA SingleStore xử "
                        "lý hàng đợi DDL của database này; đã dừng trước khi "
                        "nạp dữ liệu"
                    )
                raise RuntimeError(
                    f"TRUNCATE `{table}` không xong sau {attempt} lần thử "
                    f"(mỗi lần {timeout:g} giây) trong khi DDL của database "
                    f"`{lakehouse_db}` vẫn chạy được, nên bảng này đang bị khoá "
                    f"riêng; blocker={blocker}; đã dừng trước khi nạp dữ liệu"
                )
            logger.warning(
                "singlestore_truncate_blocked_retrying table=%s attempt=%d/%d "
                "elapsed_s=%.3f blocker=%s",
                table,
                attempt,
                attempts,
                time.monotonic() - started,
                blocker,
            )
            await asyncio.sleep(min(15.0, 2.0 * attempt))
        truncated.append(table)

    return truncated


async def failed_full_load_targets(
    run_id: str,
    *,
    candidates: Optional[list[str]] = None,
) -> list[str]:
    """Return serving full-load targets that did not finish successfully.

    SeaTunnel JDBC metrics can classify tables independently after a failed or
    canceled multi-table job.  Cleanup must retain completed targets and empty
    only failed/canceled ones; truncating every table would destroy legitimate
    partial-success output. Guarded schema candidates (``sink_version > 1``)
    are intentionally excluded: they are isolated from the serving name and
    must remain available as validation evidence and for an idempotent retry.
    """
    candidate_map: Optional[dict[str, str]] = None
    if candidates is not None:
        candidate_map = {
            _safe_ident(name).casefold(): _safe_ident(name)
            for name in candidates
        }
        if not candidate_map:
            return []

    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        rows = await conn.fetch(
            """
            SELECT ptr.sink_table,
                   COALESCE(pt.sink_version, 1) AS sink_version
            FROM pipeline_table_runs ptr
            JOIN pipeline_runs pr ON pr.id=ptr.run_id
            JOIN pipelines p ON p.id=pr.pipeline_id
            LEFT JOIN pipeline_tables pt ON pt.id=ptr.pipeline_table_id
            WHERE ptr.run_id=$1::uuid
              AND COALESCE(pt.sync_mode, p.sync_mode)='full_load'
              AND COALESCE(pt.sink_version, 1)=1
              AND ptr.status <> 'success'
            ORDER BY ptr.ordinal
            """,
            run_id,
        )
    finally:
        await conn.close()

    result: list[str] = []
    seen: set[str] = set()
    for row in rows:
        base = _safe_ident(str(row["sink_table"]))
        version = int(row["sink_version"] or 1)
        physical = base if version <= 1 else f"{base}_v{version}"
        physical = _safe_ident(physical)
        if candidate_map is not None:
            matched = candidate_map.get(physical.casefold())
            if matched is None:
                continue
            physical = matched
        key = physical.casefold()
        if key not in seen:
            seen.add(key)
            result.append(physical)
    return result


async def finalize_table_runs(
    run_id: str,
    *,
    seatunnel_job_id: Optional[str],
    raw_terminal_status: str,
    error_message: Optional[str],
    total_rows_read: int,
    total_rows_written: int,
    started_ts: float,
    table_metrics: Optional[dict[str, dict[str, Any]]] = None,
    fail_closed_targets: Optional[list[str]] = None,
    scope_metrics: Optional[dict[str, dict[str, Any]]] = None,
) -> str:
    """[Proposal 002] Decide per-table outcomes + return aggregate run status.

    Branches on `settings.BATCH_PARTIAL_SUCCESS_ENABLED` ∧ `USE_ICEBERG_SINK`:

    - **Flag ON + Iceberg sink**: invoke `PipelinePostmortemService` to probe
      Iceberg per sink table. Returns its aggregate (`success` /
      `partial_success` / `failed` / `canceled`). Per-table rows are updated
      with real per-table outcomes + rows_written from snapshot summary.

    - **SingleStore sink**: consume SeaTunnel's exact ``TableSink*`` maps,
      verify interrupted full-load counts in SingleStore, and classify each
      table independently. No aggregate equal-split is used.

    - **Iceberg flag OFF / post-mortem raises**: fall back to the legacy
      marker for backwards compatibility with deployments that have no
      per-table catalog signal.

    Always returns a status the caller should pass to `mark_terminal()` so
    the run row + notification + Prometheus all see the SAME final status.

    Args:
        run_id: pipeline_runs.id.
        seatunnel_job_id: SeaTunnel job id (post-mortem stamps each table row).
        raw_terminal_status: 'success' | 'failed' | 'canceled' from Zeta.
        error_message: SeaTunnel-derived error string (passed to postmortem
            as the `fallback_error` for tables with no snapshot).
        total_rows_read / total_rows_written: aggregate metrics from
            SeaTunnel poll output (used only in legacy fallback path).
        started_ts: epoch seconds of run start (used only in legacy path).

    Returns:
        Final aggregate status (str). May differ from `raw_terminal_status`
        only when post-mortem found mixed outcomes → `partial_success`.
    """
    if not settings.USE_ICEBERG_SINK:
        from orchestration.assets._singlestore_run_metrics import (
            finalize_singlestore_table_runs,
        )

        return await finalize_singlestore_table_runs(
            run_id,
            seatunnel_job_id=seatunnel_job_id,
            raw_terminal_status=raw_terminal_status,
            error_message=error_message,
            table_metrics=table_metrics or {},
            started_ts=started_ts,
            scope_metrics=scope_metrics,
        )

    if raw_terminal_status == "success":
        from orchestration.assets._batch_transport_evidence import persist_terminal_evidence
        await persist_terminal_evidence(
            run_id, seatunnel_job_id, table_metrics or {}, scope=scope_metrics,
        )

    # A parallel full-load target is complete only when every APPEND sink
    # vertex finishes.  A fresh Iceberg snapshot from one shard is therefore
    # not proof of success when the engine reports FAILED/CANCELED.  Stamp
    # these rows terminal first so the general post-mortem cannot promote a
    # partial table from its latest snapshot.
    if fail_closed_targets and raw_terminal_status in {"failed", "canceled"}:
        safe_targets = sorted({_safe_ident(name) for name in fail_closed_targets})
        terminal = "canceled" if raw_terminal_status == "canceled" else "failed"
        now = datetime.now(timezone.utc)
        duration = max(0, int(time.time() - started_ts))
        conn = await asyncpg.connect(asyncpg_dsn())
        try:
            await conn.execute(
                """
                UPDATE pipeline_table_runs
                SET status=$1::varchar, finished_at=$2,
                    duration_seconds=$3, rows_read=0, rows_written=0,
                    error_message=$4,
                    started_at=COALESCE(started_at, $5),
                    seatunnel_job_id=COALESCE(seatunnel_job_id, $6)
                WHERE run_id=$7::uuid
                  AND sink_table = ANY($8::text[])
                """,
                terminal,
                now,
                duration,
                error_message or (
                    "SeaTunnel job canceled before every partition committed"
                    if terminal == "canceled"
                    else "SeaTunnel job failed before every partition committed"
                ),
                datetime.fromtimestamp(started_ts, tz=timezone.utc),
                seatunnel_job_id,
                run_id,
                safe_targets,
            )
        finally:
            await conn.close()

    use_postmortem = (
        settings.BATCH_PARTIAL_SUCCESS_ENABLED and settings.USE_ICEBERG_SINK
    )
    if use_postmortem:
        try:
            # Import inside the branch — keeps Dagster code-server cold-start
            # path from importing PyIceberg when the flag is off.
            from app.services.pipeline_postmortem_service import (
                PipelinePostmortemService,
            )

            service = PipelinePostmortemService(asyncpg_dsn())
            result = await service.evaluate_run(
                run_id,
                seatunnel_job_id=seatunnel_job_id,
                fallback_error=error_message,
                raw_terminal_status=raw_terminal_status,
                # One finished wave: the later waves' tables are not loaded
                # yet and must not be judged (they have nothing to show).
                only_sink_tables=list(scope_metrics) if scope_metrics else None,
            )
            # Post-mortem updated per-table rows + tables_succeeded/failed
            # counters. No need to call mark_table_runs_terminal — return
            # the aggregate for mark_terminal to use as the run.status.
            try:
                from app.core.metrics import (
                    pipeline_partial_success_total,
                    pipeline_postmortem_duration_seconds,
                )
                pipeline_postmortem_duration_seconds.observe(
                    max(0.0, time.time() - started_ts)
                )
                if result.aggregate_status == "partial_success":
                    pid = await _lookup_pipeline_id(run_id) or ""
                    pipeline_partial_success_total.labels(
                        pipeline_id=pid
                    ).inc()
            except Exception:
                # Metrics are best-effort; don't fail post-mortem on counter
                # registry hiccups.
                pass

            # [Proposal 002] Audit trail for partial_success. NHNN TT09
            # auditors need to query 'did the platform ever fall back to
            # partial?' without grepping structlog. Fires only on the
            # mixed-outcome branch (success/failed already have their own
            # events via PIPELINE_RUN_END elsewhere).
            if result.aggregate_status == "partial_success":
                try:
                    from app.modules.audit.schemas import CreateAuditLog
                    from app.modules.audit.service import log_event_standalone

                    pid = await _lookup_pipeline_id(run_id) or ""
                    await log_event_standalone(CreateAuditLog(
                        event_type="PIPELINE_RUN_PARTIAL_SUCCESS",
                        resource_type="pipeline_run",
                        resource_id=run_id,
                        resource_name=f"pipeline:{pid}",
                        message=(
                            f"Post-mortem: {result.succeeded}/{result.total} "
                            f"bảng OK, {result.failed} bảng lỗi"
                        ),
                        metadata={
                            "pipeline_id": pid,
                            "tables_succeeded": result.succeeded,
                            "tables_failed": result.failed,
                            "failed_ordinals": sorted(result.errors.keys()),
                        },
                    ))
                except Exception:
                    pass
            # [FINAL_BATCH Section 18+21+64 / 2026-08-17] Feed planner state
            # from this run's successful per-table samples.  Safe: hook
            # swallows its own exceptions so a diagnostic glitch cannot
            # block run closure.
            try:
                from app.services.batch.finalize_hooks import (
                    record_run_samples,
                )
                pid_for_samples = await _lookup_pipeline_id(run_id) or ""
                if pid_for_samples:
                    await record_run_samples(
                        pipeline_id=pid_for_samples, run_id=run_id,
                    )
            except Exception:
                pass
            return result.aggregate_status
        except Exception as exc:  # noqa: BLE001
            if scope_metrics:
                # A wave's early publish is an optimisation: the legacy marker
                # below would stamp every table of the run, loaded or not.
                # The end of the run judges these tables again.
                raise
            # Postmortem MUST NOT block the run lifecycle. Log + fall through
            # to legacy marking so the orchestrator can still close the run.
            # Operator can inspect `pipeline_table_runs.status='running'`
            # rows + the audit log to debug.
            try:
                from app.modules.audit.service import log_event_standalone
                from app.modules.audit.schemas import CreateAuditLog

                await log_event_standalone(CreateAuditLog(
                    event_type="DATA_UPDATE",
                    status="failure",
                    resource_type="pipeline_run",
                    resource_id=run_id,
                    message=f"Post-mortem failed, used legacy marking: {exc}",
                    metadata={"phase": "postmortem", "error": str(exc)[:300]},
                ))
            except Exception:
                pass

    # Legacy path (flag OFF, non-Iceberg sink, or postmortem raised).
    await mark_table_runs_terminal(
        run_id,
        status=raw_terminal_status,
        total_rows_read=total_rows_read,
        total_rows_written=total_rows_written,
        started_ts=started_ts,
        error_message=error_message,
    )
    # [FINAL_BATCH Section 18+21+64 / 2026-08-17] Legacy path samples too
    # — same rationale as the postmortem branch above.
    try:
        from app.services.batch.finalize_hooks import record_run_samples
        pid_for_samples = await _lookup_pipeline_id(run_id) or ""
        if pid_for_samples:
            await record_run_samples(
                pipeline_id=pid_for_samples, run_id=run_id,
            )
    except Exception:
        pass
    return raw_terminal_status


async def terminal_metrics_from_table_runs(
    run_id: str, fallback: dict[str, int],
) -> dict[str, int]:
    """Keep run-level totals consistent with finalized per-table results."""
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        row = await conn.fetchrow(
            """
            SELECT COUNT(*) AS n,
                   COUNT(*) FILTER (
                     WHERE status IN ('success','failed','canceled','partial_success')
                   ) AS terminal_n,
                   COUNT(seatunnel_job_id) AS job_metric_n,
                   COALESCE(SUM(rows_read), 0) AS rows_read,
                   COALESCE(SUM(rows_written), 0) AS rows_written,
                   COALESCE(SUM(rows_errored), 0) AS rows_errored,
                   COALESCE(SUM(bytes_read), 0) AS bytes_read,
                   COALESCE(SUM(bytes_written), 0) AS bytes_written
            FROM pipeline_table_runs WHERE run_id=$1::uuid
            """,
            run_id,
        )
    finally:
        await conn.close()
    if (
        not row or not row["n"] or row["terminal_n"] != row["n"]
        or row["job_metric_n"] != row["n"]
    ):
        return fallback
    # Source counters cannot be mapped per table for JDBC jobs because Zeta
    # reports every source as `default.default.default`. Preserve the exact
    # aggregate source counters from job-info; reconcile sink-side fields only.
    result = dict(fallback)
    result.update({
        "rows_written": int(row["rows_written"] or 0),
        "rows_errored": int(row["rows_errored"] or 0),
        "bytes_written": int(row["bytes_written"] or 0),
    })
    return result


async def refresh_committed_table_runs(
    run_id: str,
    *,
    seatunnel_job_id: Optional[str],
) -> int:
    """Best-effort in-flight per-table success refresh.

    Returns the number of table rows newly marked success. Any catalog/DB
    issue is swallowed so the SeaTunnel control loop remains the source of
    truth for terminal run lifecycle.
    """
    if not (
        settings.BATCH_PARTIAL_SUCCESS_ENABLED and settings.USE_ICEBERG_SINK
    ):
        return 0
    try:
        from app.services.pipeline_postmortem_service import (
            PipelinePostmortemService,
        )

        service = PipelinePostmortemService(asyncpg_dsn())
        result = await service.refresh_committed_tables(
            run_id,
            seatunnel_job_id=seatunnel_job_id,
        )
        return result.committed
    except Exception:  # noqa: BLE001
        return 0


async def record_seatunnel_job_id(
    run_id: str, job_id: str, *, sink_tables: Optional[list[str]] = None,
) -> None:
    """Claim the running SeaTunnel job id on every table row of this run.

    The orphan sweeper kills a dead run's job by reading
    ``pipeline_table_runs.seatunnel_job_id``. That column used to be written
    only when a run reached terminal, so a run whose process died mid-flight
    left it NULL — the sweeper marked the run failed with nothing to kill, and
    the job kept reading the source and writing the target. The next run then
    truncated that same target and wrote alongside the survivor, which is how
    a target ends up with more rows than the transport ever reported.

    Writing the id at submit time closes that window. Overwrites on each wave
    so the recorded id is always the job that is actually running.
    ``sink_tables`` limits it to one table job's own tables, so jobs running
    side by side each claim theirs.
    """
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        await conn.execute(
            """
            UPDATE pipeline_table_runs
            SET seatunnel_job_id = $1
            WHERE run_id = $2::uuid
              AND status NOT IN ('success', 'failed', 'canceled', 'skipped')
              AND ($3::text[] IS NULL OR upper(sink_table) = ANY($3::text[]))
            """,
            str(job_id),
            run_id,
            [t.upper() for t in sink_tables] if sink_tables else None,
        )
    finally:
        await conn.close()


async def stamp_last_success(
    run_id: str, only_sink_tables: Optional[list[str]] = None,
) -> int:
    """Bulk-stamp pipeline_tables.last_success_at for every table this run
    landed successfully.

    Called from the terminal path after promote so a table whose promote fails
    keeps its previous freshness stamp rather than showing today's timestamp.
    Idempotent — safe to call more than once for the same run. Returns the
    number of rows updated (for logging; failures are swallowed so a metadata
    quirk cannot roll back a serving table).
    """
    try:
        conn = await asyncpg.connect(asyncpg_dsn())
        try:
            result = await conn.execute(
                """
                UPDATE pipeline_tables pt
                SET last_success_at = COALESCE(ptr.finished_at, NOW()),
                    last_success_run_id = ptr.run_id
                FROM pipeline_table_runs ptr
                WHERE ptr.pipeline_table_id = pt.id
                  AND ptr.run_id = $1::uuid
                  AND ptr.status = 'success'
                  AND ($2::text[] IS NULL OR ptr.sink_table = ANY($2::text[]))
                """,
                run_id,
                only_sink_tables,
            )
        finally:
            await conn.close()
        # asyncpg returns "UPDATE N" — parse best-effort.
        try:
            return int(result.split()[-1])
        except (AttributeError, ValueError, IndexError):
            return 0
    except Exception:  # noqa: BLE001 — never let freshness kill a run
        return 0


async def _lookup_pipeline_id(run_id: str) -> Optional[str]:
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        row = await conn.fetchrow(
            "SELECT pipeline_id FROM pipeline_runs WHERE id=$1::uuid",
            run_id,
        )
        return str(row["pipeline_id"]) if row else None
    finally:
        await conn.close()


async def mark_table_runs_started(
    run_id: str, sink_tables: Optional[list[str]] = None,
) -> None:
    """Mark pending table runs 'running' as their job starts.

    ``sink_tables`` limits it to the tables of the wave being submitted
    (matched case-insensitively on the recorded base name); None marks every
    pending table, which is what a single-job run wants.
    """
    now = datetime.now(timezone.utc)
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        await conn.execute(
            """
            UPDATE pipeline_table_runs
            SET status='running', started_at=$1
            WHERE run_id=$2::uuid AND status='pending'
              AND ($3::text[] IS NULL OR upper(sink_table) = ANY($3::text[]))
            """,
            now,
            run_id,
            [t.upper() for t in sink_tables] if sink_tables else None,
        )
    finally:
        await conn.close()


async def update_table_runs_progress(
    run_id: str,
    table_metrics: dict[str, dict[str, Any]],
) -> int:
    """[SS fork 2026-08-07] Update per-table `rows_read`/`rows_written` real-time
    trong khi SeaTunnel job đang chạy — thay cho chỉ update-khi-terminal.

    `table_metrics` shape (từ `_extract_table_sink_metrics`):
        {
          "bi_ocdm_sys_dwr_geo_state": {
            "sink_table": "BI_OCDM_SYS_DWR_GEO_STATE",
            "ordinal": 0,
            "rows_written": 75,
            "rows_committed": 75,
            "bytes_written": ...,
            "bytes_committed": ...,
          },
          ...
        }

    Match theo `sink_table` (case-insensitive để tương thích SS quirks). Sink
    có committed==written (>0) được chốt success ngay. Với full-load nhỏ mà
    connector không publish committed counter, caller có thể gửi
    ``stable_complete`` sau nhiều poll đứng yên; DB còn kiểm tra catalog
    estimate để không chốt nhầm bảng lớn đang stall.

    Trả về số row DB updated (log-only).
    """
    if not table_metrics:
        return 0
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        updated = 0
        for entry in table_metrics.values():
            sink_table = entry.get("sink_table")
            if not sink_table:
                continue
            rows_written = int(entry.get("rows_written") or 0)
            rows_read = int(entry.get("rows_read") or rows_written)
            rows_committed = int(entry.get("rows_committed") or 0)
            bytes_written = int(entry.get("bytes_written") or 0)
            from app.integrations.seatunnel_client import sink_metric_is_complete

            # A fan-out table has several writers; their summed counters cannot
            # certify completion mid-run. Freezing the row here also sets
            # finished_at, and the terminal pass then skips it, so the operator
            # is left staring at a partial count for a run that kept going.
            exact_complete = sink_metric_is_complete(entry)
            single_writer = int(entry.get("writers") or 1) <= 1
            stable_complete = bool(entry.get("stable_complete")) and single_writer
            live_complete = exact_complete
            if stable_complete and not exact_complete:
                live_complete = bool(await conn.fetchval(
                    """
                    SELECT EXISTS (
                      SELECT 1
                      FROM pipeline_table_runs live
                      JOIN pipeline_runs pr ON pr.id=live.run_id
                      JOIN pipelines p ON p.id=pr.pipeline_id
                      LEFT JOIN pipeline_tables pt ON pt.id=live.pipeline_table_id
                      LEFT JOIN source_table_cache stc
                        ON stc.connection_id=p.source_connection_id
                       AND stc.schema_name=live.source_schema
                       AND stc.table_name=live.source_table
                      WHERE live.run_id=$1::uuid AND live.sink_table=$2
                        AND COALESCE(pt.sync_mode,p.sync_mode)='full_load'
                        AND COALESCE(stc.row_count_est,0) BETWEEN 1 AND 500000
                        AND $3 >= stc.row_count_est
                    )
                    """,
                    run_id,
                    sink_table,
                    rows_read,
                ))
            # SeaTunnel gán counter theo physical sink name — a rebuild
            # candidate lands as `<base>_v<n>` while pipeline_table_runs stores
            # the base name. Strip the trailing `_v<int>` before matching so
            # mid-run progress advances for tables that are rebuilding.
            # Small full-load tables (sink_version=1) send their base name
            # already; the strip is a no-op there.
            #
            # A range reload (proposal 009) lands in `<base>__rr_<run8>`, with
            # the base cut short when the whole name would pass 64 characters.
            # Without this the table row sat at "0 · 0/s" for the entire load
            # while the run-level counter moved (24/09, ZZ_TEST incremental).
            import re as _re
            base_sink_table = _re.sub(r"_v\d+$", "", sink_table)
            staged_stem: Optional[str] = None
            staged = _re.match(r"^(.*)__rr_[0-9a-fA-F]{8}$", sink_table)
            if staged:
                base_sink_table = staged.group(1)
                staged_stem = base_sink_table
            row = await conn.fetchrow(
                """
                UPDATE pipeline_table_runs
                SET rows_written=$1, rows_read=GREATEST(rows_read, $2),
                    bytes_written=$3,
                    status=CASE WHEN $4 THEN 'success' ELSE status END,
                    finished_at=CASE
                      WHEN $4 THEN COALESCE(finished_at,NOW())
                      ELSE finished_at END,
                    duration_seconds=CASE
                      WHEN $4 THEN GREATEST(
                        0, EXTRACT(EPOCH FROM (NOW()-started_at))::int
                      ) ELSE duration_seconds END
                WHERE run_id=$5::uuid
                  AND (
                    sink_table IN ($6, $7)
                    OR ($8::text IS NOT NULL
                        AND length($8::text) >= 64 - 13
                        AND left(upper(sink_table), length($8::text)) = upper($8::text))
                  )
                  AND status='running'
                RETURNING status, sink_table
                """,
                rows_written,
                rows_read,
                bytes_written,
                # A staged range is not in the serving table until the publish
                # transaction at the end of the run: count it, never tick it.
                live_complete and staged_stem is None,
                run_id,
                sink_table,
                base_sink_table,
                staged_stem,
            )
            if row is None:
                continue
            updated += 1
            if row["status"] == "success":
                # Full-load table đã commit xong có thể mở query ngay, không
                # phải chờ bảng lớn khác trong cùng SeaTunnel job.
                await conn.execute(
                    """
                    UPDATE batch_table_refresh_states
                    SET state='ready', active_run_id=NULL,
                        last_ready_run_id=$1::uuid, state_changed_at=NOW(),
                        error_message=NULL
                    WHERE active_run_id=$1::uuid AND target_table=$2
                    """,
                    run_id,
                    sink_table,
                )
        await conn.execute(
            """
            UPDATE pipeline_runs pr
            SET tables_succeeded=x.succeeded,
                tables_failed=x.failed
            FROM (
              SELECT COUNT(*) FILTER (WHERE status='success')::int AS succeeded,
                     COUNT(*) FILTER (WHERE status IN ('failed','canceled'))::int AS failed
              FROM pipeline_table_runs WHERE run_id=$1::uuid
            ) x
            WHERE pr.id=$1::uuid
            """,
            run_id,
        )
        return updated
    finally:
        await conn.close()


def _valid_ident(s: Optional[str]) -> bool:
    """Reject anything that isn't alnum/underscore — defense-in-depth for
    raw SQL identifier interpolation. We also enforce this at create-time."""
    return bool(s) and s.replace("_", "").isalnum()


def _stringify_max_val(v: Any) -> str:
    """Convert a DB MAX() return value to its persisted watermark string.

    For TIMESTAMP/DATE → isoformat (matches the format SeaTunnel feeds back
    via `${LAST_WATERMARK__<sink>}` substitution). For INT/STRING → str.

    An Oracle NUMBER with no declared scale lands in SingleStore as DECIMAL,
    so MAX(KYCUOC) came back as Decimal('202607.0000000000') and the cursor
    was stored and shown as "202607.0000000000" (24/09, ZZ_TEST incremental
    run). A whole number is stored as one; a fraction keeps only its digits.
    """
    if hasattr(v, "isoformat"):
        return v.isoformat()
    if isinstance(v, Decimal):
        if v == v.to_integral_value():
            return str(int(v))
        return format(v.normalize(), "f")
    if isinstance(v, float) and v.is_integer():
        return str(int(v))
    return str(v)


async def _query_max_watermark_iceberg(
    sink_schema: str, sink_table: str, wm_col: str
) -> Optional[Any]:
    """Query MAX(wm_col) on an Iceberg table via StarRocks external catalog.

    Returns raw value (datetime/int/str) or None when table empty. Caller
    handles serialization + error catch. SET CATALOG required because
    StarRocks defaults to the internal `default_catalog` and won't resolve
    `iceberg_catalog.<schema>.<table>` without the switch (matches the
    pattern in `orchestration/sensors/om_table_sweeper.py`).
    """
    import aiomysql  # local import — orchestration code loaded in Dagster

    from app.core.starrocks_dsn import parse_starrocks_dsn

    cfg = parse_starrocks_dsn(settings.STARROCKS_URL)
    sr = await aiomysql.connect(
        **cfg.aiomysql_kwargs(connect_timeout=10), autocommit=True,
    )
    try:
        async with sr.cursor() as cur:
            await cur.execute("SET CATALOG iceberg_catalog")
            await cur.execute(
                f"SELECT MAX(`{wm_col}`) FROM `{sink_schema}`.`{sink_table}`"
            )
            row = await cur.fetchone()
            return row[0] if row else None
    finally:
        sr.close()


async def _query_max_watermark_singlestore(
    sink_table: str, wm_col: str
) -> Optional[Any]:
    """[SS fork 2026-08-07] MAX(watermark_column) query trên SingleStore.

    Namespace flat: sink_table bare, KHÔNG qualify schema/database (bảng
    sống trong LAKEHOUSE_DATABASE mặc định của connection). Dùng aiomysql
    với LAKEHOUSE_URL creds (KHÔNG dùng settings.DATALAKE_* cũ = sai user
    root/root_password + wrong scheme).
    """
    import aiomysql

    from app.core.starrocks_dsn import parse_starrocks_dsn

    cfg = parse_starrocks_dsn(settings.STARROCKS_URL)
    from app.core.lakehouse_dsn import managed_lakehouse_database

    lakehouse_db = managed_lakehouse_database()
    if not lakehouse_db:
        raise RuntimeError(
            "LAKEHOUSE_DATABASE chưa cấu hình — không thể query watermark"
        )
    connect_kwargs = cfg.aiomysql_kwargs(connect_timeout=15, include_db=False)
    connect_kwargs["db"] = lakehouse_db
    conn = await aiomysql.connect(**connect_kwargs)
    try:
        async with conn.cursor() as cur:
            await cur.execute(
                f"SELECT MAX(`{wm_col}`) FROM `{sink_table}`"
            )
            row = await cur.fetchone()
            return row[0] if row else None
    finally:
        conn.close()


class WatermarkNotCommittedError(RuntimeError):
    """Data landed but the cursor that bounds the next run was not committed.

    Distinct from a load failure on purpose: the rows are in the target, so
    nothing should be re-read blindly, but the next run cannot trust the stored
    cursor either. The caller classifies the run `partial_success` and the
    planner forces the idempotent cleanup on the next attempt.
    """


async def _read_max_watermark(
    sink_database: str, sink_schema: str, sink_table: str, wm_col: str
) -> tuple[Optional[str], Optional[str]]:
    """Dispatch MAX(wm) query based on sink type. Returns (value_str, error_str).

    Iceberg path goes through StarRocks; PG legacy path through asyncpg.
    Error path captures exception message (truncated) for debugging via
    `last_sync_state.tables[<sink>].watermark_error` — never raises so
    one failing watermark probe can't fail the whole post-run hook.
    """
    if not _valid_ident(wm_col):
        return None, f"invalid watermark_column: {wm_col}"
    if not _valid_ident(sink_schema) or not _valid_ident(sink_table):
        return None, f"invalid sink ident: {sink_schema}.{sink_table}"
    try:
        if settings.USE_ICEBERG_SINK:
            max_val = await _query_max_watermark_iceberg(
                sink_schema, sink_table, wm_col
            )
        else:
            # [SS fork 2026-08-07] sink_database/sink_schema là legacy metadata
            # (giữ vì API contract chưa đổi), thực tế bảng nằm bare trong
            # LAKEHOUSE_DATABASE. Bỏ 2 param, dùng bare sink_table.
            del sink_database  # unused on SS
            max_val = await _query_max_watermark_singlestore(
                sink_table, wm_col
            )
    except Exception as e:  # noqa: BLE001
        return None, str(e)[:200]
    if max_val is None:
        return None, None
    return _stringify_max_val(max_val), None


async def update_watermark(
    pipeline_id: str,
    rows_written: int,
    *,
    run_id: Optional[str] = None,
    only_sink_tables: Optional[list[str]] = None,
) -> None:
    """Persist watermark + last_run_at into `pipelines.last_sync_state`.

    [Refactor 2026-05-26 — Bug 2/3 fix]
    - Multi-table: query MAX(wm_col) per pipeline_tables row (with per-table
      sync_mode + watermark_column) → write
      `last_sync_state.tables[<sink>] = {"last_watermark": str,
       "watermark_column": str, "updated_at": iso}`. Substitution side
      (pipeline_run_service._resolve_per_table_watermarks) reads this shape.
    - Single-table legacy (no pipeline_tables): use pipeline-level
      watermark_column → write top-level `last_sync_state.last_watermark`
      (canonical key — was `last_value` mismatch with read side before fix).
    - Iceberg sink: query via StarRocks Iceberg catalog (matches reconciliation
      FQN at backend/app/services/reconciliation_service.py:676). Legacy PG
      datalake still goes through asyncpg.
    - When ``run_id`` is supplied, only successful tables that actually
      belonged to that run may advance. This prevents a subset retry from
      touching sibling watermark state.
    - Versioned sinks query their physical ``_vN`` table while state remains
      keyed by the stable logical sink name used by codegen.
    - ``only_sink_tables`` advances just those tables: one table job of an
      independent run commits its own cursor when its data is published.

    JSONB merge done in Python to preserve nested `tables` map across runs —
    asyncpg `||` only shallow-merges top-level keys and would clobber sibling
    table entries.
    """
    del rows_written  # retained in the public signature for old callers

    now_iso = datetime.now(timezone.utc).isoformat()

    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        pipe = await conn.fetchrow(
            """
            SELECT sink_database, sink_schema, sink_table,
                   watermark_column, sync_mode, last_sync_state
            FROM pipelines WHERE id=$1::uuid
            """,
            pipeline_id,
        )
        if pipe is None:
            return

        # Load + deep-copy existing state so we can merge nested `tables`.
        existing_raw = pipe["last_sync_state"]
        if isinstance(existing_raw, str):
            try:
                existing_state = json.loads(existing_raw) or {}
            except (json.JSONDecodeError, TypeError):
                existing_state = {}
        elif isinstance(existing_raw, dict):
            existing_state = dict(existing_raw)
        else:
            existing_state = {}

        existing_tables = existing_state.get("tables")
        tables_state: dict[str, Any] = (
            dict(existing_tables) if isinstance(existing_tables, dict) else {}
        )

        # Multi-table watermarks (D-028+). Per-table sync_mode trumps pipeline-level.
        rows = await conn.fetch(
            """
            SELECT pt.sink_table, pt.sink_version,
                   pt.watermark_column, pt.sync_mode
            FROM pipeline_tables pt
            WHERE pt.pipeline_id=$1::uuid
              AND (
                $2::uuid IS NULL OR EXISTS (
                  SELECT 1 FROM pipeline_table_runs ptr
                  WHERE ptr.run_id=$2::uuid
                    AND ptr.pipeline_table_id=pt.id
                    AND ptr.status='success'
                )
              )
              AND ($3::text[] IS NULL OR upper(pt.sink_table) = ANY($3::text[]))
            """,
            pipeline_id,
            run_id,
            [t.upper() for t in only_sink_tables] if only_sink_tables else None,
        )

        sink_schema = pipe["sink_schema"]
        sink_database = pipe["sink_database"]
        # A probe that could not read MAX() leaves the committed cursor where
        # it was, which is a different outcome from "the load succeeded". It
        # used to be recorded and swallowed, so the run went terminal as
        # `success` and the next planner, seeing a successful table, skipped
        # the cleanup that makes the reload idempotent — the same rows were
        # appended twice. Collected here and raised once the state is durable.
        failed_probes: list[str] = []
        # Tables whose cursor this run actually moved (succeeded in it).
        advanced: set[str] = set()

        for r in rows:
            t_mode = r["sync_mode"] or pipe["sync_mode"]
            wm_col = r["watermark_column"]
            sink_table = r["sink_table"]
            if t_mode != "incremental" or not wm_col or not sink_table:
                continue
            version = int(r["sink_version"] or 1)
            physical_sink = (
                sink_table if version <= 1 else f"{sink_table}_v{version}"
            )
            value_str, err_str = await _read_max_watermark(
                sink_database, sink_schema, physical_sink, wm_col
            )
            entry = dict(tables_state.get(sink_table) or {})
            entry["watermark_column"] = wm_col
            entry["updated_at"] = now_iso
            if err_str is not None:
                entry["watermark_error"] = err_str
                failed_probes.append(f"{sink_table}: {err_str}")
            elif value_str is not None:
                entry["last_watermark"] = value_str
                # Clear stale error from prior failed probe so UI doesn't lie.
                entry.pop("watermark_error", None)
                advanced.add(sink_table)
            tables_state[sink_table] = entry

        # Single-table legacy fallback — only when pipeline has no
        # pipeline_tables rows AND uses pipeline-level watermark.
        if not rows and only_sink_tables is None:
            wm_col = pipe["watermark_column"]
            sink_table = pipe["sink_table"]
            if (
                pipe["sync_mode"] == "incremental"
                and wm_col
                and sink_table
            ):
                value_str, err_str = await _read_max_watermark(
                    sink_database, sink_schema, sink_table, wm_col
                )
                if err_str is not None:
                    existing_state["watermark_error"] = err_str
                    failed_probes.append(f"{sink_table}: {err_str}")
                elif value_str is not None:
                    existing_state["last_watermark"] = value_str
                    existing_state.pop("watermark_error", None)

        existing_state["last_run_at"] = now_iso
        if tables_state:
            existing_state["tables"] = tables_state

        await conn.execute(
            "UPDATE pipelines SET last_sync_state = $1::jsonb WHERE id=$2::uuid",
            # default=str — watermark/state values can be date/datetime/Decimal
            # from source DB; raw object would crash the op and orphan the run.
            json.dumps(existing_state, default=str),
            pipeline_id,
        )
        if run_id:
            windows_raw = await conn.fetchval(
                "SELECT metadata->'ingest_windows' FROM pipeline_runs WHERE id=$1::uuid",
                run_id,
            )
            if isinstance(windows_raw, str):
                try:
                    windows = json.loads(windows_raw) or {}
                except (json.JSONDecodeError, TypeError):
                    windows = {}
            elif isinstance(windows_raw, dict):
                windows = dict(windows_raw)
            else:
                windows = {}
            # The window stays what the run was asked to load: the cursor it
            # left goes beside it. Overwriting `hi` with the target's MAX (and
            # doing so for this run's failed tables too, from older state)
            # turned a backfilled day into "that day up to today", and a retry
            # replaying it reloaded the wrong range (01/10/2026).
            changed: dict[str, Any] = {}
            for logical_sink in advanced:
                if logical_sink not in windows:
                    continue
                window = dict(windows.get(logical_sink) or {})
                window["committed_max"] = str(tables_state[logical_sink]["last_watermark"])
                window["completed_at"] = now_iso
                changed[logical_sink] = window
            if changed:
                # Merged in place: the run's other metadata (written by its
                # other table jobs meanwhile) is never rewritten from a copy.
                await conn.execute(
                    """
                    UPDATE pipeline_runs
                    SET metadata = jsonb_set(
                        COALESCE(metadata, '{}'::jsonb), '{ingest_windows}',
                        COALESCE(metadata->'ingest_windows', '{}'::jsonb) || $1::jsonb
                    )
                    WHERE id=$2::uuid
                    """,
                    json.dumps(changed, default=str),
                    run_id,
                )
        # Raised last, so everything above — the recorded error, the windows,
        # `last_run_at` — is durable before the caller classifies the run.
        if failed_probes:
            raise WatermarkNotCommittedError(
                "Không chốt được watermark cho " + "; ".join(failed_probes)
            )
    finally:
        await conn.close()


async def close_table_runs(
    run_id: str,
    tables: list[str],
    *,
    status: str,
    error_message: str,
    started_ts: float,
) -> int:
    """Close one table job's rows with its job's outcome; the run goes on.

    A job that stopped did not read its table to the end, whatever a live
    refresh may have marked meanwhile, so 'success' is overwritten too. Rows
    already failed, canceled or skipped keep their own reason.
    """
    if not tables:
        return 0
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        result = await conn.execute(
            """
            UPDATE pipeline_table_runs
            SET status = $1::varchar,
                finished_at = $2,
                started_at = COALESCE(started_at, $3),
                duration_seconds = GREATEST(0, EXTRACT(EPOCH FROM ($2 - COALESCE(started_at, $3)))::int),
                error_message = $4
            WHERE run_id = $5::uuid
              AND upper(sink_table) = ANY($6::text[])
              AND status NOT IN ('failed', 'canceled', 'skipped')
            """,
            status,
            datetime.now(timezone.utc),
            datetime.fromtimestamp(started_ts, tz=timezone.utc),
            error_message[:2000],
            run_id,
            [t.upper() for t in tables],
        )
        return int(str(result).split()[-1] or 0)
    finally:
        await conn.close()


async def close_unstarted_table_runs(run_id: str, status: str, error_message: str) -> int:
    """Close the tables no table job closed: never started, or left open by a stop."""
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        result = await conn.execute(
            """
            UPDATE pipeline_table_runs
            SET status = $1::varchar, finished_at = $2, error_message = $3
            WHERE run_id = $4::uuid AND status IN ('pending', 'running')
            """,
            status,
            datetime.now(timezone.utc),
            error_message[:2000],
            run_id,
        )
        return int(str(result).split()[-1] or 0)
    finally:
        await conn.close()


async def load_source_connection_row(
    *,
    pipeline_id: Optional[str] = None,
    connection_id: Optional[str] = None,
) -> Optional[dict[str, Any]]:
    """Fetch a connection's metadata and encrypted credentials from Postgres.

    Used at Dagster execution time so run_config never persists plaintext
    credentials. Prefers explicit ``connection_id``; falls back to the
    pipeline's ``source_connection_id``.
    """
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        row = None
        if connection_id:
            row = await conn.fetchrow(
                """
                SELECT id, db_type, host, port, database_name, username,
                       encrypted_password, password_iv, extra
                FROM connections
                WHERE id = $1::uuid
                """,
                connection_id,
            )
        if row is None and pipeline_id:
            row = await conn.fetchrow(
                """
                SELECT c.id, c.db_type, c.host, c.port, c.database_name, c.username,
                       c.encrypted_password, c.password_iv, c.extra
                FROM pipelines p
                JOIN connections c ON c.id = p.source_connection_id
                WHERE p.id = $1::uuid
                """,
                pipeline_id,
            )
        if row is None:
            return None
        data = dict(row)
        extra = data.get("extra")
        if isinstance(extra, str):
            try:
                data["extra"] = json.loads(extra)
            except ValueError:
                data["extra"] = {}
        return data
    finally:
        await conn.close()
