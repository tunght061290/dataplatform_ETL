"""One-shot auto retry for batch pipelines that need a second attempt.

Two shapes qualify — both handled by one sensor tick so a single idempotency
stamp guards them:

* ``partial_success`` — the wave loop finished but some tables were left
  behind by a mid-run SeaTunnel job failure or a promotion mismatch. The
  retry-failed-tables HTTP endpoint already exists for an operator to run by
  hand; this sensor invokes the same service so the operator does not have to
  be watching.
* ``failed`` with a transient JDBC error class (socket read timeout,
  connection reset, IO error). Every table in a fully-failed run is retried;
  the daily cron would eventually rerun the pipeline, but for a source that
  intermittently drops one reader out of eight the next scheduled attempt is
  ~24 hours away — a same-day retry is cheap and usually sufficient.

Bounded by design:

* A retry may itself be retried, so a load that needs three attempts gets
  them, but each child carries ``metadata.auto_retry.attempt`` and the chain
  stops at ``BATCH_PARTIAL_SUCCESS_AUTO_RETRY_MAX_ATTEMPTS``. Retrying until
  it works is right for contention — a source at its session ceiling, a view
  that ran past its read timeout — and wrong for a defect, which is why only
  failures matching the transient patterns below ever reach this code.
* One attempt per run: after enqueue we stamp
  ``metadata.auto_retry.attempted_at`` and the SQL filter excludes it forever.
* Delay before the retry runs so the hot path (finalize + notification +
  post-run repair) has already landed.
* Source-busy or another in-flight run just skips this tick; the next
  evaluation retries once the connection is free.

Dagster 1.8 note: do not enable future annotations in sensor modules.
"""
import asyncio
import json
from typing import Any, Optional
from uuid import UUID

import asyncpg
import structlog
from dagster import DefaultSensorStatus, SensorEvaluationContext, SkipReason, sensor

from app.core.config import settings
from app.core.database import AsyncSessionLocal
from app.core.exceptions import ConflictException, ValidationException
from app.repositories.connection_repository import ConnectionRepository
from app.repositories.pipeline_repository import PipelineRepository
from app.repositories.pipeline_run_repository import PipelineRunRepository
from app.repositories.pipeline_table_repository import (
    PipelineTableRepository,
    PipelineTableRunRepository,
)
from app.services.batch_retry_scope import RetryAlreadyHealed, still_owed
from app.services.batch_run_contract import (
    resolve_retry_tables,
    retry_windows,
    unknown_slices,
)
from app.services.pipeline_run_service import (
    PipelineRunService,
    SourceConnectionBusyException,
)
from orchestration.assets import _pipeline_run_db as run_db

logger = structlog.get_logger(__name__)

_RETRYABLE_STATUSES = ("failed", "skipped", "canceled")

# ValidationException messages that describe a *transient* condition — an
# in-flight run on the same pipeline or another run holding the source
# connection. The sensor will not stamp the parent in these cases so the next
# tick can try again once the blocker clears.
_TRANSIENT_MARKERS = (
    "đang có run",
    "đang chạy",
    "in-flight",
    "source connection",
    "đang được dùng bởi",
    "đang được pipeline",
    "db nguồn đang được",
    "tuần tự hóa các pipeline",
    "hãy chờ run kết thúc",
)

# Fully-failed parent runs qualify for one auto-retry only when the failure
# looks transient — JDBC socket timeout on a heavy view, a reset connection, a
# generic IO error against the source. A logic failure ("Đối soát ... không
# đạt", schema drift, ORA-0xxxx SQL errors) is NOT here on purpose: retrying
# masks a real defect.
_TRANSIENT_FAILURE_ERROR_PATTERNS = (
    "batch_fence_unconfirmed",
    "batch_submit_unconfirmed",
    "socket read timed out",
    "connection reset",
    "connection refused",
    "connection closed",
    "io exception",
    "ioexception",
    "read timed out",
    "socket timeout",
    "timed out waiting",
    "broken pipe",
    # Named explicitly rather than by an "ORA-" prefix: this one reports that
    # the account was momentarily over its concurrent-session limit, which is
    # contention and clears on its own. Its neighbours in the ORA range —
    # a missing table, bad credentials, a syntax error — are defects that a
    # retry would only hide, so the prefix must never become the rule.
    "ora-02391",
    # ORA-00028, the session was killed from outside — a DBA, or a resource
    # manager enforcing a limit on long-running work. Nothing about the query
    # is wrong, and the same read often succeeds in a quieter window.
    # The Oracle JDBC driver surfaces it in SeaTunnel's message as the bare
    # error code, so both spellings have to match.
    "ora-00028",
    "error : 28,",
)


def _is_transient_refusal(message: str) -> bool:
    text = (message or "").lower()
    return any(marker in text for marker in _TRANSIENT_MARKERS)


def _is_transient_failure(error_message: Optional[str]) -> bool:
    """Whether a fully-failed parent's error text looks like a JDBC transient."""
    text = (error_message or "").casefold()
    if not text:
        return False
    return any(pat in text for pat in _TRANSIENT_FAILURE_ERROR_PATTERNS)


async def _fetch_candidates() -> list[dict[str, Any]]:
    """Return parents eligible for an auto-retry: partial_success unconditionally,
    or fully-failed with a transient JDBC error signature."""
    conn = await asyncpg.connect(run_db.asyncpg_dsn())
    try:
        rows = await conn.fetch(
            """
            SELECT r.id::text        AS run_id,
                   r.pipeline_id::text AS pipeline_id,
                   r.run_number      AS run_number,
                   r.status          AS parent_status,
                   r.error_message   AS parent_error,
                   r.triggered_by_user AS triggered_by_user,
                   spent.attempt AS attempt,
                   ARRAY_AGG(tr.ordinal ORDER BY tr.ordinal) AS failed_ordinals,
                   ARRAY_AGG(tr.sink_table ORDER BY tr.ordinal) AS failed_tables,
                   -- Stable ids: a table's ordinal may mean another table today.
                   ARRAY_AGG(tr.pipeline_table_id::text ORDER BY tr.ordinal)
                       FILTER (WHERE tr.pipeline_table_id IS NOT NULL) AS failed_table_ids
            FROM pipeline_runs r
            -- Attempts are counted per pipeline since its last scheduled run,
            -- not per chain: a run started by the freshness reconciler began
            -- a fresh chain at 1, so on 25/09 three chains spent seventeen
            -- attempts on one pipeline in a morning.
            CROSS JOIN LATERAL (
                SELECT GREATEST(
                    COALESCE((r.metadata->'auto_retry'->>'attempt')::int, 0),
                    (SELECT COUNT(*)::int FROM pipeline_runs a
                      WHERE a.pipeline_id = r.pipeline_id
                        AND a.triggered_by = 'auto_retry'
                        AND a.created_at > COALESCE(
                            (SELECT MAX(sched.created_at) FROM pipeline_runs sched
                              WHERE sched.pipeline_id = r.pipeline_id
                                AND sched.triggered_by = 'schedule'),
                            now() - ($2::int * interval '1 hour')))
                ) AS attempt
            ) spent
            JOIN pipeline_table_runs tr ON tr.run_id = r.id
            WHERE r.status IN ('partial_success', 'failed')
              AND spent.attempt < $5::int
              AND r.finished_at IS NOT NULL
              -- Wait longer after each attempt: 10, 20, 30… minutes. A source
              -- busy with someone else's work is rarely free again at +10.
              AND r.finished_at < now()
                  - ($1::int * (spent.attempt + 1) * interval '1 minute')
              AND r.finished_at >= now() - ($2::int * interval '1 hour')
              AND (r.metadata IS NULL
                   OR r.metadata->'auto_retry'->>'attempted_at' IS NULL)
              AND tr.status = ANY($3::text[])
              -- Tables reloaded since are dropped in `_enqueue_retry`, which
              -- can tell whether a later success loaded the parent's slice or
              -- only its own day's.
            GROUP BY r.id, spent.attempt
            ORDER BY r.finished_at ASC
            LIMIT $4
            """,
            settings.BATCH_PARTIAL_SUCCESS_AUTO_RETRY_DELAY_MIN,
            settings.BATCH_PARTIAL_SUCCESS_AUTO_RETRY_LOOKBACK_HOURS,
            list(_RETRYABLE_STATUSES),
            settings.BATCH_PARTIAL_SUCCESS_AUTO_RETRY_BATCH_SIZE,
            settings.BATCH_PARTIAL_SUCCESS_AUTO_RETRY_MAX_ATTEMPTS,
        )
        candidates: list[dict[str, Any]] = []
        for row in rows:
            data = dict(row)
            # Fully-failed runs are eligible only when the failure looks like
            # a transient JDBC / network problem. Logic failures stay for a
            # human to inspect.
            if data["parent_status"] == "failed" and not _is_transient_failure(
                data.get("parent_error")
            ):
                continue
            candidates.append(data)
        return candidates
    finally:
        await conn.close()


async def _stamp_attempt(
    run_id: str,
    *,
    child_run_id: Optional[str],
    status: str,
    detail: Optional[str] = None,
) -> None:
    """Persist idempotency stamp on the parent run, no matter what happened."""
    payload = {
        "auto_retry": {
            "attempted_at": None,  # filled server-side below via to_char
            "status": status,
            "child_run_id": child_run_id,
            "detail": (detail or "")[:500] or None,
        }
    }
    conn = await asyncpg.connect(run_db.asyncpg_dsn())
    try:
        await conn.execute(
            """
            UPDATE pipeline_runs
            SET metadata =
                COALESCE(metadata, '{}'::jsonb)
                || jsonb_build_object(
                    'auto_retry',
                    (COALESCE(metadata->'auto_retry', '{}'::jsonb)
                        || $1::jsonb)
                        || jsonb_build_object(
                            'attempted_at', to_jsonb(NOW())
                        )
                )
            WHERE id = $2::uuid
            """,
            json.dumps(payload["auto_retry"], default=str),
            run_id,
        )
    finally:
        await conn.close()


async def _record_child_attempt(child_run_id: str, attempt: int) -> None:
    """Carry the chain's attempt number onto the child run.

    Eligibility is read off this number, so it is what stops the chain. It is
    deliberately not `attempted_at`: that field means "this run has already
    been retried" and setting it here would make the child ineligible before
    it had even run.
    """
    conn = await asyncpg.connect(run_db.asyncpg_dsn())
    try:
        await conn.execute(
            """
            UPDATE pipeline_runs
            SET metadata =
                COALESCE(metadata, '{}'::jsonb)
                || jsonb_build_object(
                    'auto_retry',
                    COALESCE(metadata->'auto_retry', '{}'::jsonb)
                        || jsonb_build_object('attempt', $1::int)
                )
            WHERE id = $2::uuid
            """,
            attempt,
            child_run_id,
        )
    finally:
        await conn.close()


async def _owed_tables(db, candidate: dict[str, Any]) -> tuple[Any, Any, list[Any]]:
    """The parent, its pipeline and the failed tables nothing has loaded since.

    Raises `RetryAlreadyHealed` when a later run loaded every one of them (the
    parent's slice, not just its own day's), `ConflictException` when one can
    no longer be retried safely (removed, reconfigured, slice unknown).
    """
    pipeline_id = UUID(candidate["pipeline_id"])
    parent = await PipelineRunRepository(db).get_scoped(pipeline_id, UUID(candidate["run_id"]))
    pipe = await PipelineRepository(db).get_by_id(pipeline_id)
    if parent is None or pipe is None:
        raise ValidationException("Run gốc hoặc pipeline không còn tồn tại.")
    ids = candidate.get("failed_table_ids") or []
    if not ids:
        raise ValidationException(
            "Các bảng lỗi không gắn với bảng cấu hình (pipeline pattern) — cần chạy lại toàn bộ."
        )
    tables = await PipelineTableRepository(db).list_by_pipeline(pipeline_id)
    table_runs = await PipelineTableRunRepository(db).list_by_run(parent.id)
    retry_tables = resolve_retry_tables(pipe, tables, parent, table_runs, only=ids)
    unknown = unknown_slices(pipe, parent, retry_tables)
    if unknown:
        raise ConflictException(
            "Không xác định được lát dữ liệu run gốc đã nạp cho "
            + ", ".join(t.source_table for t in unknown)
        )
    return parent, pipe, await still_owed(db, pipe, parent, retry_tables)


async def _enqueue_retry(candidate: dict[str, Any]) -> dict[str, Any]:
    """Enqueue a child retry via the same service the HTTP endpoint uses."""
    async with AsyncSessionLocal() as db:
        svc = PipelineRunService(
            run_repo=PipelineRunRepository(db),
            pipe_repo=PipelineRepository(db),
            conn_repo=ConnectionRepository(db),
            table_repo=PipelineTableRepository(db),
            table_run_repo=PipelineTableRunRepository(db),
        )
        try:
            parent, pipe, owed = await _owed_tables(db, candidate)
            ordinals = sorted({t.ordinal for t in owed})
            parent_status = str(candidate.get("parent_status") or "partial_success")
            attempt = int(candidate.get("attempt") or 0) + 1
            of_max = settings.BATCH_PARTIAL_SUCCESS_AUTO_RETRY_MAX_ATTEMPTS
            if parent_status == "failed":
                reason = (
                    f"auto retry (lần {attempt}/{of_max}) sau lỗi tạm thời — "
                    f"run #{candidate['run_number']}, {len(ordinals)} bảng"
                )
            else:
                reason = (
                    f"auto retry (lần {attempt}/{of_max}) {len(ordinals)} "
                    f"bảng lỗi của run #{candidate['run_number']}"
                )
            triggered_by_user = (
                UUID(str(candidate["triggered_by_user"]))
                if candidate.get("triggered_by_user") else None
            )
            windows = retry_windows(pipe, parent, owed)
            child = await svc.enqueue(
                UUID(candidate["pipeline_id"]),
                triggered_by_user,
                reason=reason,
                triggered_by="auto_retry",
                table_ordinals=ordinals,
                retry_table_ids=[t.id for t in owed],
                parent_run_id=UUID(candidate["run_id"]),
                backfill_tables=windows or None,
            )
        finally:
            await svc.aclose()
    await _record_child_attempt(str(child.id), attempt)
    return {
        "child_run_id": str(child.id),
        "child_run_number": child.run_number,
        "ordinals": ordinals,
        "attempt": attempt,
    }


async def _claim(run_id: str) -> bool:
    """Take the parent before enqueuing its retry, or learn it is taken.

    The stamp used to be written after the child was enqueued; a crash between
    the two left the parent eligible, and the next tick enqueued a second
    retry of the same run — outside the attempt budget, since the count is
    carried from the parent. Claiming first moves the crash window to the safe
    side: at worst a retry is not launched, and the freshness reconciler, which
    judges by data rather than by error text, reloads what is still behind.
    """
    conn = await asyncpg.connect(run_db.asyncpg_dsn())
    try:
        claimed = await conn.fetchval(
            """
            UPDATE pipeline_runs
            SET metadata = COALESCE(metadata, '{}'::jsonb) || jsonb_build_object(
                'auto_retry',
                COALESCE(metadata->'auto_retry', '{}'::jsonb) || jsonb_build_object(
                    'attempted_at', to_jsonb(NOW()), 'status', 'launching'
                )
            )
            WHERE id = $1::uuid
              AND (metadata IS NULL OR metadata->'auto_retry'->>'attempted_at' IS NULL)
            RETURNING id
            """,
            run_id,
        )
        return claimed is not None
    finally:
        await conn.close()


async def _release_claim(run_id: str) -> None:
    """A deferred retry gives the parent back for the next tick."""
    conn = await asyncpg.connect(run_db.asyncpg_dsn())
    try:
        await conn.execute(
            """
            UPDATE pipeline_runs
            SET metadata = jsonb_set(
                metadata, '{auto_retry}',
                (metadata->'auto_retry') - 'attempted_at' - 'status'
            )
            WHERE id = $1::uuid AND metadata->'auto_retry'->>'status' = 'launching'
            """,
            run_id,
        )
    finally:
        await conn.close()


async def _process_candidate(candidate: dict[str, Any]) -> dict[str, Any]:
    """Enqueue-or-skip one candidate and stamp the outcome idempotently."""
    if not await _claim(candidate["run_id"]):
        return {"outcome": "deferred", "reason": "already claimed"}
    try:
        result = await _enqueue_retry(candidate)
    except RetryAlreadyHealed as exc:
        # A later run has loaded what the parent missed: nothing to retry.
        await _stamp_attempt(
            candidate["run_id"], child_run_id=None, status="healed", detail=str(exc),
        )
        return {"outcome": "healed", "reason": str(exc)[:200]}
    except ConflictException as exc:
        # Removed, reconfigured or of unknown slice: an operator decides.
        await _stamp_attempt(
            candidate["run_id"], child_run_id=None, status="skipped", detail=str(exc),
        )
        return {"outcome": "skipped", "reason": str(exc)[:200]}
    except SourceConnectionBusyException as exc:
        # A sibling pipeline holds the source connection budget. Release the
        # claim — the next tick tries again once that run terminates. This
        # is the typed signal; the string markers below are only a fallback
        # for older refusal messages that still throw plain ValidationException.
        await _release_claim(candidate["run_id"])
        return {"outcome": "deferred", "reason": str(exc)[:200]}
    except ValidationException as exc:
        message = str(exc)
        if _is_transient_refusal(message):
            # Another run holds the pipeline or the source. Release the claim
            # — the next tick will try again once that run terminates.
            await _release_claim(candidate["run_id"])
            return {"outcome": "deferred", "reason": message[:200]}
        # Persistent refusal (pipeline disabled, no eligible tables, etc.).
        # Stamp so the sensor does not loop on it forever; operator can rerun
        # by hand after fixing the underlying issue.
        await _stamp_attempt(
            candidate["run_id"],
            child_run_id=None,
            status="skipped",
            detail=message,
        )
        return {"outcome": "skipped", "reason": message[:200]}
    except Exception as exc:  # noqa: BLE001
        # Unexpected: mark attempted so we do not loop; operator can inspect
        # via `pipeline_runs.metadata->'auto_retry'` and rerun by hand.
        await _stamp_attempt(
            candidate["run_id"],
            child_run_id=None,
            status="error",
            detail=str(exc),
        )
        return {"outcome": "error", "reason": str(exc)[:200]}
    await _stamp_attempt(
        candidate["run_id"],
        child_run_id=result["child_run_id"],
        status="launched",
    )
    return {
        "outcome": "launched",
        "child_run_id": result["child_run_id"],
        "child_run_number": result["child_run_number"],
        "ordinals": result["ordinals"],
    }


async def _run() -> dict[str, int]:
    summary = {
        "candidates": 0,
        "launched": 0,
        "skipped": 0,
        "deferred": 0,
        "healed": 0,
        "errors": 0,
    }
    if not settings.BATCH_PARTIAL_SUCCESS_AUTO_RETRY_ENABLED:
        return summary
    candidates = await _fetch_candidates()
    summary["candidates"] = len(candidates)
    for candidate in candidates:
        result = await _process_candidate(candidate)
        if result["outcome"] == "launched":
            summary["launched"] += 1
            logger.info(
                "batch_partial_success_auto_retry_launched",
                parent_run_id=candidate["run_id"],
                parent_run_number=candidate["run_number"],
                child_run_id=result["child_run_id"],
                child_run_number=result["child_run_number"],
                ordinals=result["ordinals"],
            )
        elif result["outcome"] == "skipped":
            summary["skipped"] += 1
            logger.info(
                "batch_partial_success_auto_retry_skipped",
                parent_run_id=candidate["run_id"],
                reason=result["reason"],
            )
        elif result["outcome"] == "healed":
            summary["healed"] += 1
            logger.info(
                "batch_partial_success_auto_retry_healed",
                parent_run_id=candidate["run_id"],
                reason=result["reason"],
            )
        elif result["outcome"] == "deferred":
            summary["deferred"] += 1
            logger.debug(
                "batch_partial_success_auto_retry_deferred",
                parent_run_id=candidate["run_id"],
                reason=result["reason"],
            )
        else:
            summary["errors"] += 1
            logger.error(
                "batch_partial_success_auto_retry_error",
                parent_run_id=candidate["run_id"],
                reason=result["reason"],
            )
    return summary


@sensor(
    minimum_interval_seconds=60,
    default_status=DefaultSensorStatus.RUNNING,
    name="batch_partial_success_retry_sensor",
)
def batch_partial_success_retry_sensor(context: SensorEvaluationContext):
    try:
        summary = asyncio.run(_run())
    except Exception as exc:  # noqa: BLE001
        context.log.error(f"batch partial-success auto retry fatal: {exc}")
        return SkipReason(f"auto retry poll error: {exc}")
    if summary["launched"] or summary["errors"]:
        context.log.info(
            "batch partial-success auto retry "
            f"candidates={summary['candidates']} "
            f"launched={summary['launched']} "
            f"skipped={summary['skipped']} "
            f"deferred={summary['deferred']} "
            f"errors={summary['errors']}"
        )
    return SkipReason(
        f"candidates={summary['candidates']} launched={summary['launched']}"
    )
