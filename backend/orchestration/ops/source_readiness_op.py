"""Dagster op `source_readiness_check_op` — Phase M1a (proposal §RC).

Lifecycle inside a batch pipeline job:
1. Caller (`dataplatform_pipeline_job`) chạy op này TRƯỚC `ingest_pipeline`.
2. Op mark pipeline_runs.status = 'waiting_source' + started_at = now.
3. Loop `ReadinessService.poll_until_ready_or_timeout` chạy AND check.
4. Khi ready → persist metadata + return passthrough config cho downstream
   ingest op (Dagster wiring sẽ assemble config từ output).
5. Khi timeout → persist metadata + mark failed + emit READINESS_TIMEOUT
   audit event + raise `Failure` để Dagster mark job failed.

QUY TẮC:
- Fresh engine per tick (memory `feedback_dagster_sensor_engine_per_tick.md`).
  Engine sống đúng phạm vi `asyncio.run` rồi dispose.
- KHÔNG `from __future__ import annotations` (memory
  `feedback_dagster_future_annotations.md`) — Dagster 1.8 introspects op
  Config qua type-hint runtime; future-annotations sẽ vỡ.
- Nếu pipeline KHÔNG có readiness check enabled → op no-op (return
  `{"ready": True, "skipped": True}`) để cho phép giữ op luôn trong DAG.
"""
import asyncio
import json
import time
from datetime import datetime, timezone
from typing import Any, Optional
from uuid import UUID

from dagster import Config, Failure, OpExecutionContext, op
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.config import settings
from app.modules.audit.event_catalog import READINESS_TIMEOUT
from app.modules.audit.schemas import CreateAuditLog
from app.modules.audit.service import log_event_standalone
from app.modules.pipeline.readiness_service import (
    ReadinessService,
    poll_with_snapshots,
)
from app.modules.pipeline.readiness_template import render_for_run

# Status string giữ đồng bộ với `RUN_STATUSES` ở `app/schemas/pipeline.py`.
# Local copy thay vì import để op không phụ thuộc Pydantic side-effect khi
# Dagster code-location load.
_STATUS_WAITING = "waiting_source"
_STATUS_FAILED = "failed"


class SourceReadinessConfig(Config):
    pipeline_id: str
    pipeline_run_id: str
    table_ordinals: Optional[list[int]] = None


async def _mark_status_and_metadata(
    run_id: str,
    *,
    status: Optional[str],
    metadata: Optional[dict[str, Any]] = None,
    set_started_at: bool = False,
    set_finished_at: bool = False,
    error_message: Optional[str] = None,
) -> None:
    """Merge update với JSONB metadata key 'readiness'. Fresh asyncpg conn."""
    import asyncpg

    dsn = settings.DATABASE_URL.replace("postgresql+asyncpg://", "postgresql://", 1)
    conn = await asyncpg.connect(dsn)
    try:
        sets = []
        args: list[Any] = []
        if status is not None:
            sets.append(f"status=${len(args) + 1}")
            args.append(status)
        if set_started_at:
            sets.append(f"started_at=${len(args) + 1}")
            args.append(datetime.now(timezone.utc))
        if set_finished_at:
            sets.append(f"finished_at=${len(args) + 1}")
            args.append(datetime.now(timezone.utc))
        if error_message is not None:
            sets.append(f"error_message=${len(args) + 1}")
            args.append(error_message)
        if metadata is not None:
            # Merge into existing JSONB; cast existing to '{}'::jsonb nếu NULL.
            sets.append(
                f"metadata = COALESCE(metadata, '{{}}'::jsonb) || ${len(args) + 1}::jsonb"
            )
            # default=str — defensive: readiness `result` may carry UUID /
            # datetime values; a bare json.dumps raised "Object of type UUID
            # is not JSON serializable", crashing the op and orphaning the
            # run at status='waiting_source'.
            args.append(json.dumps(metadata, default=str))
        if not sets:
            return
        args.append(run_id)
        await conn.execute(
            f"UPDATE pipeline_runs SET {', '.join(sets)} WHERE id=${len(args)}::uuid",
            *args,
        )
    finally:
        await conn.close()


async def _run_readiness(
    context: OpExecutionContext, cfg: SourceReadinessConfig
) -> dict[str, Any]:
    """Async core.

    Two-phase design to avoid holding the SA session across the long
    polling sleep (the underlying asyncpg conn dies → rollback-on-exit
    raises `cannot call Transaction.rollback(): the underlying
    connection is closed`, orphan 2026-05-26):

        Phase 1: brief session scope → fetch checks + snapshot connections
                 + commit + dispose engine.
        Phase 2: stateless `poll_with_snapshots` using only fresh per-call
                 asyncpg/aiomysql conns from `_probe_check`.
    """
    started = time.monotonic()

    # ─── Phase 1: brief session scope ─────────────────────────────────────
    engine = create_async_engine(
        settings.DATABASE_URL, pool_size=2, max_overflow=0, pool_pre_ping=True
    )
    SessionLocal = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with SessionLocal() as session:
            svc = ReadinessService(session)
            enabled, conn_snapshots = await svc.snapshot_for_poll(
                UUID(cfg.pipeline_id),
                table_ordinals=cfg.table_ordinals,
            )
            # Keep the checks of tables this run loads; resolve their
            # {{ slice_to }} / run_date_offset(...) for this run.
            enabled, rendered = await render_for_run(
                session, UUID(cfg.pipeline_run_id), enabled
            )
            # Commit to close the implicit transaction cleanly. If we don't,
            # SA's auto-rollback at __aexit__ would later fire on a dead
            # conn — same bug we're trying to fix.
            await session.commit()
    finally:
        await engine.dispose()

    # ─── Phase 2: stateless poll ──────────────────────────────────────────
    has_enabled = bool(enabled)
    if has_enabled:
        # Chỉ chuyển `waiting_source` khi thật sự sẽ chờ. Sau khi ready
        # ta KHÔNG đẩy thẳng về 'running' ở đây — để ingest_pipeline
        # giữ single-writer của state-machine transition.
        await _mark_status_and_metadata(
            cfg.pipeline_run_id,
            status=_STATUS_WAITING,
            set_started_at=True,
        )
    result = await poll_with_snapshots(
        UUID(cfg.pipeline_id),
        UUID(cfg.pipeline_run_id),
        enabled,
        conn_snapshots,
        rendered,
    )

    elapsed = int(time.monotonic() - started)
    context.log.info(
        "readiness_op_result",
        extra={
            "pipeline_id": cfg.pipeline_id,
            "pipeline_run_id": cfg.pipeline_run_id,
            "ready": result["ready"],
            "elapsed_s": elapsed,
            "attempts": len(result["attempts"]),
        },
    )

    # 2. Persist summary vào pipeline_runs.metadata (RC-5).
    metadata_blob = {"readiness": result}
    if not result["ready"]:
        last_error = next(
            (a["error"] for a in reversed(result["attempts"]) if a.get("error")), None
        )
        # Timeout path — final state.
        error_message = (
            f"Readiness timeout sau {result['elapsed_s']}s — check "
            f"{result.get('failed_check_id')} chưa pass."
            + (f" Lỗi: {last_error}" if last_error else "")
        )
        await _mark_status_and_metadata(
            cfg.pipeline_run_id,
            status=_STATUS_FAILED,
            metadata=metadata_blob,
            set_finished_at=True,
            error_message=error_message,
        )
        # Audit event — operator phải biết nguồn nào chậm.
        try:
            await log_event_standalone(
                CreateAuditLog(
                    event_type=READINESS_TIMEOUT.event_type,
                    severity="warning",
                    resource_type="pipeline_run",
                    resource_id=cfg.pipeline_run_id,
                    metadata={
                        "pipeline_id": cfg.pipeline_id,
                        "failed_check_id": str(result.get("failed_check_id"))
                        if result.get("failed_check_id")
                        else None,
                        "elapsed_s": result["elapsed_s"],
                        "attempts": len(result["attempts"]),
                    },
                )
            )
        except Exception:  # noqa: BLE001 — audit must not block error path
            context.log.exception("readiness_audit_emit_failed")
        # This path writes the terminal status itself and never reaches the
        # ingest op's terminal hook, so until now the team chats heard
        # nothing: data a day late, four failed attempts, no message at all.
        try:
            from orchestration.assets import _pipeline_run_db as run_db

            await run_db.mark_telegram_pending(cfg.pipeline_run_id)
            await run_db._emit_pipeline_terminal_event(
                pipeline_id=cfg.pipeline_id,
                run_id=cfg.pipeline_run_id,
                status=_STATUS_FAILED,
                rows_written=0,
                error_message=error_message,
            )
        except Exception:  # noqa: BLE001 — the run is already failed either way
            context.log.exception("readiness_notification_failed")
        raise Failure(
            description="Source readiness timeout",
            metadata={
                "failed_check_id": str(result.get("failed_check_id") or ""),
                "elapsed_s": result["elapsed_s"],
                "attempts": len(result["attempts"]),
            },
        )

    # Ready path — chỉ ghi metadata, không đổi status (để ingest op làm).
    await _mark_status_and_metadata(
        cfg.pipeline_run_id, status=None, metadata=metadata_blob
    )
    return {"ready": True, "elapsed_s": elapsed, "attempts": len(result["attempts"])}


@op(name="source_readiness_check")
def source_readiness_check_op(
    context: OpExecutionContext, config: SourceReadinessConfig
) -> dict[str, Any]:
    try:
        return asyncio.run(_run_readiness(context, config))
    except Failure:
        # Timeout path — `_run_readiness` đã mark status='failed' rồi.
        raise
    except Exception as exc:  # noqa: BLE001
        # Bất kỳ crash bất thường nào (engine pool conn die giữa tick,
        # DB unreachable, code bug) đều phải mark pipeline_runs là 'failed'
        # — nếu không row sẽ kẹt 'waiting_source' mãi mãi (orphan
        # 2026-05-26: STEP_FAILURE in Dagster nhưng pipeline_runs vẫn
        # waiting_source, finished_at=NULL).
        context.log.exception("readiness_op_crashed")
        try:
            asyncio.run(
                _mark_status_and_metadata(
                    config.pipeline_run_id,
                    status=_STATUS_FAILED,
                    set_finished_at=True,
                    error_message=(
                        f"Readiness op crashed: {type(exc).__name__}: {exc}"
                    ),
                )
            )
        except Exception:  # noqa: BLE001 — best-effort cleanup
            context.log.exception("readiness_op_mark_failed_failed")
        raise
