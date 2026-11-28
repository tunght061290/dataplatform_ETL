"""ARQ tasks for direct Snapshot SSH synchronization."""
from __future__ import annotations

import asyncio
import threading
from datetime import datetime, timedelta, timezone
from typing import Any, Callable
from uuid import UUID
from zoneinfo import ZoneInfo

import structlog
from sqlalchemy import select

from app.core.config import settings
from app.core.security import decrypt_password
from app.models.pipeline import Pipeline
from app.schemas.snapshot import (
    SnapshotFileObservation,
    SnapshotObservationCreate,
    SnapshotPipelineConfig,
)
from app.services.hrm_snapshot_loader import (
    HrmSourceConfig,
    PreparedSnapshot,
    SnapshotCanceledError,
    SnapshotTargetConfig,
    SnapshotLoadError,
    file_observations,
    inspect_snapshot,
    load_snapshot,
    recover_published_snapshot,
)
from app.services.hrm_quality_log import OracleQualityConfig, write_oracle_quality_logs

logger = structlog.get_logger(__name__)


async def _load_runtime(pipeline_id: UUID):
    from app.core.database import AsyncSessionLocal
    from app.repositories.connection_repository import ConnectionRepository
    from app.repositories.pipeline_repository import PipelineRepository
    from app.repositories.snapshot_repository import SnapshotRepository
    from app.services.snapshot_service import SnapshotService

    async with AsyncSessionLocal() as session:
        service = SnapshotService(
            SnapshotRepository(session), PipelineRepository(session), ConnectionRepository(session)
        )
        pipe, conn = await service._get_snapshot_pipeline(pipeline_id)
        if pipe.status != "active":
            raise RuntimeError("Pipeline Snapshot SSH đang inactive")
        if not conn.encrypted_password or not conn.password_iv:
            raise RuntimeError("Connection Snapshot SSH chưa có mật khẩu")
        cfg = SnapshotPipelineConfig.model_validate(pipe.snapshot_config or {})
        extra = conn.extra if isinstance(conn.extra, dict) else {}
        fingerprint = str(extra.get("ssh_fingerprint") or "")
        if not fingerprint:
            raise RuntimeError("Connection Snapshot SSH chưa có SSH fingerprint")
        source = HrmSourceConfig(
            host=conn.host or "",
            port=conn.port or 22,
            username=conn.username or "",
            password=decrypt_password(conn.encrypted_password, conn.password_iv),
            remote_base=str(extra.get("remote_base_path") or r"F:\FTP\HRM"),
            ssh_fingerprint=fingerprint,
            timeout=min(conn.conn_timeout or 30, 60),
        )
        target = SnapshotTargetConfig(
            database=cfg.target_database,
            source_code=cfg.source_code,
            raw_database=cfg.raw_database,
            raw_table_name_mode=cfg.raw_table_name_mode,
        )
        return source, target, cfg


async def _update_run(
    run_id: UUID,
    *,
    status: str | None = None,
    stage: str | None = None,
    started: bool = False,
    finished: bool = False,
    result: dict[str, Any] | None = None,
    error: str | None = None,
    telegram: dict[str, str] | None = None,
) -> None:
    """Persist control-plane progress even before a snapshot is discovered."""
    from app.core.database import AsyncSessionLocal
    from app.repositories.pipeline_run_repository import PipelineRunRepository

    now = datetime.now(timezone.utc)
    async with AsyncSessionLocal() as session:
        repo = PipelineRunRepository(session)
        run = await repo.get_by_id(run_id)
        if run is None:
            logger.error("hrm_pipeline_run_missing", run_id=str(run_id))
            return
        if run.status in {"success", "failed", "partial_success", "canceled"}:
            # Never resurrect a run that another recovery path already made
            # terminal. This also prevents a late worker thread from making the
            # run disagree with snapshot/file state after a true orphan reap.
            if status is not None and status != run.status:
                logger.warning(
                    "hrm_terminal_run_update_ignored",
                    run_id=str(run_id),
                    current_status=run.status,
                    requested_status=status,
                )
            return
        # Preserve the cancel sentinel: the operator has asked to stop, so any
        # non-terminal status write (running/waiting_source/etc.) from the worker
        # must NOT downgrade `canceling` back to `running` — that would erase the
        # signal the cancel watcher polls for and the run would finish naturally.
        if run.status == "canceling" and status not in (None, "canceled"):
            status = None
        if status is not None:
            run.status = status
        if started and run.started_at is None:
            run.started_at = now
            run.data_started_at = now
        if finished:
            run.finished_at = now
            if run.started_at:
                run.duration_seconds = max(
                    0, int((now - run.started_at).total_seconds())
                )
        if error is not None:
            run.error_message = error[:4000]
        metadata = dict(run.run_metadata or {})
        if stage:
            metadata["stage"] = stage
        if result:
            run.rows_read = int(result.get("source_row_count") or 0)
            run.rows_written = int(result.get("target_row_count") or 0)
            run.rows_errored = int(result.get("dq_error_count") or 0)
            run.total_tables = int(result.get("table_count") or 0)
            file_errors = (
                result.get("file_errors")
                if isinstance(result.get("file_errors"), dict)
                else {}
            )
            reconciled = result.get("table_reconciliation")
            reconciled_count = (
                sum(1 for item in reconciled if item.get("matched"))
                if isinstance(reconciled, list)
                else 0
            )
            data_succeeded = status in {"success", "partial_success"}
            run.tables_succeeded = (
                run.total_tables if data_succeeded else reconciled_count
            )
            run.tables_failed = 0 if data_succeeded else len(file_errors)
            metadata.update({
                "snapshot_key": result.get("snapshot"),
                "run_scope": result.get("run_scope", "all_files"),
                "selected_tables": result.get("selected_tables", []),
                "reconciliation_status": result.get("reconciliation_status"),
                "reconciliation_mismatch_count": result.get(
                    "reconciliation_mismatch_count"
                ),
                "table_reconciliation": result.get("table_reconciliation", []),
                "dq_error_count": result.get("dq_error_count", 0),
                "file_errors": file_errors,
                "quality_log": result.get("quality_log"),
            })
        if error is not None and "Đối soát MISMATCH" in error:
            metadata["reconciliation_status"] = "MISMATCH"
            metadata["reconciliation_mismatch_count"] = 1
        elif error is not None and metadata.get("reconciliation_status") == "pending":
            metadata["reconciliation_status"] = "not_completed"
        if telegram:
            metadata["telegram_status"] = telegram.get("status")
            metadata["telegram_message"] = telegram.get("message")
        run.run_metadata = metadata
        run.heartbeat_at = now
        await repo.update(run)
        await session.commit()


async def _update_load_progress(
    run_id: UUID,
    pipeline_id: UUID,
    snapshot_key: str,
    event: dict[str, Any],
) -> None:
    """Atomically keep run, snapshot and one file aligned during a long load."""
    from app.core.database import AsyncSessionLocal
    from app.models.pipeline_run import PipelineRun
    from app.models.snapshot import SnapshotFile, SnapshotInstance

    now = datetime.now(timezone.utc)
    async with AsyncSessionLocal() as session:
        run = await session.get(PipelineRun, run_id)
        if run is None or run.status not in {"pending", "running", "waiting_source"}:
            return

        rows_read = max(0, int(event.get("rows_read") or 0))
        rows_written = max(0, int(event.get("rows_written") or 0))
        rows_errored = max(0, int(event.get("rows_errored") or 0))
        run.status = "running"
        run.heartbeat_at = now
        run.rows_read = rows_read
        run.rows_written = rows_written
        run.rows_errored = rows_errored
        run.total_tables = max(0, int(event.get("total_tables") or 0))
        run.tables_succeeded = max(0, int(event.get("tables_succeeded") or 0))
        run.tables_failed = max(0, int(event.get("tables_failed") or 0))
        metadata = dict(run.run_metadata or {})
        metadata["stage"] = str(event.get("stage") or "loading_gold")
        metadata["progress"] = {
            "stage": str(event.get("stage") or "loading_gold"),
            "current_table": event.get("current_table"),
            "completed": max(0, int(event.get("stage_completed") or 0)),
            "total": max(0, int(event.get("stage_total") or 0)),
            "updated_at": now.isoformat(),
        }
        run.run_metadata = metadata

        snapshot = (
            await session.execute(
                select(SnapshotInstance).where(
                    SnapshotInstance.pipeline_id == pipeline_id,
                    SnapshotInstance.snapshot_key == snapshot_key,
                )
            )
        ).scalar_one_or_none()
        if snapshot is not None:
            snapshot.state = "gold_running"
            snapshot.source_row_count = rows_read
            snapshot.target_row_count = rows_written
            snapshot.dq_error_count = rows_errored
            snapshot.diff_count = rows_read - rows_written
            snapshot.snapshot_metadata = {
                **(snapshot.snapshot_metadata or {}),
                "run_id": str(run_id),
                "progress": metadata["progress"],
            }
            table = event.get("current_table")
            if table:
                file_row = (
                    await session.execute(
                        select(SnapshotFile).where(
                            SnapshotFile.snapshot_id == snapshot.id,
                            SnapshotFile.source_table == str(table),
                        )
                    )
                ).scalar_one_or_none()
                if file_row is not None:
                    previous_details = file_row.file_metadata or {}
                    # A rerun of the same snapshot reuses file rows. Do not
                    # show Current/History counts from the previous run beside
                    # a file that is currently only in Raw/Typed.
                    base_details = (
                        previous_details
                        if previous_details.get("run_id") == str(run_id)
                        else {}
                    )
                    details = {
                        **base_details,
                        **(event.get("file_details") or {}),
                        "run_id": str(run_id),
                    }
                    file_row.file_metadata = details
                    source_rows = details.get("source_rows")
                    if source_rows is not None:
                        file_row.row_count = max(0, int(source_rows))
                    file_state = event.get("file_state")
                    if file_state:
                        file_row.state = str(file_state)
                    file_error = event.get("file_error")
                    if file_error:
                        file_row.error_message = str(file_error)[:4000]
                    elif file_state == "reconciled":
                        file_row.error_message = None
        await session.commit()


def _start_cancel_watcher(
    run_id: UUID, *, poll_seconds: float = 3.0
) -> tuple[Callable[[], bool], asyncio.Task[None]]:
    """Poll DB for `status='canceling'` and flip a thread-safe flag when seen.

    The loader runs in a worker thread via `asyncio.to_thread`; its cooperative
    cancel points call the returned sync callable. Polling — not a Redis pubsub —
    because the operator's cancel already writes the sentinel to Postgres via
    the existing endpoint, and this keeps the wiring within one process.
    """
    flag = threading.Event()

    async def _poll() -> None:
        from app.core.database import AsyncSessionLocal
        from app.models.pipeline_run import PipelineRun

        while not flag.is_set():
            try:
                async with AsyncSessionLocal() as session:
                    run = await session.get(PipelineRun, run_id)
                    if run is None or run.status == "canceling":
                        flag.set()
                        return
            except Exception as exc:  # cancel watcher is fail-soft
                logger.warning(
                    "hrm_cancel_watcher_error",
                    run_id=str(run_id),
                    error=str(exc),
                )
            try:
                await asyncio.sleep(poll_seconds)
            except asyncio.CancelledError:
                return

    task = asyncio.create_task(_poll())
    return flag.is_set, task


async def _stop_watcher(task: asyncio.Task[None]) -> None:
    if task.done():
        return
    task.cancel()
    try:
        await task
    except (asyncio.CancelledError, Exception):  # noqa: BLE001 - fail-soft cleanup
        pass


async def _load_with_live_progress(
    run_id: UUID,
    pipeline_id: UUID,
    source: HrmSourceConfig,
    prepared: PreparedSnapshot,
    target: SnapshotTargetConfig,
    lakehouse_url: str,
    *,
    force: bool,
    cancel_check: Callable[[], bool] | None = None,
) -> dict[str, Any]:
    """Run the blocking loader while persisting heartbeat/progress every 20s."""
    loop = asyncio.get_running_loop()
    queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()

    def report(event: dict[str, Any]) -> None:
        loop.call_soon_threadsafe(queue.put_nowait, event)

    task = asyncio.create_task(
        asyncio.to_thread(
            load_snapshot,
            source,
            prepared,
            target,
            lakehouse_url,
            force=force,
            progress_callback=report,
            cancel_check=cancel_check,
        )
    )
    while not task.done():
        event_task = asyncio.create_task(queue.get())
        done, _ = await asyncio.wait(
            {task, event_task},
            timeout=20,
            return_when=asyncio.FIRST_COMPLETED,
        )
        if event_task in done:
            events = [event_task.result()]
            while not queue.empty():
                events.append(queue.get_nowait())
            for event in events:
                try:
                    await _update_load_progress(
                        run_id, pipeline_id, prepared.snapshot_key, event
                    )
                except Exception as exc:  # progress is fail-soft
                    logger.warning(
                        "hrm_progress_update_failed",
                        run_id=str(run_id),
                        error=str(exc),
                    )
        else:
            event_task.cancel()
            try:
                await event_task
            except asyncio.CancelledError:
                pass
        if task not in done and event_task not in done:
            # No table event for 20s (large CSV / distributed DDL). This is the
            # liveness signal the orphan sweeper was previously missing.
            await _update_run(run_id)

    await asyncio.sleep(0)
    while not queue.empty():
        try:
            await _update_load_progress(
                run_id, pipeline_id, prepared.snapshot_key, queue.get_nowait()
            )
        except Exception as exc:
            logger.warning(
                "hrm_progress_update_failed", run_id=str(run_id), error=str(exc)
            )
    return await task


async def _inspect_with_heartbeat(
    run_id: UUID,
    source: HrmSourceConfig,
    target: SnapshotTargetConfig,
    *,
    cancel_check: Callable[[], bool] | None = None,
    **kwargs: Any,
) -> PreparedSnapshot:
    """Keep liveness fresh while SSH stability/metadata inspection blocks."""
    task = asyncio.create_task(
        asyncio.to_thread(
            inspect_snapshot, source, target, cancel_check=cancel_check, **kwargs
        )
    )
    while not task.done():
        done, _ = await asyncio.wait({task}, timeout=20)
        if task not in done:
            await _update_run(run_id)
    return await task


async def _notify_run(
    pipeline_id: UUID,
    run_id: UUID,
    *,
    succeeded: bool,
    snapshot_key: str | None,
    result: dict[str, Any] | None = None,
    error: str | None = None,
    stage: str | None = None,
) -> dict[str, str]:
    from app.core.database import AsyncSessionLocal
    from app.models.pipeline_run import PipelineRun
    from app.services.hrm_notifications import send_hrm_telegram

    try:
        async with AsyncSessionLocal() as session:
            run = await session.get(PipelineRun, run_id)
            pipe = await session.get(Pipeline, pipeline_id)
            if run is None or pipe is None:
                return {"status": "failed", "message": "Không tìm thấy run/pipeline để gửi Telegram"}
            from types import SimpleNamespace
            from app.services.etl_digest_policy import should_suppress_manual_event
            if await should_suppress_manual_event(session, SimpleNamespace(
                event_type="PIPELINE_SUCCESS" if succeeded else "PIPELINE_FAILED",
                resource_type="pipeline", resource_id=str(pipeline_id),
                event_metadata={"run_id": str(run_id)},
            )):
                return {"status": "disabled", "message": "Job chạy thủ công, không gửi thông báo nhóm"}
            config = SnapshotPipelineConfig.model_validate(pipe.snapshot_config or {})
            if not config.notify_telegram:
                return {"status": "disabled", "message": "Pipeline tắt thông báo Telegram"}
            delivery = await send_hrm_telegram(
                session,
                succeeded=succeeded,
                pipeline_name=pipe.name,
                run_number=run.run_number,
                snapshot_key=snapshot_key,
                result=result,
                error=error,
                stage=stage,
                target_database=config.target_database,
                source_code=config.source_code,
                started_at=run.started_at,
                completed_at=datetime.now(timezone.utc),
            )
            return delivery.to_dict()
    except Exception as exc:  # pragma: no cover - notification is fail-soft
        logger.exception("hrm_telegram_unexpected_error", error=str(exc))
        return {"status": "failed", "message": f"Telegram lỗi nội bộ: {type(exc).__name__}"}


async def _registry_complete(pipeline_id: UUID, prepared: PreparedSnapshot) -> bool:
    """Whether every file of this snapshot has its figures in the registry."""
    from app.core.database import AsyncSessionLocal
    from app.models.snapshot import SnapshotFile, SnapshotInstance

    async with AsyncSessionLocal() as session:
        files = (await session.execute(
            select(SnapshotFile)
            .join(SnapshotInstance, SnapshotInstance.id == SnapshotFile.snapshot_id)
            .where(
                SnapshotInstance.pipeline_id == pipeline_id,
                SnapshotInstance.snapshot_key == prepared.snapshot_key,
            )
        )).scalars().all()
    have = {
        f.source_table for f in files
        if f.row_count is not None and (f.file_metadata or {}).get("current_rows") is not None
    }
    return set(prepared.active_metadata) <= have


async def _quality_rows_from_registry(
    pipeline_id: UUID,
    snapshot_key: str,
    selected_tables: list[str] | None = None,
) -> list[dict[str, Any]]:
    """Recover table-level audit figures for idempotent/no-op reruns."""
    from app.core.database import AsyncSessionLocal
    from app.models.snapshot import SnapshotFile, SnapshotInstance

    async with AsyncSessionLocal() as session:
        stmt = (
            select(SnapshotFile)
            .join(SnapshotInstance, SnapshotInstance.id == SnapshotFile.snapshot_id)
            .where(
                SnapshotInstance.pipeline_id == pipeline_id,
                SnapshotInstance.snapshot_key == snapshot_key,
            )
            .order_by(SnapshotFile.source_table)
        )
        if selected_tables:
            stmt = stmt.where(SnapshotFile.source_table.in_(selected_tables))
        files = (await session.execute(stmt)).scalars().all()
    rows: list[dict[str, Any]] = []
    for file_row in files:
        details = file_row.file_metadata or {}
        if file_row.row_count is None or details.get("current_rows") is None:
            raise RuntimeError(
                f"Audit snapshot thiếu source/current count ở {file_row.source_table}"
            )
        rows.append(
            {
                "table": file_row.source_table,
                "source_rows": int(file_row.row_count),
                "current_rows": int(details["current_rows"]),
                "matched": file_row.state == "reconciled",
            }
        )
    return rows


async def _write_quality_audit(
    pipeline_id: UUID,
    prepared: PreparedSnapshot,
    result: dict[str, Any],
    config: SnapshotPipelineConfig,
) -> dict[str, Any]:
    """Write mandatory Oracle audit when the pipeline selects a connection."""
    if config.quality_connection_id is None:
        return {"status": "SKIPPED", "rows": 0, "reason": "not_configured"}

    from app.core.database import AsyncSessionLocal
    from app.models.connection import Connection

    async with AsyncSessionLocal() as session:
        connection = await session.get(Connection, config.quality_connection_id)
        if connection is None:
            raise RuntimeError("Connection Oracle ghi quality không còn tồn tại")
        if connection.db_type != "oracle":
            raise RuntimeError("Connection ghi quality phải là loại Oracle")
        if not connection.encrypted_password or not connection.password_iv:
            raise RuntimeError("Connection Oracle ghi quality chưa có mật khẩu")
        oracle = OracleQualityConfig(
            host=connection.host or "",
            port=connection.port or 1521,
            service_name=connection.database_name,
            username=connection.username or "",
            password=decrypt_password(
                connection.encrypted_password, connection.password_iv
            ),
        )

    reconciliations = result.get("table_reconciliation")
    if not isinstance(reconciliations, list) or not reconciliations:
        reconciliations = await _quality_rows_from_registry(
            pipeline_id,
            prepared.snapshot_key,
            list(prepared.selected_tables),
        )
    audit = await asyncio.to_thread(
        write_oracle_quality_logs,
        oracle,
        snapshot_key=prepared.snapshot_key,
        window=prepared.window,
        source_code=config.source_code,
        target_database=config.target_database,
        reconciliations=reconciliations,
    )
    if audit.get("status") != "PASS":
        raise RuntimeError(
            f"Oracle quality ghi nhận {audit.get('failed_tables', 0)} bảng lệch"
        )
    return audit


async def _record(
    pipeline_id: UUID,
    run_id: UUID,
    prepared: PreparedSnapshot,
    source: HrmSourceConfig,
    target: SnapshotTargetConfig,
    state: str,
    result: dict[str, Any] | None = None,
    error: str | None = None,
    telegram: dict[str, str] | None = None,
    error_table: str | None = None,
    error_tables: dict[str, dict[str, str]] | None = None,
    preserve_files: bool = False,
) -> None:
    from app.core.database import AsyncSessionLocal
    from app.repositories.connection_repository import ConnectionRepository
    from app.repositories.pipeline_repository import PipelineRepository
    from app.repositories.snapshot_repository import SnapshotRepository
    from app.services.snapshot_service import SnapshotService

    result = result or {}
    rows = result.get("table_rows") if isinstance(result.get("table_rows"), dict) else None
    reconciliation = (
        result.get("table_reconciliation")
        if isinstance(result.get("table_reconciliation"), list)
        else []
    )
    payload = SnapshotObservationCreate(
        snapshot_key=prepared.snapshot_key,
        window=prepared.window,
        source_path=prepared.source_path,
        state=state,
        manifest_hash=prepared.manifest_hash,
        schema_hash=prepared.schema_hash,
        table_count=prepared.table_count,
        column_count=prepared.column_count,
        source_row_count=result.get("source_row_count"),
        target_row_count=result.get("target_row_count"),
        diff_count=result.get("diff_count"),
        dq_error_count=result.get("dq_error_count"),
        observed_at=datetime.now(ZoneInfo("UTC")),
        ready_at=datetime.now(ZoneInfo("UTC")),
        completed_at=datetime.now(ZoneInfo("UTC")) if state in {"gold_success", "gold_failed"} else None,
        details={
            "reporter": "dataplatform_worker_direct_v1",
            "target_database": target.database,
            "source_code": target.source_code,
            "execution_owner": "dataplatform_worker_97",
            "run_id": str(run_id),
            "source_host": source.host,
            "source_port": source.port,
            "error": error[:4000] if error else None,
            "reconciliation_status": result.get("reconciliation_status"),
            "reconciliation_mismatch_count": result.get(
                "reconciliation_mismatch_count"
            ),
            "table_reconciliation": result.get("table_reconciliation", []),
            "telegram_status": (telegram or {}).get("status"),
            "telegram_message": (telegram or {}).get("message"),
            "quality_log": result.get("quality_log"),
            "run_scope": "selected_files" if prepared.selected_tables else "all_files",
            "selected_tables": list(prepared.selected_tables),
        },
        files=(
            None
            if preserve_files
            else [
                SnapshotFileObservation(**item)
                for item in file_observations(
                    prepared,
                    rows,
                    reconciliation,
                    record_state=(
                        "loading" if state == "gold_running" else "validated"
                    ),
                    error_table=error_table,
                    error=error,
                    error_tables=error_tables,
                )
            ]
        ),
        file_update_mode="merge" if prepared.selected_tables else "replace",
    )
    async with AsyncSessionLocal() as session:
        from app.models.pipeline_run import PipelineRun

        run = await session.get(PipelineRun, run_id)
        if run is None or run.status in {
            "success", "failed", "partial_success", "canceled"
        }:
            logger.warning(
                "hrm_snapshot_record_ignored_for_terminal_run",
                run_id=str(run_id),
                requested_state=state,
                current_status=run.status if run else None,
            )
            return
        service = SnapshotService(
            SnapshotRepository(session), PipelineRepository(session), ConnectionRepository(session)
        )
        await service.upsert_observation(pipeline_id, payload)
        await session.commit()


async def _snapshot_exists(pipeline_id: UUID, snapshot_key: str) -> bool:
    from app.core.database import AsyncSessionLocal
    from app.models.snapshot import SnapshotInstance

    async with AsyncSessionLocal() as session:
        return (
            await session.execute(
                select(SnapshotInstance.id).where(
                    SnapshotInstance.pipeline_id == pipeline_id,
                    SnapshotInstance.snapshot_key == snapshot_key,
                )
            )
        ).scalar_one_or_none() is not None


async def run_hrm_snapshot(
    ctx: dict,
    pipeline_id: str,
    run_id: str,
    snapshot_key: str | None = None,
    force: bool = False,
    user_id: str | None = None,
    window: str | None = None,
    source_tables: list[str] | None = None,
) -> dict[str, Any]:
    """Inspect one SSH source, stream all metadata-declared tables and publish."""
    del user_id  # attribution is persisted on PipelineRun at queue time
    pid = UUID(pipeline_id)
    rid = UUID(run_id)
    lock_key = f"hrm:run-lock:{pipeline_id}"
    redis = ctx.get("redis")
    locked = await redis.set(lock_key, "1", ex=43200, nx=True) if redis else True
    if not locked:
        reason = "Một HRM run khác đang giữ execution lock"
        telegram = await _notify_run(
            pid, rid, succeeded=False, snapshot_key=snapshot_key,
            error=reason, stage="execution_lock",
        )
        await _update_run(
            rid, status="failed", stage="execution_lock", started=True,
            finished=True, error=reason, telegram=telegram,
        )
        return {"status": "failed", "reason": "another_run_is_active"}
    prepared: PreparedSnapshot | None = None
    source: HrmSourceConfig | None = None
    target: SnapshotTargetConfig | None = None
    current_stage = "connecting_source"
    cancel_check, watcher = _start_cancel_watcher(rid)
    try:
        await _update_run(
            rid, status="running", stage=current_stage, started=True
        )
        source, target, cfg = await _load_runtime(pid)
        current_stage = "discovering_snapshot"
        await _update_run(rid, stage=current_stage)
        prepared = await _inspect_with_heartbeat(
            rid,
            source,
            target,
            snapshot_key=snapshot_key,
            window=window,
            stable_seconds=cfg.stable_seconds,
            poll_seconds=cfg.poll_interval_seconds,
            max_wait_minutes=cfg.max_wait_minutes if window else 0,
            source_tables=source_tables,
            cancel_check=cancel_check,
            source_schema=cfg.source_schema,
            expected_windows=cfg.expected_windows,
        )
        if source_tables:
            from app.core.database import AsyncSessionLocal
            from app.models.snapshot import SnapshotInstance

            async with AsyncSessionLocal() as session:
                existing = (
                    await session.execute(
                        select(SnapshotInstance).where(
                            SnapshotInstance.pipeline_id == pid,
                            SnapshotInstance.snapshot_key == prepared.snapshot_key,
                        )
                    )
                ).scalar_one_or_none()
            if existing is None:
                raise RuntimeError("Snapshot cần chạy lại chưa được ghi nhận")
            if existing.schema_hash and existing.schema_hash != prepared.schema_hash:
                raise RuntimeError(
                    "Metadata snapshot đã thay đổi; hãy chạy lại toàn bộ snapshot để bảo đảm schema"
                )
        # The loader publishes with DELETE+INSERT.  Fail closed before its
        # first SingleStore DDL/DML when an exact generated name already
        # exists without a successful run proving this pipeline owned it.
        if settings.DATALAKE_DIALECT.lower() == "singlestore":
            from app.core.database import AsyncSessionLocal
            from app.services.singlestore_target_guard import (
                assert_writer_targets_safe,
                snapshot_pipeline_owns_current_database,
            )

            target_tables = [target.dq_table, target.run_table]
            for table in prepared.active_metadata:
                target_tables.extend(
                    [
                        target.raw_table(table),
                        target.current_table(table),
                        target.history_table(table),
                    ]
                )
            async with AsyncSessionLocal() as session:
                owns_target = await snapshot_pipeline_owns_current_database(
                    session, pid
                )
            await assert_writer_targets_safe(
                target_tables,
                owns_current=owns_target,
                writer_label=f"snapshot pipeline {pid}",
            )
        current_stage = "loading_gold"
        await _update_run(rid, stage=current_stage)
        preserve_existing_files = (
            not prepared.selected_tables
            and await _snapshot_exists(pid, prepared.snapshot_key)
        )
        await _record(
            pid,
            rid,
            prepared,
            source,
            target,
            "gold_running",
            preserve_files=preserve_existing_files,
        )
        # SingleStore loads through LAKEHOUSE_URL; the Iceberg loader writes
        # through the REST catalog and counts through StarRocks instead.
        if settings.DATALAKE_DIALECT.lower() == "singlestore" and not settings.LAKEHOUSE_URL:
            raise RuntimeError("LAKEHOUSE_URL chưa được cấu hình")
        result = await _load_with_live_progress(
            rid,
            pid,
            source,
            prepared,
            target,
            settings.LAKEHOUSE_URL or "",
            force=force,
            cancel_check=cancel_check,
        )
        if result.get("reconciliation_status") != "MATCH":
            raise RuntimeError(
                "Đối soát MISMATCH hoặc chưa hoàn tất; không công bố run thành công"
            )
        if result.get("status") == "already_succeeded" and not await _registry_complete(pid, prepared):
            # The run that published this snapshot died before it stored each
            # file's figures; take them back from the lake.
            current_stage = "recovering_figures"
            await _update_run(rid, stage=current_stage)
            result.update(await asyncio.to_thread(
                recover_published_snapshot, prepared, target, settings.LAKEHOUSE_URL or ""
            ))
            if result["reconciliation_mismatch_count"]:
                raise RuntimeError(
                    f"Khôi phục số liệu: {result['reconciliation_mismatch_count']} bảng raw/current "
                    "khác lát lịch sử của snapshot"
                )
        current_stage = "writing_quality_log"
        await _update_run(rid, stage=current_stage)
        result["quality_log"] = await _write_quality_audit(
            pid, prepared, result, cfg
        )
        current_stage = "notifying_telegram"
        telegram = await _notify_run(
            pid,
            rid,
            succeeded=True,
            snapshot_key=prepared.snapshot_key,
            result=result,
            stage=current_stage,
        )
        result["telegram_status"] = telegram["status"]
        result["telegram_message"] = telegram["message"]
        await _record(
            pid,
            rid,
            prepared,
            source,
            target,
            "gold_success",
            result=result,
            telegram=telegram,
            preserve_files=(
                result.get("status") == "already_succeeded" and not result.get("recovered_from_target")
            ),
        )
        final_status = (
            "success" if telegram["status"] in {"sent", "disabled"} else "partial_success"
        )
        await _update_run(
            rid,
            status=final_status,
            stage=("completed" if final_status == "success" else "notification_failed"),
            finished=True,
            result=result,
            telegram=telegram,
        )
        if result.get("status") == "already_succeeded":
            logger.info("hrm_snapshot_already_succeeded", pipeline_id=pipeline_id, snapshot=prepared.snapshot_key)
            return result
        logger.info(
            "hrm_snapshot_direct_success",
            pipeline_id=pipeline_id,
            snapshot=prepared.snapshot_key,
            source_rows=result.get("source_row_count"),
        )
        return result
    except SnapshotCanceledError as exc:
        cancel_message = str(exc) or "Đã dừng theo yêu cầu người dùng"
        telegram = await _notify_run(
            pid,
            rid,
            succeeded=False,
            snapshot_key=prepared.snapshot_key if prepared else snapshot_key,
            error=cancel_message,
            stage="canceled",
        )
        if prepared is not None and source is not None and target is not None:
            try:
                await _record(
                    pid,
                    rid,
                    prepared,
                    source,
                    target,
                    "gold_failed",
                    error=cancel_message,
                    telegram=telegram,
                    preserve_files=True,
                )
            except Exception as record_exc:  # pragma: no cover - preserve original intent
                logger.error("hrm_snapshot_cancel_record_failed", error=str(record_exc))
        await _update_run(
            rid,
            status="canceled",
            stage="canceled",
            finished=True,
            error=cancel_message,
            telegram=telegram,
        )
        logger.info(
            "hrm_snapshot_canceled",
            pipeline_id=pipeline_id,
            run_id=str(rid),
            stage=current_stage,
        )
        return {"status": "canceled", "reason": cancel_message}
    except Exception as exc:
        load_error = exc if isinstance(exc, SnapshotLoadError) else None
        failure_result = load_error.partial_result if load_error else None
        telegram = await _notify_run(
            pid,
            rid,
            succeeded=False,
            snapshot_key=prepared.snapshot_key if prepared else snapshot_key,
            result=failure_result,
            error=str(exc),
            stage=current_stage,
        )
        if prepared is not None and source is not None and target is not None:
            try:
                await _record(
                    pid,
                    rid,
                    prepared,
                    source,
                    target,
                    "gold_failed",
                    result=failure_result,
                    error=str(exc),
                    telegram=telegram,
                    error_table=load_error.source_table if load_error else None,
                    error_tables=load_error.file_errors if load_error else None,
                )
            except Exception as record_exc:  # pragma: no cover - preserve original error
                logger.error("hrm_snapshot_failure_record_failed", error=str(record_exc))
        await _update_run(
            rid,
            status="failed",
            stage=current_stage,
            finished=True,
            result=failure_result,
            error=str(exc),
            telegram=telegram,
        )
        logger.exception("hrm_snapshot_direct_failed", pipeline_id=pipeline_id, error=str(exc))
        raise
    finally:
        await _stop_watcher(watcher)
        if redis and locked:
            await redis.delete(lock_key)


def windows_due_now(config: Any, this_hour: str, window: str | None = None) -> list[str]:
    """Match declared HHMM windows; accept HH for legacy callers.

    `window` forces a single window and bypasses the hour match, which is what
    a manual run or an older per-window entry point needs.
    """
    if not isinstance(config, dict):
        return []
    if config.get("kind") not in {"snapshot_ssh", "hrm_snapshot"}:
        return []
    if config.get("operating_mode") != "direct":
        return []
    if window is not None:
        return [window]
    declared = [str(item) for item in (config.get("expected_windows") or ["1200", "2300"])]
    return [item for item in declared if item == this_hour or (len(this_hour) == 2 and item[:2] == this_hour)]


def due_windows(config: Any, now: datetime, window: str | None = None) -> list[tuple[str, str]]:
    """``[(window, business day)]`` due at ``now`` for one pipeline.

    A pipeline may start a fixed delay after its delivery window — the Iceberg
    lake reads the same HRM export 30 minutes after SS does, so the two
    deployments never hold the SSH source at the same time. The business day
    is the window's, not the clock's.
    """
    settings_ = config if isinstance(config, dict) else {}
    delay = int(settings_.get("schedule_delay_minutes") or 0)
    shifted = now - timedelta(minutes=delay)
    return [
        (item, shifted.strftime("%Y%m%d"))
        for item in windows_due_now(config, shifted.strftime("%H%M"), window)
    ]


async def _enqueue_window(ctx: dict, window: str | None = None) -> dict[str, int]:
    """Queue the active Snapshot SSH pipelines whose delivery window is now.

    Each pipeline declares HHMM delivery windows. The minute scheduler only
    picks windows matching the current business minute.  Passing `window`
    explicitly keeps the older per-window entry points working.
    """
    from app.core.database import AsyncSessionLocal

    async with AsyncSessionLocal() as session:
        rows = (await session.execute(select(Pipeline).where(Pipeline.status == "active", Pipeline.snapshot_config.is_not(None)))).scalars().all()
    now = datetime.now(ZoneInfo("Asia/Ho_Chi_Minh"))
    pipelines: list[tuple[Any, str, str]] = []
    for row in rows:
        for item, day in due_windows(row.snapshot_config, now, window):
            pipelines.append((row, item, day))
    queued = 0
    skipped = 0
    for pipe, window, day in pipelines:
        try:
            from app.repositories.connection_repository import ConnectionRepository
            from app.repositories.pipeline_repository import PipelineRepository
            from app.repositories.snapshot_repository import SnapshotRepository
            from app.services.snapshot_service import SnapshotService

            async with AsyncSessionLocal() as session:
                service = SnapshotService(
                    SnapshotRepository(session),
                    PipelineRepository(session),
                    ConnectionRepository(session),
                )
                await service.queue_run(
                    pipe.id,
                    snapshot_key=None,
                    force=False,
                    user_id=None,
                    triggered_by="schedule",
                    window=window,
                    pool=ctx["redis"],
                    job_id=f"hrm:schedule:{pipe.id}:{day}:{window}",
                )
                queued += 1
        except Exception as exc:  # one pipeline must not block the others
            skipped += 1
            logger.warning(
                "hrm_schedule_queue_skipped",
                pipeline_id=str(pipe.id),
                window=window,
                error=str(exc),
            )
    return {"pipelines": len(pipelines), "queued": queued, "skipped": skipped}


async def hrm_window_schedule(ctx: dict) -> dict[str, int]:
    """Hourly entry point: queue whichever pipelines deliver at this hour."""
    return await _enqueue_window(ctx)
