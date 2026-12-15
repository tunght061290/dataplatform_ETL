"""Registry and queue facade for direct snapshot-folder synchronization."""
from datetime import datetime, timezone
from uuid import UUID, uuid4

import structlog

from app.core.exceptions import NotFoundException, ValidationException
from app.models.snapshot import SnapshotFile, SnapshotInstance
from app.models.pipeline_run import PipelineRun
from app.repositories.connection_repository import ConnectionRepository
from app.repositories.pipeline_repository import PipelineRepository
from app.repositories.snapshot_repository import SnapshotRepository
from app.repositories.pipeline_run_repository import PipelineRunRepository
from app.schemas.snapshot import (
    SNAPSHOT_STATES,
    SnapshotObservationCreate,
    SnapshotPipelineConfig,
)

logger = structlog.get_logger()


class SnapshotService:
    def __init__(
        self,
        snapshot_repo: SnapshotRepository,
        pipeline_repo: PipelineRepository,
        connection_repo: ConnectionRepository,
    ):
        self.snapshot_repo = snapshot_repo
        self.pipeline_repo = pipeline_repo
        self.connection_repo = connection_repo

    async def _get_snapshot_pipeline(self, pipeline_id: UUID):
        pipe = await self.pipeline_repo.get_by_id(pipeline_id)
        if pipe is None:
            raise NotFoundException(f"Pipeline {pipeline_id} không tồn tại")
        cfg = pipe.snapshot_config if isinstance(pipe.snapshot_config, dict) else None
        if not cfg or cfg.get("kind") not in {"snapshot_ssh", "hrm_snapshot"}:
            raise ValidationException("Pipeline này không phải Snapshot SSH")
        try:
            config = SnapshotPipelineConfig.model_validate(cfg)
        except ValueError as exc:
            raise ValidationException(f"Cấu hình Snapshot SSH không hợp lệ: {exc}") from exc
        if config.operating_mode != "direct" or config.loader != "direct_ssh":
            raise ValidationException("Snapshot SSH chưa ở chế độ direct")
        if (
            pipe.sink_database != config.target_database
            or pipe.sink_schema != config.target_database
        ):
            raise ValidationException(
                "Database đích của pipeline không khớp cấu hình Snapshot SSH"
            )
        conn = await self.connection_repo.get_by_id(pipe.source_connection_id)
        if conn is None or conn.db_type != "snapshot_folder":
            raise ValidationException(
                "Snapshot SSH yêu cầu connection loại snapshot_folder"
            )
        return pipe, conn

    async def queue_run(
        self,
        pipeline_id: UUID,
        *,
        snapshot_key: str | None,
        force: bool,
        source_tables: list[str] | None = None,
        user_id: UUID | None,
        triggered_by: str = "manual",
        parent_run_id: UUID | None = None,
        window: str | None = None,
        pool=None,
        job_id: str | None = None,
    ) -> tuple[str, str]:
        pipe, conn = await self._get_snapshot_pipeline(pipeline_id)
        config = SnapshotPipelineConfig.model_validate(pipe.snapshot_config)
        if pipe.status != "active":
            raise ValidationException("Pipeline đang tạm dừng; hãy bật lại trước khi chạy")
        if conn.encrypted_password is None or conn.password_iv is None:
            raise ValidationException(
                "Connection Snapshot SSH chưa có mật khẩu. Hãy mở Connection, "
                "nhập mật khẩu rồi bấm Lưu và kiểm tra."
            )
        if conn.last_test_status != "success":
            raise ValidationException(
                "Connection Snapshot SSH chưa Test thành công sau lần lưu gần nhất. "
                "Hãy mở Connection và bấm Lưu và kiểm tra trước khi đồng bộ."
            )
        from app.services.snapshot_notifications import snapshot_telegram_ready
        notify = bool((pipe.snapshot_config or {}).get("notify_telegram", True))
        if notify and not await snapshot_telegram_ready(self.snapshot_repo.session):
            raise ValidationException(
                "Telegram vận hành chưa sẵn sàng. Admin hãy cấu hình Bot token + "
                "Chat ID trong Cài đặt hệ thống, lưu và gửi thử thành công."
            )

        run_repo = PipelineRunRepository(self.snapshot_repo.session)
        run_number = await run_repo.next_run_number(pipeline_id)
        latest = await run_repo.get_latest_one(pipeline_id)
        if latest and latest.status in {
            "pending", "running", "waiting_source", "canceling"
        }:
            raise ValidationException(
                f"Run #{latest.run_number} đang xử lý; không tạo thêm run trùng."
            )

        selected_tables = list(source_tables or [])
        if selected_tables:
            if not snapshot_key:
                raise ValidationException(
                    "Chạy lại từng file yêu cầu chọn một snapshot cụ thể"
                )
            snapshot = await self.snapshot_repo.get_by_key(pipeline_id, snapshot_key)
            if snapshot is None:
                raise ValidationException("Snapshot cần chạy lại chưa được ghi nhận")
            files = await self.snapshot_repo.list_files(snapshot.id)
            available = {row.source_table.casefold(): row.source_table for row in files}
            missing = [name for name in selected_tables if name.casefold() not in available]
            if missing:
                raise ValidationException(
                    "Snapshot không có file/bảng: " + ", ".join(missing)
                )
            selected_tables = [available[name.casefold()] for name in selected_tables]

        requested = snapshot_key or (f"window {window}" if window else "folder mới nhất")
        if selected_tables:
            requested = f"{len(selected_tables)} file của snapshot {snapshot_key}"
        job_id = job_id or f"snapshot:{pipeline_id}:{uuid4()}"
        run = PipelineRun(
            pipeline_id=pipeline_id,
            run_number=run_number,
            dagster_run_id=job_id,
            status="pending",
            triggered_by=triggered_by,
            triggered_by_user=user_id,
            parent_run_id=parent_run_id,
            run_metadata={
                "kind": "snapshot_ssh",
                "stage": "queued",
                "requested_snapshot": snapshot_key,
                "window": window,
                "target_database": config.target_database,
                "raw_database": config.raw_database or config.target_database,
                "raw_table_name_mode": config.raw_table_name_mode,
                "source_code": config.source_code,
                "run_scope": "selected_files" if selected_tables else "all_files",
                "selected_tables": selected_tables,
                "reconciliation_status": "pending",
                "telegram_status": "pending",
            },
        )
        await run_repo.create(run)
        # Commit first: worker may start immediately and must always find run_id.
        await self.snapshot_repo.session.commit()

        async def fail_enqueue(message: str) -> None:
            from app.services.snapshot_notifications import send_snapshot_telegram

            delivery = await send_snapshot_telegram(
                self.snapshot_repo.session,
                succeeded=False,
                pipeline_name=pipe.name,
                run_number=run.run_number,
                snapshot_key=snapshot_key,
                error=message,
                stage="enqueue",
                target_database=config.target_database,
                source_code=config.source_code,
            )
            run.status = "failed"
            run.finished_at = datetime.now(timezone.utc)
            run.error_message = message[:4000]
            run.run_metadata = {
                **(run.run_metadata or {}),
                "stage": "enqueue_failed",
                "reconciliation_status": "not_started",
                "telegram_status": delivery.status,
                "telegram_message": delivery.message,
            }
            await run_repo.update(run)
            await self.snapshot_repo.session.commit()

        try:
            if pool is None:
                from app.queue.pool import get_pool
                pool = get_pool()
            job = await pool.enqueue_job(
                "run_snapshot_sync",
                str(pipeline_id),
                str(run.id),
                snapshot_key,
                force,
                str(user_id) if user_id else None,
                window,
                selected_tables,
                _job_id=job_id,
            )
        except Exception as exc:
            message = f"Không thể xếp job snapshot vào hàng đợi: {type(exc).__name__}"
            await fail_enqueue(message)
            raise ValidationException(message) from exc
        if job is None:
            message = "Không thể xếp job snapshot vào hàng đợi"
            await fail_enqueue(message)
            raise ValidationException(message)
        return (
            job_id,
            f"Run #{run_number} đã xếp lịch đồng bộ {requested} từ "
            f"{conn.host}:{conn.port} vào {config.target_database}",
        )

    @staticmethod
    def _validate_source_path(
        source_path: str, snapshot_key: str, root: str, folder_format: str,
    ) -> None:
        from app.services.snapshot_remote import folder_key, sftp_path

        normalized = sftp_path(source_path).casefold()
        expected_root = sftp_path(root).casefold()
        if not normalized.startswith(expected_root.rstrip("/") + "/"):
            raise ValidationException(
                "source_path phải nằm dưới remote_base_path đã cấu hình"
            )
        folder = sftp_path(source_path).rsplit("/", 1)[-1]
        if folder_key(folder, folder_format) != snapshot_key:
            raise ValidationException("Thư mục của source_path không khớp snapshot_key")

    async def upsert_observation(
        self, pipeline_id: UUID, payload: SnapshotObservationCreate
    ) -> tuple[SnapshotInstance, list[SnapshotFile]]:
        pipe, conn = await self._get_snapshot_pipeline(pipeline_id)
        config = SnapshotPipelineConfig.model_validate(pipe.snapshot_config)
        from app.services.snapshot_contract import file_contract

        extra = conn.extra or {}
        self._validate_source_path(
            payload.source_path, payload.snapshot_key,
            str(extra.get("remote_base_path") or ""), file_contract(extra).folder_format,
        )
        if payload.state == "gold_success":
            if payload.details.get("target_database") != config.target_database:
                raise ValidationException(
                    "gold_success có target_database không khớp pipeline"
                )
            if payload.details.get("source_code") != config.source_code:
                raise ValidationException("gold_success có source_code không khớp pipeline")

        # Defensive duplicate check before DB unique constraint returns an
        # opaque IntegrityError.
        if payload.files is not None:
            names = [f.file_name.casefold() for f in payload.files]
            if len(names) != len(set(names)):
                raise ValidationException("files[].file_name phải duy nhất")

        snapshot = await self.snapshot_repo.get_by_key(
            pipeline_id, payload.snapshot_key
        )
        if payload.file_update_mode == "merge" and snapshot is None:
            raise ValidationException(
                "Không thể chạy lại từng file khi snapshot chưa được ghi nhận"
            )
        # The read-only legacy reporter may resend the same successful record
        # after the direct gold worker finished. Preserve the stronger gold state
        # and gold quality numbers instead of silently downgrading the UI.
        preserve_gold = (
            snapshot is not None
            and snapshot.state in {"gold_running", "gold_success", "gold_failed"}
            and payload.state == "legacy_success"
        )
        computed_diff = payload.diff_count
        if (
            computed_diff is None
            and payload.source_row_count is not None
            and payload.target_row_count is not None
        ):
            computed_diff = payload.source_row_count - payload.target_row_count

        values = {
            "window": payload.window,
            "source_path": payload.source_path,
            "state": payload.state,
            "manifest_hash": payload.manifest_hash,
            "schema_hash": payload.schema_hash,
            "table_count": payload.table_count,
            "column_count": payload.column_count,
            "source_row_count": payload.source_row_count,
            "target_row_count": payload.target_row_count,
            "diff_count": computed_diff,
            "dq_error_count": payload.dq_error_count,
            "ready_at": payload.ready_at,
            "completed_at": payload.completed_at,
            "snapshot_metadata": payload.details,
        }
        if payload.file_update_mode == "merge" and snapshot is not None:
            # A subset inspection hashes only the selected CSVs. Preserve the
            # original full manifest/schema and aggregate counts until the
            # merged file rows below have been recalculated.
            values.update(
                {
                    "manifest_hash": snapshot.manifest_hash,
                    "schema_hash": snapshot.schema_hash,
                    "table_count": snapshot.table_count,
                    "column_count": snapshot.column_count,
                    "source_row_count": snapshot.source_row_count,
                    "target_row_count": snapshot.target_row_count,
                    "diff_count": snapshot.diff_count,
                    "dq_error_count": snapshot.dq_error_count,
                    "snapshot_metadata": {
                        **(snapshot.snapshot_metadata or {}),
                        "last_retry": payload.details,
                    },
                }
            )
        if preserve_gold:
            values = {
                "window": snapshot.window,
                "source_path": snapshot.source_path,
                "state": snapshot.state,
                "manifest_hash": snapshot.manifest_hash,
                "schema_hash": snapshot.schema_hash,
                "table_count": snapshot.table_count,
                "column_count": snapshot.column_count,
                "source_row_count": snapshot.source_row_count,
                "target_row_count": snapshot.target_row_count,
                "diff_count": snapshot.diff_count,
                "dq_error_count": snapshot.dq_error_count,
                "ready_at": snapshot.ready_at,
                "completed_at": snapshot.completed_at,
                "snapshot_metadata": {
                    **(snapshot.snapshot_metadata or {}),
                    "legacy_reported": True,
                    "legacy_details": payload.details,
                },
            }
        if snapshot is None:
            snapshot = SnapshotInstance(
                pipeline_id=pipeline_id,
                snapshot_key=payload.snapshot_key,
                observed_at=payload.observed_at or datetime.now(timezone.utc),
                **values,
            )
            snapshot = await self.snapshot_repo.create(snapshot)
        else:
            for field, value in values.items():
                setattr(snapshot, field, value)
            if payload.observed_at is not None:
                snapshot.observed_at = payload.observed_at
            snapshot = await self.snapshot_repo.update(snapshot)

        if payload.files is not None:
            files = [
                SnapshotFile(
                    snapshot_id=snapshot.id,
                    source_table=item.source_table,
                    file_name=item.file_name,
                    size_bytes=item.size_bytes,
                    modified_at=item.modified_at,
                    row_count=item.row_count,
                    column_count=item.column_count,
                    state=item.state,
                    error_message=item.error_message,
                    file_metadata=item.details,
                )
                for item in payload.files
            ]
            if payload.file_update_mode == "merge":
                files = await self.snapshot_repo.merge_files(snapshot.id, files)
                reconciled = [row for row in files if row.state == "reconciled"]
                failed = [
                    row for row in files
                    if row.state in {"load_failed", "mismatch", "invalid", "missing"}
                ]
                source_known = all(row.row_count is not None for row in reconciled)
                target_known = all(
                    (row.file_metadata or {}).get("current_rows") is not None
                    for row in reconciled
                )
                if files and len(reconciled) == len(files):
                    snapshot.state = "gold_success"
                    snapshot.completed_at = payload.completed_at or datetime.now(timezone.utc)
                elif failed:
                    snapshot.state = "gold_failed"
                else:
                    # A repaired file cannot make the whole snapshot green
                    # while sibling files have not reached reconciliation.
                    snapshot.state = (
                        "validated" if payload.state == "gold_success" else payload.state
                    )
                snapshot.table_count = len(files)
                snapshot.column_count = sum(row.column_count or 0 for row in files)
                if source_known and len(reconciled) == len(files):
                    snapshot.source_row_count = sum(row.row_count or 0 for row in files)
                if target_known and len(reconciled) == len(files):
                    snapshot.target_row_count = sum(
                        int((row.file_metadata or {}).get("current_rows") or 0)
                        for row in files
                    )
                if (
                    snapshot.source_row_count is not None
                    and snapshot.target_row_count is not None
                ):
                    snapshot.diff_count = (
                        snapshot.source_row_count - snapshot.target_row_count
                    )
                snapshot.dq_error_count = sum(
                    int((row.file_metadata or {}).get("dq_error_count") or 0)
                    for row in files
                )
                snapshot.snapshot_metadata = {
                    **(snapshot.snapshot_metadata or {}),
                    "reconciliation_status": (
                        "MATCH"
                        if files and len(reconciled) == len(files)
                        else "MISMATCH" if failed else "NOT_COMPLETED"
                    ),
                    "reconciliation_mismatch_count": len(failed),
                }
                await self.snapshot_repo.update(snapshot)
            else:
                files = await self.snapshot_repo.replace_files(snapshot.id, files)
        else:
            files = await self.snapshot_repo.list_files(snapshot.id)

        logger.info(
            "snapshot_observation_upserted",
            pipeline_id=str(pipeline_id),
            snapshot_key=payload.snapshot_key,
            state=payload.state,
            files=len(files),
            target_database=config.target_database,
            source_code=config.source_code,
        )
        return snapshot, files

    async def list(
        self,
        pipeline_id: UUID,
        *,
        limit: int = 50,
        offset: int = 0,
        state: str | None = None,
    ) -> tuple[list[SnapshotInstance], int, dict[UUID, list[SnapshotFile]]]:
        await self._get_snapshot_pipeline(pipeline_id)
        if state is not None and state not in SNAPSHOT_STATES:
            raise ValidationException(f"state phải thuộc {sorted(SNAPSHOT_STATES)}")
        items, total = await self.snapshot_repo.list(
            pipeline_id, limit=limit, offset=offset, state=state
        )
        files = await self.snapshot_repo.list_files_for_snapshots([x.id for x in items])
        return items, total, files

    async def summary(self, pipeline_id: UUID):
        pipe, conn = await self._get_snapshot_pipeline(pipeline_id)
        config = SnapshotPipelineConfig.model_validate(pipe.snapshot_config)
        items, total = await self.snapshot_repo.list(pipeline_id, limit=1)
        files = (
            await self.snapshot_repo.list_files(items[0].id) if items else []
        )
        counts = await self.snapshot_repo.count_by_state(pipeline_id)
        latest_run = await PipelineRunRepository(
            self.snapshot_repo.session
        ).get_latest_one(pipeline_id)
        return (
            items[0] if items else None,
            files,
            total,
            counts,
            conn,
            latest_run,
            config,
        )
