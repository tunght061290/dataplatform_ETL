"""Operator-facing batch history, health and reviewed recovery campaigns."""

from uuid import UUID
from fastapi import APIRouter, Depends
from pydantic import BaseModel, Field
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession
from app.core.database import get_db
from app.core.exceptions import (
    ConflictException,
    NotFoundException,
    ValidationException,
)
from app.core.permissions import require_roles
from app.models.user import User
from app.models.pipeline import Pipeline
from app.models.pipeline_run import PipelineRun
from app.models.pipeline_operations import (
    PipelineRevision,
    BatchBackfill,
    PipelineOperationPolicy,
)
from app.repositories.pipeline_table_repository import PipelineTableRepository
from app.schemas.pipeline import PipelineUpdate, PipelineRunResponse
from app.api.v1.pipeline_backfills import campaign_response
from app.services.backfill_gate import default_policy
from app.services.pipeline_operations import (
    configuration,
    normalize_configuration,
    data_health,
)

router = APIRouter(dependencies=[Depends(require_roles("admin", "de"))])


async def get_pipe(db, pid, lock=False):
    statement = select(Pipeline).where(Pipeline.id == pid)
    if lock:
        statement = statement.with_for_update().execution_options(
            populate_existing=True
        )
    pipe = await db.scalar(statement)
    if pipe is None:
        raise NotFoundException("Pipeline không tồn tại.")
    if pipe.pipeline_type == "cdc" or pipe.snapshot_config is not None:
        raise ValidationException("Chức năng này dành cho batch ingestion.")
    return pipe


async def log_action(db, user, pipe, event, metadata):
    from app.modules.audit.schemas import CreateAuditLog
    from app.modules.audit.service import AuditService

    await AuditService(db).log(
        CreateAuditLog(
            user_id=user.id,
            username=user.username,
            event_type=event,
            resource_type="pipeline",
            resource_id=str(pipe.id),
            resource_name=pipe.name,
            message=event,
            metadata=metadata,
        )
    )


class RestoreRequest(BaseModel):
    expected_version: int = Field(ge=1)


class PolicyRequest(BaseModel):
    freshness_minutes: int | None = Field(default=None, ge=1, le=525600)


@router.get("/{pipeline_id}/operations")
async def operations(pipeline_id: UUID, db: AsyncSession = Depends(get_db)):
    pipe = await get_pipe(db, pipeline_id)
    revisions = (
        (
            await db.execute(
                select(PipelineRevision)
                .where(PipelineRevision.pipeline_id == pipe.id)
                .order_by(PipelineRevision.version.desc())
                .limit(50)
            )
        )
        .scalars()
        .all()
    )
    campaigns = (
        (
            await db.execute(
                select(BatchBackfill)
                .where(BatchBackfill.pipeline_id == pipe.id)
                .order_by(BatchBackfill.created_at.desc())
                .limit(50)
            )
        )
        .scalars()
        .all()
    )
    return {
        "health": await data_health(db, pipe),
        "revisions": [
            {"version": r.version, "created_at": r.created_at} for r in revisions
        ],
        "campaigns": [campaign_response(c) for c in campaigns],
        "current_version": pipe.version,
        # What a new reload campaign starts from (editable per campaign).
        "backfill_defaults": default_policy(),
    }


@router.get("/{pipeline_id}/revisions/{version}")
async def revision(pipeline_id: UUID, version: int, db: AsyncSession = Depends(get_db)):
    pipe = await get_pipe(db, pipeline_id)
    row = await db.scalar(
        select(PipelineRevision).where(
            PipelineRevision.pipeline_id == pipe.id, PipelineRevision.version == version
        )
    )
    if row is None:
        raise NotFoundException("Phiên bản không tồn tại.")
    current = configuration(
        pipe, await PipelineTableRepository(db).list_by_pipeline(pipe.id)
    )
    saved = normalize_configuration(row.config)
    differences = [
        {"field": key, "before": current.get(key), "after": saved.get(key)}
        for key in sorted(set(current) | set(saved))
        if current.get(key) != saved.get(key)
    ]
    return {
        "version": version,
        "current_version": pipe.version,
        "config": saved,
        "changes": differences,
    }


@router.post("/{pipeline_id}/revisions/{version}/restore")
async def restore(
    pipeline_id: UUID,
    version: int,
    payload: RestoreRequest,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(require_roles("admin", "de")),
):
    from app.api.v1.pipelines import _svc

    # Restore also updates dependencies: use the same global-before-row lock
    # order as PipelineService.update to avoid deadlocking another editor.
    await db.execute(text("SELECT pg_advisory_xact_lock(11920260905)"))
    pipe = await get_pipe(db, pipeline_id, True)
    if pipe.status != "inactive":
        raise ConflictException(
            "Tạm dừng pipeline trước khi khôi phục cấu hình; dữ liệu đích không tự thay đổi."
        )
    if await db.scalar(
        select(PipelineRun.id)
        .where(
            PipelineRun.pipeline_id == pipe.id,
            PipelineRun.status.in_(
                ["queued", "pending", "running", "waiting_source", "canceling"]
            ),
        )
        .limit(1)
    ):
        raise ConflictException(
            "Chờ hoặc hủy run chưa kết thúc trước khi khôi phục cấu hình."
        )
    row = await db.scalar(
        select(PipelineRevision).where(
            PipelineRevision.pipeline_id == pipe.id, PipelineRevision.version == version
        )
    )
    if row is None:
        raise NotFoundException("Phiên bản không tồn tại.")
    saved = normalize_configuration(row.config)
    result = await _svc(db).update(
        pipe.id,
        PipelineUpdate.model_validate(
            {**saved, "expected_version": payload.expected_version}
        ),
    )
    restored = configuration(
        result, await PipelineTableRepository(db).list_by_pipeline(pipe.id)
    )
    if restored != saved:
        raise ConflictException(
            "Phiên bản cũ không còn phù hợp quy ước cấu hình hiện tại. Hãy mở chỉnh sửa và duyệt cấu hình mới; chưa khôi phục thay đổi nào."
        )
    await log_action(
        db,
        user,
        pipe,
        "PIPELINE_CONFIG_RESTORE",
        {"from_version": version, "new_version": result.version},
    )
    return {"version": result.version}


@router.put("/{pipeline_id}/operations/policy")
async def policy(
    pipeline_id: UUID,
    payload: PolicyRequest,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(require_roles("admin", "de")),
):
    pipe = await get_pipe(db, pipeline_id, True)
    record = await db.get(PipelineOperationPolicy, pipe.id)
    if record is None:
        record = PipelineOperationPolicy(pipeline_id=pipe.id)
        db.add(record)
    # The wizard sends the threshold on every save. Re-arming the alert each
    # time re-announced a late spell the chat had already been told about;
    # only a changed threshold is a new question.
    if record.freshness_minutes != payload.freshness_minutes:
        record.alerted_for = None
    record.freshness_minutes = payload.freshness_minutes
    await log_action(db, user, pipe, "PIPELINE_FRESHNESS_POLICY", payload.model_dump())
    await db.flush()
    return await data_health(db, pipe)


@router.get("/{pipeline_id}/runs/{run_id}/detail")
async def run_detail(
    pipeline_id: UUID, run_id: UUID, db: AsyncSession = Depends(get_db)
):
    await get_pipe(db, pipeline_id)
    run = await db.scalar(
        select(PipelineRun).where(
            PipelineRun.id == run_id, PipelineRun.pipeline_id == pipeline_id
        )
    )
    if run is None:
        raise NotFoundException("Run không thuộc pipeline này.")
    metadata = run.run_metadata or {}
    allowed = {
        "config_snapshot",
        "trigger_started_at",
        "preparation_started_at",
        "prepared_at",
        "dagster_accepted_at",
        "worker_started_at",
        "seatunnel_submitted_at",
        "startup_phase_ms",
        "post_run_delivery",
        "ingest_windows",
        "backfill_campaign_id",
        "backfill_partition",
        "dispatch_dagster_run_id",
    }
    return {
        "run": PipelineRunResponse.model_validate(run),
        "execution": {k: v for k, v in metadata.items() if k in allowed},
    }
