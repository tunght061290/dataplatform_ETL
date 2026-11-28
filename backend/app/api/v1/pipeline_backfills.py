"""Reloading data of a batch pipeline: gaps, reviewed plans and campaigns.

One place for it (01/10/2026): the per-table "Chạy lại theo watermark" card on
Tổng quan and the campaign tab did the same thing through the same trigger, and
neither could say which slices were missing.
"""

from datetime import date, datetime, timezone
import re
from typing import Literal, Optional
from uuid import UUID

from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel, Field, field_validator, model_validator
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.exceptions import ConflictException, NotFoundException, ValidationException
from app.core.permissions import require_roles
from app.models.pipeline_operations import BatchBackfill
from app.models.pipeline_run import PipelineRun
from app.models.user import User
from app.repositories.pipeline_table_repository import PipelineTableRepository
from app.services.backfill_gate import IN_FLIGHT, default_policy
from app.services.pipeline_operations import backfill_plan

router = APIRouter(dependencies=[Depends(require_roles("admin", "de"))])

_CLOCK_RE = re.compile(r"^([01]\d|2[0-3]):[0-5]\d$")


class BackfillTableRequest(BaseModel):
    table_id: UUID
    backfill_from: str = Field(default="", max_length=100)
    backfill_to: str = Field(default="", max_length=100)
    partition_by: Literal["range", "slice", "day", "month", "value"] = "range"
    # Slices named one by one (from the gaps report), one part each.
    values: Optional[list[str]] = Field(default=None, max_length=200)

    @model_validator(mode="after")
    def _bounds(self):
        if not self.values and not (self.backfill_from.strip() and self.backfill_to.strip()):
            raise ValueError("Cần mốc từ và đến, hoặc danh sách lát cần nạp.")
        return self


class BackfillPolicy(BaseModel):
    quiet_from: Optional[str] = None
    quiet_to: Optional[str] = None
    yield_minutes: int = Field(default=60, ge=0, le=720)

    @field_validator("quiet_from", "quiet_to")
    @classmethod
    def _clock(cls, value):
        value = (value or "").strip() or None
        if value is not None and not _CLOCK_RE.fullmatch(value):
            raise ValueError("Giờ phải có dạng HH:MM.")
        return value

    @model_validator(mode="after")
    def _both(self):
        if bool(self.quiet_from) != bool(self.quiet_to):
            raise ValueError("Khung giờ không chạy cần cả giờ bắt đầu và giờ kết thúc.")
        return self


class BackfillRequest(BaseModel):
    name: str = Field(min_length=1, max_length=200)
    expected_version: int = Field(ge=1)
    tables: list[BackfillTableRequest] = Field(min_length=1, max_length=200)
    # Omitted: the deployment defaults (BATCH_BACKFILL_*).
    policy: Optional[BackfillPolicy] = None


def campaign_response(c):
    return {
        "id": c.id,
        "name": c.name,
        "status": c.status,
        "pipeline_version": c.pipeline_version,
        "total": len(c.plan),
        "completed": c.cursor,
        "active_run_id": c.active_run_id,
        "run_ids": c.run_ids,
        "error": c.error,
        "created_at": c.created_at,
        "current_partition": c.plan[c.cursor] if c.cursor < len(c.plan) else None,
        "policy": c.policy or default_policy(),
        "wait_reason": c.wait_reason if c.status == "running" else None,
        "waiting_since": c.waiting_since if c.status == "running" else None,
    }


async def prepare_plan(db, pipe, payload):
    if pipe.version != payload.expected_version:
        raise ConflictException("Cấu hình đã thay đổi. Hãy tải lại và xem lại kế hoạch.")
    if (pipe.source_selector or {}).get("mode", "explicit") != "explicit":
        raise ValidationException("Cố định danh sách bảng trước khi lập đợt nạp lại.")
    from app.repositories.pipeline_run_repository import PipelineRunRepository

    if not await PipelineRunRepository(db).has_started_terminal_run(pipe.id):
        raise ConflictException("Cần có lần chạy đã bắt đầu và kết thúc trước khi nạp lại dữ liệu.")
    return backfill_plan(
        await PipelineTableRepository(db).list_by_pipeline(pipe.id), payload.tables
    )


@router.get("/{pipeline_id}/backfills/gaps")
async def backfill_gaps(
    pipeline_id: UUID,
    since: Optional[date] = Query(default=None),
    until: Optional[date] = Query(default=None),
    db: AsyncSession = Depends(get_db),
):
    """Slices each sliced incremental table should hold and does not."""
    from app.api.v1.pipeline_operations import get_pipe
    from app.services.backfill_gaps import default_window, pipeline_gaps

    pipe = await get_pipe(db, pipeline_id)
    now = datetime.now(timezone.utc)
    first, last = default_window(pipe, now)
    tables = await PipelineTableRepository(db).list_by_pipeline(pipe.id)
    try:
        return await pipeline_gaps(db, pipe, tables, since or first, until or last, now)
    except ValueError as exc:
        raise ValidationException(str(exc)) from exc


@router.post("/{pipeline_id}/backfills/preview")
async def preview_backfill(
    pipeline_id: UUID, payload: BackfillRequest, db: AsyncSession = Depends(get_db)
):
    from app.api.v1.pipeline_operations import get_pipe

    pipe = await get_pipe(db, pipeline_id)
    plan = await prepare_plan(db, pipe, payload)
    return {
        "pipeline_version": pipe.version,
        "partitions": plan,
        "total": len(plan),
        "execution": "sequential",
        "effect": "replace_range",
        "policy": payload.policy.model_dump() if payload.policy else default_policy(),
        "message": "Mỗi phần xóa đúng dải ở đích rồi nạp lại từ nguồn. Các phần chạy tuần tự; lỗi sẽ tạm dừng để kiểm tra. Đây là kế hoạch cấu hình, chưa phải ước lượng số dòng hoặc thời gian từ nguồn.",
    }


@router.post("/{pipeline_id}/backfills", status_code=201)
async def create_backfill(
    pipeline_id: UUID,
    payload: BackfillRequest,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(require_roles("admin", "de")),
):
    from app.api.v1.pipeline_operations import get_pipe, log_action

    pipe = await get_pipe(db, pipeline_id, True)
    if pipe.status != "active":
        raise ConflictException("Bật pipeline trước khi bắt đầu nạp lại.")
    plan = await prepare_plan(db, pipe, payload)
    active = await db.scalar(
        select(BatchBackfill.id).where(
            BatchBackfill.pipeline_id == pipe.id,
            BatchBackfill.status.in_(["running", "paused"]),
        )
    )
    if active:
        raise ConflictException(
            "Pipeline đã có đợt nạp lại chưa kết thúc. Hãy tiếp tục hoặc kết thúc đợt hiện tại."
        )
    policy = payload.policy.model_dump() if payload.policy else default_policy()
    campaign = BatchBackfill(
        pipeline_id=pipe.id,
        created_by=user.id,
        name=payload.name,
        plan=plan,
        pipeline_version=pipe.version,
        policy=policy,
    )
    db.add(campaign)
    await db.flush()
    await log_action(
        db, user, pipe, "PIPELINE_BACKFILL_CREATE",
        {"campaign_id": str(campaign.id), "partitions": len(plan), "policy": policy},
    )
    return campaign_response(campaign)


@router.post("/{pipeline_id}/backfills/{campaign_id}/{action}")
async def control_backfill(
    pipeline_id: UUID,
    campaign_id: UUID,
    action: Literal["pause", "resume", "cancel"],
    db: AsyncSession = Depends(get_db),
    user: User = Depends(require_roles("admin", "de")),
):
    from app.api.v1.pipeline_operations import get_pipe, log_action

    pipe = await get_pipe(db, pipeline_id, True)
    campaign = await db.scalar(
        select(BatchBackfill)
        .where(BatchBackfill.id == campaign_id, BatchBackfill.pipeline_id == pipe.id)
        .with_for_update()
    )
    if campaign is None:
        raise NotFoundException("Đợt nạp lại không tồn tại.")
    if campaign.status in {"completed", "canceled"}:
        raise ConflictException("Đợt nạp lại đã kết thúc.")
    active = await db.get(PipelineRun, campaign.active_run_id) if campaign.active_run_id else None
    # The wait reason describes a running campaign only.
    campaign.wait_reason = None
    campaign.waiting_since = None
    if action == "resume":
        if pipe.version != campaign.pipeline_version or pipe.status != "active":
            raise ConflictException(
                "Pipeline đã thay đổi hoặc đang tắt. Hãy kiểm tra cấu hình và lập kế hoạch mới."
            )
        if active and active.status in {"failed", "canceled", "partial_success"}:
            campaign.active_run_id = None
        campaign.status = "running"
        campaign.error = None
    elif action == "pause":
        campaign.status = "paused"
    else:
        campaign.status = "canceled"
        if active and active.status in IN_FLIGHT:
            from app.api.v1.pipelines import _run_svc

            service = _run_svc(db)
            try:
                await service.cancel_run(pipe.id, active.id)
            finally:
                await service.aclose()
    await log_action(
        db, user, pipe, f"PIPELINE_BACKFILL_{action.upper()}", {"campaign_id": str(campaign.id)}
    )
    await db.flush()
    return campaign_response(campaign)
