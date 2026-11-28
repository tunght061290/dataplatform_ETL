"""Resume bounded recovery campaigns from durable business run envelopes.

The transaction owns both the campaign cursor and the next envelope. A tick
replays the same Dagster run key until accepted, including after a crash.
"""

import asyncio
from datetime import datetime, timezone
from uuid import UUID

import structlog

from dagster import DefaultSensorStatus, RunRequest, SensorEvaluationContext, sensor
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.config import settings
from app.models.pipeline import Pipeline
from app.models.pipeline_run import PipelineRun
from app.models.pipeline_operations import BatchBackfill
from app.repositories.pipeline_run_repository import PipelineRunRepository
from app.services.backfill_gate import wait_reason
from orchestration.jobs.pipeline_trigger import pipeline_trigger_job

logger = structlog.get_logger(__name__)


async def advance_campaign(session, campaign_id: UUID):
    pid = await session.scalar(
        select(BatchBackfill.pipeline_id).where(BatchBackfill.id == campaign_id)
    )
    if pid is None:
        return None
    # Same lock order as API actions and run-number allocation.
    pipe = await session.scalar(
        select(Pipeline).where(Pipeline.id == pid).with_for_update()
    )
    campaign = await session.scalar(
        select(BatchBackfill)
        .where(BatchBackfill.id == campaign_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if campaign.status != "running":
        return None
    active = (
        await session.get(PipelineRun, campaign.active_run_id)
        if campaign.active_run_id
        else None
    )
    if active:
        if active.status == "success":
            campaign.cursor += 1
            campaign.active_run_id = None
        elif active.status in {"failed", "canceled", "partial_success"}:
            campaign.status = "paused"
            campaign.error = (
                active.error_message or f"Run #{active.run_number}: {active.status}"
            )
            await session.flush()
            return None
        else:
            return active if active.status == "queued" else None
    if campaign.cursor >= len(campaign.plan):
        campaign.status = "completed"
        await session.flush()
        return None
    if pipe.version != campaign.pipeline_version or pipe.status != "active":
        campaign.status = "paused"
        campaign.error = "Cấu hình đã thay đổi hoặc pipeline đang tắt. Hãy kiểm tra trước khi tiếp tục."
        await session.flush()
        return None
    repo = PipelineRunRepository(session)
    # Never queue a part to wait on the source: hold it back (quiet window,
    # older campaign on the connection, a due schedule, a run on the source)
    # and say why.
    now = datetime.now(timezone.utc)
    reason = await wait_reason(session, campaign, pipe, now)
    if reason:
        if campaign.wait_reason != reason:
            campaign.wait_reason = reason
        if campaign.waiting_since is None:
            campaign.waiting_since = now
        await session.flush()
        return None
    campaign.wait_reason = None
    campaign.waiting_since = None
    part = campaign.plan[campaign.cursor]
    run = await repo.create(
        PipelineRun(
            pipeline_id=pid,
            run_number=await repo.next_run_number(pid),
            status="queued",
            triggered_by="manual",
            triggered_by_user=campaign.created_by,
            run_metadata={
                "source_claimed": False,
                "backfill_campaign_id": str(campaign.id),
                "backfill_partition": campaign.cursor + 1,
                "trigger_request": {
                    "user_id": (
                        str(campaign.created_by) if campaign.created_by else None
                    ),
                    "reason": f"{campaign.name} ({campaign.cursor + 1}/{len(campaign.plan)})",
                    "triggered_by": "manual",
                    "backfill_tables": [
                        {
                            key: part[key]
                            for key in ("table_id", "backfill_from", "backfill_to")
                        }
                    ],
                },
            },
        )
    )
    campaign.active_run_id = run.id
    campaign.run_ids = [*(campaign.run_ids or []), str(run.id)]
    await session.flush()
    return run


async def collect_requests():
    engine = create_async_engine(settings.DATABASE_URL, pool_size=2, max_overflow=0)
    Session = async_sessionmaker(engine, expire_on_commit=False)
    requests = []
    try:
        async with Session() as session:
            ids = (
                await session.scalars(
                    select(BatchBackfill.id)
                    .where(BatchBackfill.status == "running")
                    .order_by(BatchBackfill.updated_at)
                    .limit(50)
                )
            ).all()
        for cid in ids:
            # One campaign that cannot advance (a malformed plan entry, a
            # constraint on its envelope) must not stop every other campaign;
            # it used to raise out of this loop and end the tick for all.
            try:
                async with Session() as session:
                    run = await advance_campaign(session, cid)
                    await session.commit()
            except Exception as exc:  # noqa: BLE001 — logged, retried next tick
                logger.error(
                    "batch_backfill_advance_failed",
                    campaign_id=str(cid),
                    error=str(exc)[:300],
                )
                continue
            if run:
                requests.append(
                    RunRequest(
                        run_key=f"batch-backfill-{run.id}",
                        run_config={
                            "ops": {
                                "dispatch_pipeline_trigger": {
                                    "config": {
                                        "pipeline_id": str(run.pipeline_id),
                                        "pipeline_run_id": str(run.id),
                                        "triggered_by": "manual",
                                        "reason": "Reviewed backfill campaign",
                                    }
                                }
                            }
                        },
                        tags={
                            "pipeline_id": str(run.pipeline_id),
                            "backfill_campaign_id": str(cid),
                        },
                    )
                )
        return requests
    finally:
        await engine.dispose()


@sensor(
    job=pipeline_trigger_job,
    minimum_interval_seconds=30,
    default_status=DefaultSensorStatus.RUNNING,
)
def batch_backfill_sensor(context: SensorEvaluationContext):
    return asyncio.run(collect_requests())
