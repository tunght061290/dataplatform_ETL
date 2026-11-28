"""Dagster job — evaluate alert rules mỗi 1 phút (Sprint E1).

KHÔNG `from __future__ import annotations` — Dagster 1.8 introspects
runtime; stringified `OpExecutionContext` → validator reject.
"""
import asyncio

from dagster import OpExecutionContext, ScheduleDefinition, job, op

from app.core.config import settings


@op
def evaluate_alerts_op(context: OpExecutionContext) -> dict:
    return asyncio.run(_run(context))


async def _run(context: OpExecutionContext) -> dict:
    from app.core.database import AsyncSessionLocal
    from app.modules.monitoring.alert_evaluator import AlertEvaluator

    async with AsyncSessionLocal() as session:
        evaluator = AlertEvaluator(session)
        stats = await evaluator.evaluate_all()
    context.log.info(
        f"Alert eval: total={stats['total']} "
        f"fired={stats['fired']} resolved={stats['resolved']} "
        f"errors={stats['error']}"
    )
    return stats


@job(name="alert_evaluator_job")
def alert_evaluator_job():
    evaluate_alerts_op()


alert_evaluator_schedule = ScheduleDefinition(
    job=alert_evaluator_job,
    cron_schedule="*/1 * * * *",
    execution_timezone=settings.APP_TIMEZONE,
    name="alert_evaluator_schedule",
)
