"""MonitoringService — alert rules CRUD + PromQL proxy + dashboards."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID
from zoneinfo import ZoneInfo

import structlog
from sqlalchemy import case, func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.core.config import settings
from app.core.exceptions import AppException
from app.modules.monitoring.models import AlertIncident, AlertRule
from app.modules.monitoring.constants import DATABASE_ALERT_TYPES
from app.modules.monitoring.prom_client import PromError, get_prom_client

logger = structlog.get_logger(__name__)


def _calendar_day_cutoff_utc(days_back: int = 1) -> datetime:
    """Start of (today - days_back) in APP_TIMEZONE, converted to UTC.

    [Module8 P0-4 / 2026-05-19] Standardize all monitoring time windows to
    calendar-day in Asia/Ho_Chi_Minh tz, matching Module 2 dashboard. VN
    UTC+7: midnight UTC = 7am VN — using rolling 24h UTC would skip the
    first 7h of "today" data from the user's perspective.
    """
    tz = ZoneInfo(settings.APP_TIMEZONE)
    now_local = datetime.now(tz)
    start_local = (now_local - timedelta(days=days_back)).replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    return start_local.astimezone(timezone.utc)


class AlertRuleNotFound(AppException):
    status_code = 404


class AlertRuleConflict(AppException):
    status_code = 409


class MonitoringService:
    def __init__(self, session: AsyncSession):
        self.session = session
        self.prom = get_prom_client()

    # ── Alert Rules CRUD ───────────────────────────────────────────────

    async def create_rule(
        self, data: dict[str, Any], user_id: UUID | None
    ) -> AlertRule:
        existing = await self.session.execute(
            select(AlertRule).where(AlertRule.name == data["name"])
        )
        if existing.scalar_one_or_none():
            raise AlertRuleConflict(f"Rule '{data['name']}' đã tồn tại")

        rule = AlertRule(
            **data,
            created_by=user_id,
            updated_by=user_id,
        )
        self.session.add(rule)
        await self.session.flush()

        # Only infrastructure/custom rules depend on Prometheus. Operational
        # alert types are evaluated from Postgres by AlertEvaluator.
        if rule.alert_type not in DATABASE_ALERT_TYPES:
            try:
                await self.prom.query(rule.promql_query)
            except PromError as exc:
                logger.warning(
                    "promql_validation_failed",
                    rule=rule.name,
                    error=str(exc),
                )

        await self.session.commit()
        await self.session.refresh(rule)
        return rule

    async def list_rules(
        self, enabled: bool | None = None
    ) -> list[AlertRule]:
        q = select(AlertRule).order_by(AlertRule.created_at.desc())
        if enabled is not None:
            q = q.where(AlertRule.enabled.is_(enabled))
        return list((await self.session.execute(q)).scalars().all())

    async def get_rule(self, rule_id: UUID) -> AlertRule:
        rule = await self.session.get(AlertRule, rule_id)
        if not rule:
            raise AlertRuleNotFound(f"Rule {rule_id} không tồn tại")
        return rule

    async def update_rule(
        self, rule_id: UUID, data: dict[str, Any], user_id: UUID | None
    ) -> AlertRule:
        rule = await self.get_rule(rule_id)
        # [Module8 P0-3 / 2026-05-19] Capture enabled transition so we can
        # emit ALERT_RULE_ENABLE / DISABLE distinct from generic UPDATE.
        # Middleware can only see HTTP method+path; granular toggle audit
        # requires field-level diff at service layer.
        prev_enabled = bool(rule.enabled)
        for k, v in data.items():
            if v is not None:
                setattr(rule, k, v)
        rule.updated_by = user_id
        await self.session.commit()
        await self.session.refresh(rule)

        new_enabled = bool(rule.enabled)
        if "enabled" in data and prev_enabled != new_enabled:
            await self._log_audit_event(
                "ALERT_RULE_ENABLE" if new_enabled else "ALERT_RULE_DISABLE",
                user_id=user_id,
                resource_id=str(rule.id),
                resource_name=rule.name,
                message=(
                    f"Bật alert rule '{rule.name}'"
                    if new_enabled
                    else f"Tắt alert rule '{rule.name}'"
                ),
            )
        return rule

    async def _log_audit_event(
        self,
        event_type: str,
        *,
        user_id: UUID | None,
        resource_id: str | None = None,
        resource_name: str | None = None,
        message: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        """Best-effort audit log emission — never raises to caller.

        [Module8 P0-3 / 2026-05-19] Used for events that middleware can't
        capture (enable/disable distinction, background-task fired/resolved).
        """
        try:
            from app.modules.audit.schemas import CreateAuditLog
            from app.modules.audit.service import AuditService

            svc = AuditService(self.session)
            await svc.log(
                CreateAuditLog(
                    event_type=event_type,
                    status="success",
                    user_id=user_id,
                    resource_type="alert_rule",
                    resource_id=resource_id,
                    resource_name=resource_name,
                    message=message,
                    metadata=metadata,
                )
            )
            await self.session.commit()
        except Exception:  # noqa: BLE001
            logger.warning(
                "alert_audit_emit_failed",
                event_type=event_type,
                resource_id=resource_id,
            )

    async def delete_rule(self, rule_id: UUID) -> None:
        rule = await self.get_rule(rule_id)
        await self.session.delete(rule)
        await self.session.commit()

    # ── Incidents ──────────────────────────────────────────────────────

    async def list_incidents(
        self,
        rule_id: UUID | None = None,
        unresolved_only: bool = False,
        limit: int = 50,
    ) -> list[AlertIncident]:
        # [Module8 P1-1 / 2026-05-19] Eager-load rule to avoid 1+N when
        # serialization accesses incident.rule.name. limit=500 → 501 queries
        # collapses to 1 with selectinload.
        q = (
            select(AlertIncident)
            .options(selectinload(AlertIncident.rule))
            .order_by(
                case({"critical": 0, "error": 1, "warning": 2, "info": 3},
                     value=AlertIncident.severity_snapshot, else_=4),
                AlertIncident.triggered_at.desc(), AlertIncident.id.desc(),
            )
            .limit(limit)
        )
        if rule_id:
            q = q.where(AlertIncident.rule_id == rule_id)
        if unresolved_only:
            q = q.where(AlertIncident.resolved_at.is_(None))
        return list((await self.session.execute(q)).scalars().all())

    async def acknowledge_incident(
        self, incident_id: UUID, user_id: UUID | None
    ) -> AlertIncident:
        inc = await self.session.get(AlertIncident, incident_id)
        if not inc:
            raise AlertRuleNotFound(f"Incident {incident_id} không tồn tại")
        inc.acknowledged_by = user_id
        inc.acknowledged_at = datetime.now(timezone.utc)
        await self.session.commit()
        await self.session.refresh(inc)
        return inc

    # ── PromQL proxy ───────────────────────────────────────────────────

    async def query_instant(self, promql: str) -> list[dict[str, Any]]:
        return await self.prom.query(promql)

    async def query_range(
        self,
        promql: str,
        start_minutes_ago: int = 60,
        step_seconds: int = 60,
    ) -> list[dict[str, Any]]:
        end = datetime.now(timezone.utc)
        start = end - timedelta(minutes=start_minutes_ago)
        return await self.prom.query_range(promql, start, end, step_seconds)

    async def get_targets_health(self) -> list[dict[str, Any]]:
        return await self.prom.get_targets()

    # ── Dashboard queries ──────────────────────────────────────────────

    async def get_overview_kpis(self) -> dict[str, float | None]:
        from app.models.pipeline import Pipeline
        from app.models.pipeline_run import PipelineRun

        # [Module8 P0-4 / 2026-05-19] Calendar-day in Asia/Ho_Chi_Minh (was
        # rolling 24h UTC). Aligns with Module 2 dashboard + timeline endpoint;
        # see DECISIONS.md 2026-05-19 monitoring time-window entry.
        cutoff = _calendar_day_cutoff_utc(days_back=0)

        active = await self.session.scalar(
            select(func.count()).select_from(Pipeline).where(
                Pipeline.status == "active"
            )
        )
        success_24h = await self.session.scalar(
            select(func.count()).select_from(PipelineRun).where(
                PipelineRun.started_at >= cutoff,
                PipelineRun.status == "success",
            )
        )
        failed_24h = await self.session.scalar(
            select(func.count()).select_from(PipelineRun).where(
                PipelineRun.started_at >= cutoff,
                PipelineRun.status == "failed",
            )
        )
        rows_24h = await self.session.scalar(
            select(func.coalesce(func.sum(PipelineRun.rows_written), 0))
            .where(PipelineRun.started_at >= cutoff)
        )

        return {
            "active_pipelines": float(active or 0),
            "pipelines_success_24h": float(success_24h or 0),
            "pipelines_failed_24h": float(failed_24h or 0),
            "rows_synced_24h": float(rows_24h or 0),
        }

    async def get_overview_today(self) -> dict[str, int]:
        """Dashboard home KPIs — calendar-day (APP_TIMEZONE), not 24h rolling.

        P0-1 fix (2026-05-19): Dashboard's Δ vs yesterday compares timeline
        last-2-days (calendar), so KPI must also be calendar-day. Splits
        active pipelines by type (P1-8) — CDC = always active, batch =
        opt-in — so combined snapshot mis-represents ops state.
        """
        # Unknown is not zero. The API error boundary exposes unavailable
        # telemetry instead of fabricating a healthy empty workspace.
        return await self._overview_today_inner()

    async def _overview_today_inner(self) -> dict[str, int]:
        from app.models.pipeline import Pipeline
        from app.models.pipeline_run import PipelineRun

        tz = ZoneInfo(settings.APP_TIMEZONE)
        start_local = datetime.now(tz).replace(
            hour=0, minute=0, second=0, microsecond=0
        )
        start_today = start_local.astimezone(timezone.utc)

        active_batch = await self.session.scalar(
            select(func.count()).select_from(Pipeline).where(
                Pipeline.status == "active",
                Pipeline.pipeline_type == "batch",
            )
        )
        active_cdc = await self.session.scalar(
            select(func.count()).select_from(Pipeline).where(
                Pipeline.status == "active",
                Pipeline.pipeline_type == "cdc",
            )
        )
        success_today = await self.session.scalar(
            select(func.count()).select_from(PipelineRun).where(
                PipelineRun.started_at >= start_today,
                PipelineRun.status == "success",
            )
        )
        failed_today = await self.session.scalar(
            select(func.count()).select_from(PipelineRun).where(
                PipelineRun.started_at >= start_today,
                PipelineRun.status == "failed",
            )
        )
        return {
            "active_batch": int(active_batch or 0),
            "active_cdc": int(active_cdc or 0),
            "pipelines_success_today": int(success_today or 0),
            "pipelines_failed_today": int(failed_today or 0),
        }

    async def get_recent_runs(
        self, limit: int = 5, status: str | None = None,
        distinct_pipelines: bool = False,
    ) -> list[dict[str, Any]]:
        """Top-N runs ordered by started_at desc, joined with pipeline name.

        P1-2 fix (2026-05-19): Dashboard previously took page 1 of pipelines
        and sorted client-side by latest_run_started_at — pipelines beyond
        page size never surfaced. This endpoint scans runs directly so any
        pipeline that ran recently shows up regardless of tenant size.

        [UI AUDIT 2026-06-11] `distinct_pipelines=True`: collapse to the LATEST
        run per pipeline (DISTINCT ON). Dùng cho panel "Cần chú ý" — trước đây
        1 pipeline fail N lần chiếm hết N slot, operator tưởng N vấn đề; giờ mỗi
        pipeline kẹt chỉ hiện 1 dòng (lần fail mới nhất). PG-only query (metadata
        DB), DISTINCT ON an toàn.
        """
        from app.models.pipeline import Pipeline
        from app.models.pipeline_run import PipelineRun

        # 2026-05-20: COALESCE(started_at, created_at) for ORDER BY — runs
        # failing pre-launch never get started_at set, and PG sorts NULLs
        # FIRST on DESC by default, floating those rows to the top of the
        # dashboard. Fall back to created_at so they sort by their actual
        # event time.
        _ts = func.coalesce(PipelineRun.started_at, PipelineRun.created_at)
        if distinct_pipelines:
            # DISTINCT ON (pipeline_id) → latest run per pipeline, then global
            # desc + limit. Two-stage vì DISTINCT ON cần order theo pipeline_id
            # trước, nhưng panel cần order theo thời gian.
            inner = (
                select(
                    PipelineRun.id.label("run_id"),
                    PipelineRun.pipeline_id.label("pipeline_id"),
                    Pipeline.name.label("pipeline_name"),
                    PipelineRun.status.label("status"),
                    PipelineRun.started_at.label("started_at"),
                    _ts.label("_ts"),
                )
                .join(Pipeline, Pipeline.id == PipelineRun.pipeline_id)
                .distinct(PipelineRun.pipeline_id)
                .order_by(PipelineRun.pipeline_id, _ts.desc())
            )
            sub = inner.subquery()
            stmt = select(sub).order_by(sub.c._ts.desc()).limit(limit)
            if status:
                # Filter AFTER the collapse so this answers "pipelines whose
                # latest run has this status", not "the latest run that ever
                # had it". Filtering first kept a pipeline in the attention
                # panel long after someone re-ran it successfully.
                stmt = (
                    select(sub)
                    .where(sub.c.status == status)
                    .order_by(sub.c._ts.desc())
                    .limit(limit)
                )
            rows = (await self.session.execute(stmt)).all()
            return [
                {
                    "run_id": r.run_id,
                    "pipeline_id": r.pipeline_id,
                    "pipeline_name": r.pipeline_name,
                    "status": r.status,
                    "started_at": r.started_at,
                }
                for r in rows
            ]

        stmt = (
            select(
                PipelineRun.id.label("run_id"),
                PipelineRun.pipeline_id,
                Pipeline.name.label("pipeline_name"),
                PipelineRun.status,
                PipelineRun.started_at,
            )
            .join(Pipeline, Pipeline.id == PipelineRun.pipeline_id)
            .order_by(_ts.desc())
            .limit(limit)
        )
        if status:
            stmt = stmt.where(PipelineRun.status == status)
        rows = (await self.session.execute(stmt)).all()
        return [
            {
                "run_id": r.run_id,
                "pipeline_id": r.pipeline_id,
                "pipeline_name": r.pipeline_name,
                "status": r.status,
                "started_at": r.started_at,
            }
            for r in rows
        ]

    async def get_failing_tables(
        self, limit: int = 8, days_back: int | None = None
    ) -> list[dict[str, Any]]:
        """Tables that failed to load, each named with the pipeline it belongs to.

        The dashboard could previously only say "3 pipelines failed today" —
        finding *which table* meant opening each pipeline in turn. Databricks
        Workflows and Airflow both surface the failing task inline for exactly
        this reason: the pipeline name alone is not actionable.

        Reports tables that are broken *now*, not tables that broke at some
        point today: the window picks the latest attempt per (pipeline, table)
        and keeps it only if that attempt failed. Filtering by status first
        would keep showing a table someone already re-ran successfully, which
        turns the panel into a list of work already done.
        """
        from app.models.pipeline import Pipeline
        from app.models.pipeline_run import PipelineRun
        from app.models.pipeline_table import PipelineTableRun

        ts = func.coalesce(PipelineTableRun.finished_at, PipelineTableRun.started_at, PipelineTableRun.created_at)

        inner = (
            select(
                PipelineTableRun.run_id.label("run_id"),
                PipelineRun.pipeline_id.label("pipeline_id"),
                Pipeline.name.label("pipeline_name"),
                PipelineTableRun.source_schema.label("source_schema"),
                PipelineTableRun.source_table.label("source_table"),
                PipelineTableRun.sink_table.label("sink_table"),
                PipelineTableRun.ordinal.label("ordinal"),
                PipelineTableRun.error_message.label("error_message"),
                PipelineTableRun.rows_written.label("rows_written"),
                PipelineTableRun.status.label("status"),
                ts.label("failed_at"),
            )
            .join(PipelineRun, PipelineRun.id == PipelineTableRun.run_id)
            .join(Pipeline, Pipeline.id == PipelineRun.pipeline_id)
            .distinct(
                PipelineRun.pipeline_id,
                PipelineTableRun.source_schema,
                PipelineTableRun.source_table,
            )
            .order_by(
                PipelineRun.pipeline_id,
                PipelineTableRun.source_schema,
                PipelineTableRun.source_table,
                PipelineRun.created_at.desc(),
                PipelineRun.run_number.desc(),
                PipelineTableRun.created_at.desc(),
                PipelineTableRun.id.desc(),
            )
        )
        # A requested historical window filters the already-resolved latest
        # state. Default current-state queries do not lose failures at midnight.
        sub = inner.subquery()
        # The status filter lands *after* the collapse, so a table whose most
        # recent attempt succeeded drops out entirely.
        stmt = (
            select(sub)
            .where(sub.c.status == "failed")
            .order_by(sub.c.failed_at.desc().nullslast())
            .limit(limit)
        )
        if days_back is not None:
            stmt = stmt.where(sub.c.failed_at >= _calendar_day_cutoff_utc(days_back))
        rows = (await self.session.execute(stmt)).all()
        return [
            {
                "run_id": r.run_id,
                "pipeline_id": r.pipeline_id,
                "pipeline_name": r.pipeline_name,
                "source_schema": r.source_schema,
                "source_table": r.source_table,
                "sink_table": r.sink_table,
                "ordinal": r.ordinal,
                # The full stack trace belongs on the run detail page; the
                # dashboard needs only enough to tell two failures apart.
                "error_message": (r.error_message or "")[:280] or None,
                "rows_written": r.rows_written,
                "failed_at": r.failed_at,
            }
            for r in rows
        ]

    async def get_pipeline_timeline(
        self, pipeline_id: UUID, days: int = 30
    ) -> dict[str, list]:
        end = datetime.now(timezone.utc)
        start = end - timedelta(days=days)
        try:
            success = await self.prom.query_range(
                f'increase(dataplatform_pipeline_runs_total'
                f'{{pipeline_id="{pipeline_id}",status="success"}}[1h])',
                start,
                end,
                step_seconds=3600,
            )
            failed = await self.prom.query_range(
                f'increase(dataplatform_pipeline_runs_total'
                f'{{pipeline_id="{pipeline_id}",status="failed"}}[1h])',
                start,
                end,
                step_seconds=3600,
            )
        except PromError as exc:
            logger.warning("pipeline_timeline_failed", error=str(exc))
            return {"success": [], "failed": []}

        return {
            "success": [
                {
                    "labels": s["labels"],
                    "points": [
                        {"timestamp": t, "value": v} for t, v in s["values"]
                    ],
                }
                for s in success
            ],
            "failed": [
                {
                    "labels": s["labels"],
                    "points": [
                        {"timestamp": t, "value": v} for t, v in s["values"]
                    ],
                }
                for s in failed
            ],
        }
