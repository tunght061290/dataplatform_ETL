"""Periodic alert rule evaluator.

State machine:
- ok       → pending  khi điều kiện trigger lần đầu (lưu pending_since)
- pending  → firing   khi đã trigger liên tục ≥ duration_seconds kể từ pending_since
- firing   → ok       khi điều kiện hết → resolve open incident
- pending  → ok       khi rớt khỏi trigger trước khi đạt duration
"""
from __future__ import annotations

from datetime import datetime, timezone
import re
from typing import Any

import structlog
from sqlalchemy import and_, case, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.modules.monitoring.models import AlertIncident, AlertRule
from app.modules.monitoring.constants import DATABASE_ALERT_TYPES
from app.modules.monitoring.notification_stub import (
    dispatch_alert,
    dispatch_alert_resolved,
)
from app.modules.monitoring.prom_client import PromError, get_prom_client

logger = structlog.get_logger(__name__)

_PROMQL_RANGE_RE = re.compile(r"\[(\d+)([smhd])\]")
_RANGE_MULTIPLIER = {"s": 1, "m": 60, "h": 3600, "d": 86400}


def _compare(actual: float, op: str, threshold: float) -> bool:
    return {
        ">": actual > threshold,
        "<": actual < threshold,
        ">=": actual >= threshold,
        "<=": actual <= threshold,
        "==": actual == threshold,
        "!=": actual != threshold,
    }.get(op, False)


def _evaluation_window_seconds(rule: AlertRule) -> int:
    """Keep DB-backed presets aligned with the range written in PromQL."""
    match = _PROMQL_RANGE_RE.search(rule.promql_query or "")
    if match:
        return int(match.group(1)) * _RANGE_MULTIPLIER[match.group(2)]
    return max(int(rule.evaluation_interval or 60), 60)


class AlertEvaluator:
    def __init__(self, session: AsyncSession, prom_client: Any | None = None):
        self.session = session
        self.prom = prom_client or get_prom_client()

    async def evaluate_all(self) -> dict[str, int]:
        result = await self.session.execute(
            select(AlertRule).where(AlertRule.enabled.is_(True))
        )
        rules = list(result.scalars().all())

        stats = {"total": len(rules), "fired": 0, "resolved": 0, "error": 0}
        for rule in rules:
            try:
                action = await self._evaluate_rule(rule)
                if action == "fired":
                    stats["fired"] += 1
                elif action == "resolved":
                    stats["resolved"] += 1
            except Exception as exc:
                logger.error("alert_eval_error", rule=rule.name, error=str(exc))
                stats["error"] += 1

        await self.session.commit()
        return stats

    async def _evaluate_rule(self, rule: AlertRule) -> str:
        now = datetime.now(timezone.utc)
        rule.last_evaluated_at = now

        if rule.alert_type in DATABASE_ALERT_TYPES:
            results = await self._query_database(rule, now)
        else:
            try:
                results = await self.prom.query(rule.promql_query)
            except PromError as exc:
                logger.warning(
                    "prom_query_failed", rule=rule.name, error=str(exc)
                )
                return "unchanged"

        if not results:
            if rule.alert_type == "no_data":
                return await self._handle_trigger(rule, 0.0, {}, now)
            return await self._handle_ok(rule, now)

        actual = results[0]["value"]
        labels = results[0]["labels"]
        triggered = (
            actual <= 0
            if rule.alert_type == "no_data"
            else _compare(actual, rule.comparison_op, float(rule.threshold))
        )

        if triggered:
            return await self._handle_trigger(rule, actual, labels, now)
        return await self._handle_ok(rule, now)

    async def _query_database(
        self, rule: AlertRule, now: datetime
    ) -> list[dict[str, Any]]:
        """Evaluate platform-owned alert types without Prometheus.

        The company stack does not require Prometheus for application alerts.
        Infrastructure/custom PromQL rules still use Prometheus, while run and
        DQ alerts read their authoritative Postgres records directly.
        """
        from datetime import timedelta

        from app.models.pipeline_run import PipelineRun

        cutoff = now - timedelta(seconds=_evaluation_window_seconds(rule))
        labels = {"source": "postgres"}
        scope = rule.scope or {}

        if rule.alert_type == "dq_drop":
            # Data quality rules are not part of the batch platform.
            return []

        run_timestamp = func.coalesce(
            PipelineRun.started_at, PipelineRun.created_at
        )
        conditions = [run_timestamp >= cutoff]
        if scope.get("pipeline_id"):
            conditions.append(PipelineRun.pipeline_id == scope["pipeline_id"])

        if rule.alert_type == "job_failed":
            value = (
                await self.session.execute(
                    select(func.count(PipelineRun.id)).where(
                        *conditions, PipelineRun.status == "failed"
                    )
                )
            ).scalar_one()
        elif rule.alert_type == "no_data":
            value = (
                await self.session.execute(
                    select(func.count(PipelineRun.id)).where(*conditions)
                )
            ).scalar_one()
        else:
            # Include a long-running job even if it started before the lookback
            # window. Prefer persisted duration; otherwise derive it from
            # started/finished timestamps.
            effective_duration = func.coalesce(
                PipelineRun.duration_seconds,
                func.extract(
                    "epoch",
                    func.coalesce(PipelineRun.finished_at, now)
                    - PipelineRun.started_at,
                ),
            )
            duration_conditions = list(conditions)
            duration_conditions[0] = or_(
                run_timestamp >= cutoff,
                PipelineRun.status == "running",
            )
            value = (
                await self.session.execute(
                    select(func.max(effective_duration)).where(
                        *duration_conditions
                    )
                )
            ).scalar_one_or_none()
            if value is None:
                return []

        return [{"value": float(value), "labels": labels}]

    async def _handle_trigger(
        self,
        rule: AlertRule,
        value: float,
        labels: dict,
        now: datetime,
    ) -> str:
        if rule.current_state == "ok" or rule.current_state == "resolved":
            rule.current_state = "pending"
            rule.pending_since = now
            return "unchanged"

        if rule.current_state == "pending":
            elapsed = 0.0
            if rule.pending_since is not None:
                elapsed = (now - rule.pending_since).total_seconds()
            if elapsed >= float(rule.duration_seconds or 0):
                rule.current_state = "firing"
                rule.last_triggered_at = now

                incident = AlertIncident(
                    rule_id=rule.id,
                    triggered_at=now,
                    trigger_value=value,
                    trigger_labels=labels,
                    severity_snapshot=rule.severity,
                    message=self._format_message(rule, value),
                )
                self.session.add(incident)
                await self.session.flush()

                try:
                    await dispatch_alert(rule, incident, self.session)
                    incident.notification_sent = True
                    incident.notification_channels_dispatched = list(
                        rule.channels or []
                    )
                except Exception as exc:
                    logger.warning(
                        "alert_dispatch_failed",
                        rule=rule.name,
                        error=str(exc),
                    )

                logger.info("alert_fired", rule=rule.name, value=value)
                # [Module8 P0-3 / 2026-05-19] NHNN TT09 audit trail for
                # state→firing transition. Same session as evaluator's;
                # outer `evaluate_all` will commit. Never raises.
                await self._emit_audit(
                    "ALERT_FIRED",
                    rule,
                    incident_id=str(incident.id),
                    metadata={"value": value, "threshold": float(rule.threshold)},
                )
                return "fired"
            return "unchanged"

        # firing → vẫn firing, không tạo incident mới
        return "unchanged"

    async def _handle_ok(self, rule: AlertRule, now: datetime) -> str:
        if rule.current_state == "firing":
            row = await self.session.execute(
                select(AlertIncident)
                .where(
                    and_(
                        AlertIncident.rule_id == rule.id,
                        AlertIncident.resolved_at.is_(None),
                    )
                )
                .order_by(AlertIncident.triggered_at.desc())
                .limit(1)
            )
            incident = row.scalar_one_or_none()
            if incident:
                incident.resolved_at = now
                try:
                    await dispatch_alert_resolved(rule, incident, self.session)
                except Exception as exc:
                    logger.warning(
                        "alert_resolved_dispatch_failed",
                        rule=rule.name,
                        error=str(exc),
                    )
            rule.current_state = "ok"
            rule.pending_since = None
            # [Module8 P0-3 / 2026-05-19] NHNN TT09 audit trail for
            # state→resolved transition. Never raises.
            await self._emit_audit(
                "ALERT_RESOLVED",
                rule,
                incident_id=str(incident.id) if incident else None,
            )
            return "resolved"

        if rule.current_state == "pending":
            rule.current_state = "ok"
            rule.pending_since = None
            return "unchanged"

        return "unchanged"

    async def _emit_audit(
        self,
        event_type: str,
        rule: AlertRule,
        *,
        incident_id: str | None = None,
        metadata: dict | None = None,
    ) -> None:
        """Best-effort audit emit — never raises into evaluator main loop."""
        try:
            from app.modules.audit.schemas import CreateAuditLog
            from app.modules.audit.service import AuditService

            svc = AuditService(self.session)
            await svc.log(
                CreateAuditLog(
                    event_type=event_type,
                    status="success",
                    resource_type="alert_rule",
                    resource_id=str(rule.id),
                    resource_name=rule.name,
                    message=(
                        f"Alert '{rule.display_name or rule.name}' kích hoạt"
                        if event_type == "ALERT_FIRED"
                        else f"Alert '{rule.display_name or rule.name}' đã giải quyết"
                    ),
                    metadata={
                        "incident_id": incident_id,
                        **(metadata or {}),
                    },
                )
            )
        except Exception:  # noqa: BLE001
            logger.warning(
                "alert_evaluator_audit_emit_failed",
                event_type=event_type,
                rule=rule.name,
            )

    def _format_message(self, rule: AlertRule, value: float) -> str:
        return (
            f"Cảnh báo '{rule.display_name or rule.name}': "
            f"giá trị {value:.4g} {rule.comparison_op} "
            f"ngưỡng {float(rule.threshold):.4g}"
        )
