"""Alert → Notification bridge.

Sprint F1 replaces the E1 stub: emits an `ALERT_FIRING` / `ALERT_RESOLVED`
NotificationEvent through `NotificationService.dispatch`.

The function name `dispatch_alert` is preserved for API compatibility with the
existing alert_evaluator hook.
"""
from __future__ import annotations

import structlog
from sqlalchemy.ext.asyncio import AsyncSession

from app.modules.monitoring.models import AlertIncident, AlertRule
from app.modules.notifications.schemas import NotificationEvent
from app.modules.notifications.service import NotificationService

logger = structlog.get_logger(__name__)


_SEV_MAP = {
    "info": "info",
    "warning": "warning",
    "error": "error",
    "critical": "critical",
}


async def dispatch_alert(
    rule: AlertRule, incident: AlertIncident, session: AsyncSession | None = None
) -> None:
    """Emit ALERT_FIRING notification. Safe — does not raise."""
    if session is None:
        logger.warning(
            "alert_dispatch.no_session", rule=rule.name,
            reason="caller did not pass session — falling back to log only",
        )
        return

    severity = _SEV_MAP.get(rule.severity, "warning")
    event = NotificationEvent(
        event_type="ALERT_FIRING",
        severity=severity,  # type: ignore[arg-type]
        resource_type="alert_rule",
        resource_id=str(rule.id),
        resource_name=rule.display_name or rule.name,
        owner_user_id=rule.updated_by,
        title=f"🔥 Alert: {rule.display_name or rule.name}",
        body=incident.message,
        action_url="/monitoring?tab=alerts",
        event_metadata={
            "rule_id": str(rule.id),
            "incident_id": str(incident.id),
            "trigger_value": float(incident.trigger_value)
            if incident.trigger_value is not None
            else None,
            "labels": incident.trigger_labels,
        },
    )
    try:
        svc = NotificationService(session)
        await svc.dispatch(event)
    except Exception as exc:
        logger.warning(
            "alert_dispatch.failed", rule=rule.name, error=str(exc)
        )


async def dispatch_alert_resolved(
    rule: AlertRule, incident: AlertIncident, session: AsyncSession
) -> None:
    """Emit ALERT_RESOLVED notification."""
    event = NotificationEvent(
        event_type="ALERT_RESOLVED",
        severity="info",
        resource_type="alert_rule",
        resource_id=str(rule.id),
        resource_name=rule.display_name or rule.name,
        owner_user_id=rule.updated_by,
        title=f"✅ Resolved: {rule.display_name or rule.name}",
        body=f"Cảnh báo đã được giải quyết.",
        action_url="/monitoring?tab=alerts",
        event_metadata={
            "rule_id": str(rule.id),
            "incident_id": str(incident.id),
        },
    )
    try:
        svc = NotificationService(session)
        await svc.dispatch(event)
    except Exception as exc:
        logger.warning(
            "alert_resolved_dispatch.failed", rule=rule.name, error=str(exc)
        )
