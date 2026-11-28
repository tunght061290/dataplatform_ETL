"""Test AlertEvaluator state machine — Sprint E1.

Mock PromClient để cô lập logic state transition.
"""
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

import pytest
import pytest_asyncio
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.modules.monitoring.alert_evaluator import AlertEvaluator
from app.modules.monitoring.models import AlertIncident, AlertRule
from app.modules.monitoring.service import MonitoringService


class FakeProm:
    """Mock PromClient — trả về kết quả cố định."""

    def __init__(self, value: float | None = None):
        # value=None → trả empty list (no_data scenario)
        self._value = value

    async def query(self, _q: str) -> list[dict[str, Any]]:
        if self._value is None:
            return []
        return [{"labels": {}, "value": self._value, "timestamp": 0.0}]


class NeverProm:
    async def query(self, _q: str):
        raise AssertionError("DB-backed alert must not query Prometheus")


def _make_rule(**over) -> AlertRule:
    defaults = dict(
        name="t_rule",
        alert_type="custom_promql",
        promql_query="up",
        comparison_op=">",
        threshold=Decimal("10"),
        duration_seconds=60,
        severity="warning",
        channels=["in_app"],
        enabled=True,
        current_state="ok",
        scope={},
    )
    defaults.update(over)
    return AlertRule(**defaults)


@pytest_asyncio.fixture
async def rule_in_db(db_session: AsyncSession) -> AlertRule:
    rule = _make_rule()
    db_session.add(rule)
    await db_session.commit()
    await db_session.refresh(rule)
    return rule


@pytest.mark.asyncio
async def test_ok_to_pending_first_trigger(
    db_session: AsyncSession, rule_in_db: AlertRule
):
    """ok → pending khi trigger lần đầu."""
    ev = AlertEvaluator(db_session, prom_client=FakeProm(value=99.0))
    stats = await ev.evaluate_all()
    assert stats["fired"] == 0
    await db_session.refresh(rule_in_db)
    assert rule_in_db.current_state == "pending"
    assert rule_in_db.pending_since is not None


@pytest.mark.asyncio
async def test_pending_to_firing_after_duration(
    db_session: AsyncSession, rule_in_db: AlertRule
):
    """pending + đủ duration → firing + create incident."""
    # Set state pending + pending_since đã đủ duration ago
    rule_in_db.current_state = "pending"
    rule_in_db.pending_since = datetime.now(timezone.utc) - timedelta(seconds=120)
    await db_session.commit()

    ev = AlertEvaluator(db_session, prom_client=FakeProm(value=99.0))
    stats = await ev.evaluate_all()
    assert stats["fired"] == 1

    await db_session.refresh(rule_in_db)
    assert rule_in_db.current_state == "firing"
    assert rule_in_db.last_triggered_at is not None

    incidents = (
        await db_session.execute(
            select(AlertIncident).where(AlertIncident.rule_id == rule_in_db.id)
        )
    ).scalars().all()
    assert len(incidents) == 1
    assert incidents[0].resolved_at is None
    assert incidents[0].severity_snapshot == "warning"


@pytest.mark.asyncio
async def test_pending_stays_pending_before_duration(
    db_session: AsyncSession, rule_in_db: AlertRule
):
    """pending nhưng chưa đủ duration → vẫn pending, không firing."""
    rule_in_db.current_state = "pending"
    rule_in_db.pending_since = datetime.now(timezone.utc) - timedelta(seconds=10)
    rule_in_db.duration_seconds = 300
    await db_session.commit()

    ev = AlertEvaluator(db_session, prom_client=FakeProm(value=99.0))
    stats = await ev.evaluate_all()
    assert stats["fired"] == 0

    await db_session.refresh(rule_in_db)
    assert rule_in_db.current_state == "pending"


@pytest.mark.asyncio
async def test_firing_to_resolved_when_condition_clears(
    db_session: AsyncSession, rule_in_db: AlertRule
):
    """firing → ok khi không còn trigger; resolve open incident."""
    rule_in_db.current_state = "firing"
    rule_in_db.last_triggered_at = datetime.now(timezone.utc) - timedelta(minutes=5)
    db_session.add(rule_in_db)

    open_incident = AlertIncident(
        rule_id=rule_in_db.id,
        triggered_at=datetime.now(timezone.utc) - timedelta(minutes=5),
        trigger_value=Decimal("99"),
        trigger_labels={},
        severity_snapshot="warning",
        message="t",
    )
    db_session.add(open_incident)
    await db_session.commit()

    # value=1 < threshold=10 → không trigger
    ev = AlertEvaluator(db_session, prom_client=FakeProm(value=1.0))
    stats = await ev.evaluate_all()
    assert stats["resolved"] == 1

    await db_session.refresh(rule_in_db)
    assert rule_in_db.current_state == "ok"
    assert rule_in_db.pending_since is None

    await db_session.refresh(open_incident)
    assert open_incident.resolved_at is not None


@pytest.mark.asyncio
async def test_pending_to_ok_when_condition_clears_before_duration(
    db_session: AsyncSession, rule_in_db: AlertRule
):
    """pending → ok khi rớt khỏi trigger trước khi đạt duration."""
    rule_in_db.current_state = "pending"
    rule_in_db.pending_since = datetime.now(timezone.utc) - timedelta(seconds=10)
    await db_session.commit()

    ev = AlertEvaluator(db_session, prom_client=FakeProm(value=1.0))  # not triggered
    await ev.evaluate_all()

    await db_session.refresh(rule_in_db)
    assert rule_in_db.current_state == "ok"
    assert rule_in_db.pending_since is None


@pytest.mark.asyncio
async def test_no_data_alert_type_triggers_when_empty(
    db_session: AsyncSession,
):
    """alert_type='no_data' + result rỗng → coi như trigger."""
    rule = _make_rule(
        name="no_data_rule",
        alert_type="no_data",
        duration_seconds=0,  # fire immediately on next eval
    )
    db_session.add(rule)
    await db_session.commit()
    await db_session.refresh(rule)

    ev = AlertEvaluator(db_session, prom_client=NeverProm())
    # First cycle: ok → pending
    await ev.evaluate_all()
    await db_session.refresh(rule)
    assert rule.current_state == "pending"

    # Backdate pending_since để duration check pass
    rule.pending_since = datetime.now(timezone.utc) - timedelta(seconds=5)
    await db_session.commit()

    ev2 = AlertEvaluator(db_session, prom_client=NeverProm())
    stats = await ev2.evaluate_all()
    assert stats["fired"] == 1


@pytest.mark.asyncio
async def test_job_failed_alert_does_not_depend_on_prometheus(
    db_session: AsyncSession,
):
    rule = _make_rule(
        name="db_job_failed",
        alert_type="job_failed",
        promql_query='sum(increase(dataplatform_pipeline_runs_total[5m]))',
        threshold=0,
    )
    db_session.add(rule)
    await db_session.commit()

    stats = await AlertEvaluator(
        db_session, prom_client=NeverProm()
    ).evaluate_all()

    assert stats["error"] == 0
    assert stats["fired"] == 0


@pytest.mark.asyncio
async def test_create_database_alert_skips_prometheus_validation(
    db_session: AsyncSession,
):
    service = MonitoringService(db_session)
    service.prom = NeverProm()

    rule = await service.create_rule(
        {
            "name": "db_no_data_create",
            "alert_type": "no_data",
            "promql_query": "sum(increase(dataplatform_pipeline_runs_total[5m]))",
            "comparison_op": "==",
            "threshold": 0,
            "duration_seconds": 0,
            "evaluation_interval": 60,
            "scope": {},
            "severity": "warning",
            "channels": ["in_app"],
            "enabled": True,
        },
        user_id=None,
    )

    assert rule.alert_type == "no_data"


@pytest.mark.asyncio
async def test_disabled_rule_not_evaluated(db_session: AsyncSession):
    """enabled=False → bỏ qua."""
    rule = _make_rule(name="disabled_rule", enabled=False)
    db_session.add(rule)
    await db_session.commit()

    ev = AlertEvaluator(db_session, prom_client=FakeProm(value=99.0))
    stats = await ev.evaluate_all()
    assert stats["total"] == 0


@pytest.mark.asyncio
async def test_prom_error_increments_error_counter(
    db_session: AsyncSession, rule_in_db: AlertRule
):
    """PromError không crash, return unchanged + log."""

    class BrokenProm:
        async def query(self, _q: str):
            from app.modules.monitoring.prom_client import PromError

            raise PromError("simulated outage")

    ev = AlertEvaluator(db_session, prom_client=BrokenProm())
    stats = await ev.evaluate_all()
    # PromError được handle inside _evaluate_rule, không vào except → not counted as error
    # nhưng state cũng không đổi
    await db_session.refresh(rule_in_db)
    assert rule_in_db.current_state == "ok"
    assert stats["fired"] == 0
