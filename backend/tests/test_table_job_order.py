"""A run's table jobs start longest first (09/12/2026, sibling deployment).

A pipeline listed its 684k-row table 26th of 26: it started when the others
were done and ran alone at the end of every run.
"""
from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app.core.config import settings
from orchestration.assets import seatunnel as st


class _Log:
    def __init__(self):
        self.infos: list[str] = []
        self.warnings: list[str] = []

    def info(self, msg):
        self.infos.append(msg)

    def warning(self, msg):
        self.warnings.append(msg)


@pytest.fixture
def ctx(monkeypatch):
    monkeypatch.setattr(settings, "BATCH_TABLE_JOBS_LONGEST_FIRST", True)
    # A wave here is its table's name; its sink is the `_v2` candidate.
    monkeypatch.setattr(st._gate, "wave_sink_tables", lambda hocon: [f"{hocon}_v2"])
    return SimpleNamespace(log=_Log())


CFG = SimpleNamespace(pipeline_id="p", pipeline_run_id="r")


async def test_longest_first_and_never_loaded_tables_before_them(ctx, monkeypatch):
    seconds = AsyncMock(return_value={"A": 20.0, "B": 140.0, "D": 20.0, "E": 60.0})
    monkeypatch.setattr(st.db, "recent_table_seconds", seconds)

    order = await st._table_job_start_order(ctx, CFG, ["A", "B", "C", "D", "E"])

    # C has no successful run yet: first. Then 140 s, 60 s, and the two 20 s
    # tables in the operator's order.
    assert order == [2, 1, 4, 0, 3]
    args = seconds.await_args.args
    assert args[:2] == ("p", "r") and sorted(args[2]) == ["A", "B", "C", "D", "E"]
    assert ctx.log.infos and "C (chưa có lần trước)" in ctx.log.infos[0]


async def test_switched_off_keeps_the_operator_order(ctx, monkeypatch):
    monkeypatch.setattr(settings, "BATCH_TABLE_JOBS_LONGEST_FIRST", False)
    seconds = AsyncMock(return_value={"A": 1.0, "B": 99.0})
    monkeypatch.setattr(st.db, "recent_table_seconds", seconds)

    assert await st._table_job_start_order(ctx, CFG, ["A", "B"]) == [0, 1]
    seconds.assert_not_awaited()


async def test_a_lookup_failure_keeps_the_operator_order(ctx, monkeypatch):
    monkeypatch.setattr(st.db, "recent_table_seconds", AsyncMock(side_effect=OSError("db down")))

    assert await st._table_job_start_order(ctx, CFG, ["A", "B", "C"]) == [0, 1, 2]
    assert ctx.log.warnings and "db down" in ctx.log.warnings[0]


async def test_no_history_at_all_keeps_the_operator_order(ctx, monkeypatch):
    monkeypatch.setattr(st.db, "recent_table_seconds", AsyncMock(return_value=None))

    assert await st._table_job_start_order(ctx, CFG, ["A", "B", "C"]) == [0, 1, 2]
    assert ctx.log.infos == []


async def test_one_table_needs_no_lookup(ctx, monkeypatch):
    seconds = AsyncMock(return_value={})
    monkeypatch.setattr(st.db, "recent_table_seconds", seconds)

    assert await st._table_job_start_order(ctx, CFG, ["A"]) == [0]
    seconds.assert_not_awaited()


async def test_recent_table_seconds_reads_the_latest_successful_table_runs(db_session, admin_user):
    """Upper-case base names; the latest success counts, failures and the
    current run do not."""
    from datetime import datetime, timedelta, timezone

    from app.models.connection import Connection
    from app.models.pipeline import Pipeline
    from app.models.pipeline_run import PipelineRun
    from app.models.pipeline_table import PipelineTableRun
    from orchestration.assets import _pipeline_run_db as run_db

    conn = Connection(name="order-src", slug="order_src", db_type="postgresql", host="h",
                      port=5432, database_name="d", username="u", roles=["source"])
    db_session.add(conn)
    await db_session.flush()
    pipe = Pipeline(name="ORDER_P", source_connection_id=conn.id, source_table="A",
                    sink_table="A", status="active", created_by=admin_user.id)
    db_session.add(pipe)
    await db_session.flush()
    now = datetime.now(timezone.utc)
    old = PipelineRun(pipeline_id=pipe.id, run_number=1, status="success", triggered_by="schedule",
                      created_at=now - timedelta(days=2))
    new = PipelineRun(pipeline_id=pipe.id, run_number=2, status="partial_success",
                      triggered_by="schedule", created_at=now - timedelta(days=1))
    current = PipelineRun(pipeline_id=pipe.id, run_number=3, status="running", triggered_by="schedule")
    db_session.add_all([old, new, current])
    await db_session.flush()

    def table_run(run, sink, status, seconds, ago_h):
        end = now - timedelta(hours=ago_h)
        return PipelineTableRun(run_id=run.id, source_table=sink, sink_table=sink, ordinal=0,
                                status=status, started_at=end - timedelta(seconds=seconds),
                                finished_at=end)

    db_session.add_all([
        table_run(old, "big", "success", 300, 48),
        table_run(new, "big", "success", 120, 24),      # latest success wins
        table_run(new, "small", "failed", 999, 24),     # a failure does not count
        table_run(old, "small", "success", 7, 48),
        table_run(current, "big", "success", 1, 0),     # the run being ordered
    ])
    await db_session.commit()

    got = await run_db.recent_table_seconds(str(pipe.id), str(current.id), ["BIG", "small", "NEW"])
    assert got == {"BIG": 120.0, "SMALL": 7.0}
