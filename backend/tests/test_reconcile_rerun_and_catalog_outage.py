"""The freshness reconciler after a sink incident.

1. A re-run by hand of a run the schedule started counts as the pipeline
   working on its own. When every scheduled run of a pipeline failed on a sink
   incident and the operator caught it up with re-runs, the sensor never
   caught it up again.
2. No reload starts while the Iceberg REST catalog does not answer, and none
   of the occurrence's attempts is spent waiting for it: every gap reloads at
   the first tick it answers.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock
from zoneinfo import ZoneInfo

import httpx
import pytest

from app.core.config import settings
from orchestration.sensors import batch_freshness_reconciler as rec


# ─── 1. Re-runs by hand of a scheduled run ──────────────────────────────
async def _pipeline(db_session, admin_user, name):
    from app.models.connection import Connection
    from app.models.pipeline import Pipeline
    from app.models.pipeline_table import PipelineTable

    conn = Connection(name=f"src-{name}", slug=f"src-{name}", db_type="oracle", host="unreachable",
                      port=1521, database_name="ORCL", username="test", roles=["source"])
    db_session.add(conn)
    await db_session.flush()
    pipe = Pipeline(name=name, source_connection_id=conn.id, source_table="A", sink_table="A",
                    status="active", schedule_type="cron", cron_expression="20 7 * * *",
                    pipeline_type="batch", sync_mode="full_load", created_by=admin_user.id)
    db_session.add(pipe)
    await db_session.flush()
    table = PipelineTable(pipeline_id=pipe.id, ordinal=0, source_schema="S", source_table="ORDERS",
                          sink_table="ORDERS", field_mappings=[], sync_mode="full_load")
    db_session.add(table)
    await db_session.flush()
    return pipe, table


async def _runs(db_session, pipe, table, chain):
    """chain: (triggered_by, status, metadata) from the root down; each run's parent is the previous."""
    from app.models.pipeline_run import PipelineRun
    from app.models.pipeline_table import PipelineTableRun

    parent = None
    finished = None
    for n, (trigger, status, metadata) in enumerate(chain, start=1):
        at = datetime(2026, 12, 12, n, 0, tzinfo=timezone.utc)
        run = PipelineRun(pipeline_id=pipe.id, run_number=n, status=status, triggered_by=trigger,
                          parent_run_id=parent, run_metadata=metadata or {})
        db_session.add(run)
        await db_session.flush()
        db_session.add(PipelineTableRun(run_id=run.id, pipeline_table_id=table.id,
                                        source_table=table.source_table, sink_table=table.sink_table,
                                        ordinal=0, status=status, finished_at=at))
        parent = run.id
        finished = at
    await db_session.commit()
    return finished


async def _automatic(pipe):
    rows = [r for r in await rec._fetch_schedules() if r["pipeline_id"] == str(pipe.id)]
    return rows[0]["automatic_success_at"]


@pytest.mark.asyncio
async def test_a_re_run_by_hand_of_a_scheduled_run_counts_as_automatic(db_session, admin_user):
    pipe, table = await _pipeline(db_session, admin_user, "rerun")
    finished = await _runs(db_session, pipe, table, [("schedule", "failed", None), ("manual", "success", None)])

    assert await _automatic(pipe) == finished


@pytest.mark.asyncio
async def test_a_chain_of_re_runs_back_to_the_schedule_counts(db_session, admin_user):
    pipe, table = await _pipeline(db_session, admin_user, "chain")
    finished = await _runs(db_session, pipe, table, [
        ("schedule", "failed", None), ("manual", "failed", None), ("manual", "success", None)])

    assert await _automatic(pipe) == finished


@pytest.mark.asyncio
@pytest.mark.parametrize("chain", [
    # A run by hand with no parent: an operator's own choice of tables.
    [("manual", "success", None)],
    # A re-run of a run by hand: the chain never reaches the schedule.
    [("manual", "failed", None), ("manual", "success", None)],
    # A reload of history attached to a scheduled run.
    [("schedule", "failed", None),
     ("manual", "success", {"trigger_request": {"backfill_from": "2026-11-01"}})],
])
async def test_other_runs_by_hand_still_do_not_count(db_session, admin_user, chain):
    pipe, table = await _pipeline(db_session, admin_user, f"hand-{len(chain)}-{bool(chain[-1][2])}")
    await _runs(db_session, pipe, table, chain)

    assert await _automatic(pipe) is None


# ─── 2. The lake catalog down ───────────────────────────────────────────
def _candidate(name):
    due = datetime.now(ZoneInfo(settings.APP_TIMEZONE)) - timedelta(hours=8)
    return {
        "pipeline_id": "05c47323-7005-425a-96be-55dc9d5a754e", "name": name,
        "due_at": due, "occurrence": due.isoformat(), "ordinals": [0],
        "tables": ["T"], "total_tables": 1, "created_by": None,
    }


def _loop(monkeypatch, *, ready):
    monkeypatch.setattr(settings, "BATCH_FRESHNESS_RECONCILE_ENABLED", True)
    monkeypatch.setattr(rec, "_fetch_schedules", AsyncMock(return_value=[]))
    monkeypatch.setattr(rec, "_behind", lambda *_a: [_candidate("A"), _candidate("B")])
    attempts = AsyncMock(return_value=0)
    monkeypatch.setattr(rec, "_attempts_since", attempts)
    monkeypatch.setattr(rec, "_last_attempt_at", AsyncMock(return_value=None))
    monkeypatch.setattr(rec, "_start_conditions", AsyncMock(return_value=[]))
    probe = AsyncMock(return_value=(ready, "" if ready else "HTTP 503"))
    monkeypatch.setattr(rec, "_catalog_ready", probe)
    enqueue = AsyncMock(return_value="run-1")
    monkeypatch.setattr(rec, "_enqueue", enqueue)
    return probe, attempts, enqueue


@pytest.mark.asyncio
async def test_nothing_reloads_while_the_catalog_is_down_and_no_attempt_is_spent(monkeypatch):
    probe, attempts, enqueue = _loop(monkeypatch, ready=False)

    summary = await rec._run()

    assert summary == {"behind": 2, "launched": 0, "deferred": 2, "errors": 0}
    probe.assert_awaited_once()
    attempts.assert_not_awaited()
    enqueue.assert_not_awaited()


@pytest.mark.asyncio
async def test_every_gap_reloads_at_the_first_tick_the_catalog_answers(monkeypatch):
    _probe, _attempts, enqueue = _loop(monkeypatch, ready=True)

    summary = await rec._run()

    assert summary["launched"] == 2
    assert [c.args[0]["attempt"] for c in enqueue.await_args_list] == [1, 1]


@pytest.mark.asyncio
async def test_nothing_behind_asks_the_catalog_nothing(monkeypatch):
    probe, _attempts, _enqueue = _loop(monkeypatch, ready=False)
    monkeypatch.setattr(rec, "_behind", lambda *_a: [])

    summary = await rec._run()

    probe.assert_not_awaited()
    assert summary["deferred"] == 0


# The probe itself, against a fake catalog.
def _catalog(monkeypatch, handler):
    seen = []

    def record(request):
        seen.append(request)
        return handler(request)

    real = httpx.AsyncClient

    def client(*args, **kwargs):
        return real(*args, transport=httpx.MockTransport(record), **kwargs)

    monkeypatch.setattr(httpx, "AsyncClient", client)
    return seen


@pytest.mark.asyncio
@pytest.mark.parametrize("status, ready", [
    (200, True),
    # It answered: a refused token or an unknown warehouse is configuration,
    # which the runs report; waiting would not fix it.
    (401, True),
    (404, True),
    (500, False),
    (503, False),
])
async def test_the_catalog_answering_decides(monkeypatch, status, ready):
    monkeypatch.setattr(settings, "ICEBERG_REST_URI", "http://catalog.invalid/catalog/")
    monkeypatch.setattr(settings, "ICEBERG_REST_WAREHOUSE", "lakehouse")
    monkeypatch.setattr(settings, "ICEBERG_REST_TOKEN", "")
    seen = _catalog(monkeypatch, lambda _r: httpx.Response(status, json={}))

    got, why = await rec._catalog_ready()

    assert got is ready
    assert bool(why) is not ready
    assert str(seen[0].url) == "http://catalog.invalid/catalog/v1/config?warehouse=lakehouse"
    assert "authorization" not in seen[0].headers


@pytest.mark.asyncio
async def test_the_probe_sends_the_catalog_token(monkeypatch):
    monkeypatch.setattr(settings, "ICEBERG_REST_TOKEN", "t0ken")
    seen = _catalog(monkeypatch, lambda _r: httpx.Response(200, json={}))

    assert (await rec._catalog_ready())[0] is True
    assert seen[0].headers["authorization"] == "Bearer t0ken"


@pytest.mark.asyncio
@pytest.mark.parametrize("error", [
    httpx.ConnectError("connection refused"),
    httpx.ReadTimeout("timed out"),
    httpx.RemoteProtocolError("server disconnected"),
])
async def test_no_answer_is_not_ready(monkeypatch, error):
    def fail(_request):
        raise error

    _catalog(monkeypatch, fail)

    ready, why = await rec._catalog_ready()

    assert ready is False and why
