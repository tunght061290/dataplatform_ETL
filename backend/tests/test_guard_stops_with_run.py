"""A run stopped during the numeric guard must stop, not scan on and then load.

01/10, BSS_FULLLOAD: the guard's full scan of CSS.PHANGIAO_KH (217 GB) ran
in a thread that never looked at the run's status. The run was stopped in the
UI and closed by the sweeper, yet the process kept scanning the source and,
once the scan ended, would have rebuilt the target draft and submitted a job
over the next run's.
"""

import asyncio
import threading

import pytest

from orchestration.assets import seatunnel as st


class _Cfg:
    pipeline_run_id = "00000000-0000-0000-0000-000000000077"


class _BlockingScan:
    """Stands in for run_guard_sync: blocks until its connection is cancelled."""

    def __init__(self):
        self.cancelled = threading.Event()
        self.started = threading.Event()

    def cancel(self):  # the connection's cancel()
        self.cancelled.set()

    def __call__(self, conn_params, sql, timeout_sec, on_connect):
        on_connect(self)
        self.started.set()
        if not self.cancelled.wait(timeout=30):
            return (0,)
        raise RuntimeError("ORA-01013: user requested cancel of current operation")


@pytest.fixture
def fast_poll(monkeypatch):
    monkeypatch.setattr(st, "_STOP_POLL_SEC", 0.05)


def _status_sequence(monkeypatch, statuses):
    calls = iter(statuses)

    async def _still_open(_run_id):
        return next(calls, statuses[-1])

    monkeypatch.setattr(st.db, "run_still_open", _still_open)


@pytest.mark.asyncio
@pytest.mark.parametrize("final", ["canceling", None])
async def test_stopping_the_run_breaks_off_the_scan(monkeypatch, fast_poll, final):
    from app.services.codegen import numeric_profile as np_svc

    scan = _BlockingScan()
    monkeypatch.setattr(np_svc, "run_guard_sync", scan)
    _status_sequence(monkeypatch, ["running", "running", final])

    with pytest.raises(st.RunCanceledByUser):
        await asyncio.wait_for(st._guard_query_until_stopped(_Cfg(), {}, "SELECT 1"), 10)

    assert scan.cancelled.is_set()


@pytest.mark.asyncio
async def test_a_scan_that_finishes_returns_its_row(monkeypatch, fast_poll):
    from app.services.codegen import numeric_profile as np_svc

    monkeypatch.setattr(np_svc, "run_guard_sync", lambda *a: (0, 0, 3, 0))
    _status_sequence(monkeypatch, ["running"])

    assert await st._guard_query_until_stopped(_Cfg(), {}, "SELECT 1") == (0, 0, 3, 0)


@pytest.mark.asyncio
async def test_an_unreadable_status_does_not_stop_the_run(monkeypatch, fast_poll):
    """Stopping is decided on an answer, never on the lack of one."""
    from app.services.codegen import numeric_profile as np_svc

    async def _broken(_run_id):
        raise ConnectionError("postgres restarting")

    monkeypatch.setattr(st.db, "run_still_open", _broken)

    def _slow_scan(*_a):
        import time

        time.sleep(0.3)
        return (1,)

    monkeypatch.setattr(np_svc, "run_guard_sync", _slow_scan)

    assert await st._guard_query_until_stopped(_Cfg(), {}, "SELECT 1") == (1,)


@pytest.mark.asyncio
@pytest.mark.parametrize("status,stops", [
    ("running", False), ("canceling", True), (None, True),
])
async def test_the_target_is_not_touched_once_the_run_is_stopped(monkeypatch, status, stops):
    _status_sequence(monkeypatch, [status])

    if stops:
        with pytest.raises(st.RunCanceledByUser):
            await st._raise_if_run_stopped(_Cfg(), "chuẩn bị bảng đích")
    else:
        await st._raise_if_run_stopped(_Cfg(), "chuẩn bị bảng đích")


# ─── Scan budget: a scan that cannot finish must not hold every run ────────


class _Log:
    def __init__(self):
        self.lines = []

    def info(self, msg):
        self.lines.append(msg)

    warning = error = info


class _Ctx:
    def __init__(self):
        self.log = _Log()


class _GuardCfg(_Cfg):
    pipeline_id = "00000000-0000-0000-0000-0000000000aa"
    seatunnel_config = "env {}"

    def __init__(self, where=""):
        import json

        self.numeric_guard = json.dumps({"conn": {}, "tables": [{
            "schema": "CSS", "table": "PHANGIAO_KH", "where": where,
            "pipeline_table_id": "00000000-0000-0000-0000-0000000000bb",
            "cols": {"DOANHTHU": [22, 0]},
        }]})


@pytest.fixture
def guard_env(monkeypatch, fast_poll):
    from app.services.codegen import numeric_profile as np_svc

    calls = {"scans": 0, "waived": []}

    async def _sizes(_pid):
        return {("CSS", "PHANGIAO_KH"): 217 * 1024 ** 3}

    async def _waive(table_id, columns, reason):
        calls["waived"].append((table_id, columns, reason))

    async def _reviewed(*_a):
        calls["reviewed"] = True

    monkeypatch.setattr(st._guard_budget, "source_table_sizes", _sizes)
    monkeypatch.setattr(st._guard_budget, "waive_guard_review", _waive)
    monkeypatch.setattr(st.db, "mark_numeric_profile_reviewed", _reviewed)
    _status_sequence(monkeypatch, ["running"])

    def scan_with(result):
        def _scan(*_a):
            calls["scans"] += 1
            if isinstance(result, Exception):
                raise result
            return result
        monkeypatch.setattr(np_svc, "run_guard_sync", _scan)

    calls["scan_with"] = scan_with
    return calls


@pytest.mark.asyncio
async def test_a_table_over_the_scan_budget_is_skipped_up_front(guard_env):
    guard_env["scan_with"]((0, 0, 3, 0))

    hocon, err = await st._run_numeric_guard(_Ctx(), _GuardCfg())

    assert (hocon, err) == ("env {}", "")
    assert guard_env["scans"] == 0
    [(table_id, columns, reason)] = guard_env["waived"]
    assert columns == ["DOANHTHU"] and "217 GB" in reason and "chưa kiểm chứng" in reason


@pytest.mark.asyncio
async def test_a_windowed_scan_is_not_judged_by_the_whole_table(guard_env):
    """An incremental guard reads one period, not the 217 GB."""
    guard_env["scan_with"]((0, 0, 3, 0))

    await st._run_numeric_guard(_Ctx(), _GuardCfg(where="KY_CUOC = 20250801"))

    assert guard_env["scans"] == 1 and guard_env["waived"] == []


@pytest.mark.asyncio
@pytest.mark.parametrize("error,remembered", [
    (RuntimeError("DPY-4024: call timeout of 1800000 ms exceeded"), True),
    (RuntimeError("ORA-03113: end-of-file on communication channel"), False),
])
async def test_only_a_timeout_is_remembered(guard_env, monkeypatch, error, remembered):
    async def _small(_pid):
        return {("CSS", "PHANGIAO_KH"): 5 * 1024 ** 3}

    monkeypatch.setattr(st._guard_budget, "source_table_sizes", _small)
    guard_env["scan_with"](error)

    hocon, err = await st._run_numeric_guard(_Ctx(), _GuardCfg())

    assert (hocon, err) == ("env {}", "")  # still fail-open
    assert bool(guard_env["waived"]) is remembered


def test_budget_edges():
    from orchestration.assets import _numeric_guard_budget as b

    assert b.over_scan_budget(51 * 1024 ** 3, 50) and not b.over_scan_budget(49 * 1024 ** 3, 50)
    assert not b.over_scan_budget(None, 50) and not b.over_scan_budget(10 ** 15, 0)


@pytest.mark.asyncio
async def test_a_waiver_clears_review_and_says_why(db_session, monkeypatch):
    """Recorded next to the columns, with no claim that a guard ran."""
    import uuid

    from sqlalchemy import select

    from app.core.config import settings
    from app.models.connection import Connection
    from app.models.pipeline import Pipeline
    from app.models.pipeline_table import PipelineTable
    from orchestration.assets import _numeric_guard_budget as budget

    tag = uuid.uuid4().hex[:8]
    conn = Connection(id=uuid.uuid4(), name=f"C_{tag}", db_type="oracle",
                      database_name="db", slug=f"c-{tag}", sink_table_prefix="T_")
    db_session.add(conn)
    await db_session.flush()
    pipe = Pipeline(id=uuid.uuid4(), name=f"P_{tag}", source_connection_id=conn.id,
                    source_schema="CSS", source_table="PHANGIAO_KH", sink_table=f"S_{tag}",
                    sync_mode="full_load", status="active", pipeline_type="batch",
                    schedule_type="manual")
    db_session.add(pipe)
    await db_session.flush()
    table = PipelineTable(
        pipeline_id=pipe.id, source_schema="CSS", source_table="PHANGIAO_KH",
        sink_table=f"S_{tag}", ordinal=0, sync_mode="full_load",
        numeric_profile={
            "checked_at": "2026-01-01T00:00:00+00:00", "review_due_at": "2026-04-01T00:00:00+00:00",
            "columns": {
                "DOANHTHU": {"p": 22, "s": 0, "origin": "sink", "needs_review": True},
                "QUAN_ID": {"p": 22, "s": 0, "origin": "sink", "needs_review": True},
            },
        },
    )
    db_session.add(table)
    await db_session.commit()
    table_id = str(table.id)

    monkeypatch.setattr(budget, "asyncpg_dsn", lambda: settings.TEST_DATABASE_URL.replace(
        "postgresql+asyncpg://", "postgresql://", 1))
    await budget.waive_guard_review(table_id, ["DOANHTHU", "QUAN_ID"], "Bỏ qua quét: ~217 GB")

    db_session.expunge_all()
    profile = (await db_session.execute(
        select(PipelineTable.numeric_profile).where(PipelineTable.id == table.id)
    )).scalar_one()
    for col in ("DOANHTHU", "QUAN_ID"):
        entry = profile["columns"][col]
        assert entry["needs_review"] is False
        assert entry["guard_waived_reason"] == "Bỏ qua quét: ~217 GB"
        assert "last_guarded_at" not in entry and entry["p"] == 22
    assert "review_due_at" not in profile and profile["checked_at"] > "2026-01-01"


@pytest.mark.asyncio
async def test_a_cancel_the_driver_ignores_does_not_hold_the_run(monkeypatch, fast_poll):
    import time

    from app.services.codegen import numeric_profile as np_svc

    class _DeafScan:
        def cancel(self):
            pass  # the driver never lets go

        def __call__(self, conn_params, sql, timeout_sec, on_connect):
            on_connect(self)
            time.sleep(2)
            return (0,)

    monkeypatch.setattr(np_svc, "run_guard_sync", _DeafScan())
    monkeypatch.setattr(st, "_CANCEL_GRACE_SEC", 0.2)
    _status_sequence(monkeypatch, ["canceling"])

    t0 = time.monotonic()
    with pytest.raises(st.RunCanceledByUser):
        await st._guard_query_until_stopped(_Cfg(), {}, "SELECT 1")
    assert time.monotonic() - t0 < 1.5
