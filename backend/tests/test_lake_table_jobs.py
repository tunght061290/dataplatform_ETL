"""One SeaTunnel job per table on the lake: a table is done when its own job is.

19/10/2026, BSS_MONTHLY_INCREMENTAL: one value of TINHCUOC.DBTB.GIACUOC_NH
did not fit its lake column, the shared job failed, and all nine tables of the
run failed with it — eight of them had nothing wrong. The SingleStore stack
has run one job per table since 08/10, where such a table fails alone.

These tests drive `_run_all_waves` → `_run_table_jobs` → `_run_ingest` with a
fake SeaTunnel cluster, a fake Iceberg publish and a fake metadata store.
"""
from __future__ import annotations

import asyncio
import inspect
import json
from unittest.mock import AsyncMock

import pytest

from app.core.config import settings

RUN = "61ed5a2e-f24f-4a48-b050-1339b9b48856"
PIPE = "26c9c18a-a1b9-4e08-b3ad-c15195ca9e41"


def _wave(table: str, readers: int = 1) -> str:
    return json.dumps({
        "env": {"job.mode": "BATCH"},
        "source": [{"plugin_name": "Jdbc", "parallelism": readers, "plugin_output": table}],
        "sink": [{"plugin_name": "Iceberg", "namespace": "raw_daily", "table": table}],
    })


def _waves(n: int, readers: int = 1) -> list[str]:
    return [_wave(f"BSS_T{i}", readers) for i in range(n)]


class _World:
    """A fake SeaTunnel cluster, lake publish and metadata store for one run."""

    def __init__(self, monkeypatch, waves: list[str], script: dict[str, list[str]],
                 budget: int = 8, cancel_after_polls: int | None = None,
                 submit_errors: dict[str, list[str]] | None = None,
                 publish_refuses: set[str] | None = None,
                 sync_mode: str = "incremental"):
        from app.integrations.seatunnel_client import SeaTunnelClientError
        from orchestration.assets import _iceberg_publish_heal as heal
        from orchestration.assets import _retype_recovery as retype
        from orchestration.assets import seatunnel as st

        self.st = st
        self.events: list[tuple] = []
        self.script = {t: list(s) for t, s in script.items()}
        self.submit_errors = {t: list(e) for t, e in (submit_errors or {}).items()}
        self.publish_refuses = publish_refuses or set()
        self.jobs: dict[str, str] = {}
        self.running: set[str] = set()
        self.max_running = 0
        self.polls = 0
        self.cancel_after_polls = cancel_after_polls
        self.closed = False
        self.status: dict[str, str] = {}
        tables = [json.loads(w)["sink"][0]["table"] for w in waves]
        for table in tables:
            self.status[table] = "pending"
        self.cfg = st.IngestPipelineConfig(
            pipeline_id=PIPE, pipeline_run_id=RUN, seatunnel_config=waves[0],
            sync_mode=sync_mode,
            full_load_targets=tables if sync_mode == "full_load" else [],
            seatunnel_waves=waves, table_job_reader_budget=budget,
        )
        world = self

        class Client:
            async def __aenter__(self):
                return self

            async def __aexit__(self, *a):
                return None

            async def list_running_jobs(self, **kw):
                return []

            async def submit_job(self, text, job_name):
                table = json.loads(text)["sink"][0]["table"]
                if world.submit_errors.get(table):
                    world.events.append(("refused", table))
                    raise SeaTunnelClientError(world.submit_errors[table].pop(0))
                job_id = f"job-{table}"
                world.jobs[job_id] = table
                world.running.add(table)
                world.max_running = max(world.max_running, len(world.running))
                world.events.append(("submit", table))
                return job_id

            async def get_job_info(self, job_id):
                world.polls += 1
                table = world.jobs[job_id]
                steps = world.script[table]
                status = steps[0]
                if status.startswith("UNTIL_PUBLISHED:"):
                    other = status.split(":", 1)[1]
                    if ("publish", (other.casefold(),)) in world.events:
                        steps.pop(0)
                    status = "RUNNING"
                elif len(steps) > 1:
                    steps.pop(0)
                if status in ("FINISHED", "FAILED", "CANCELED"):
                    world.running.discard(table)
                    world.events.append((status.lower(), table))
                await asyncio.sleep(0)
                return {
                    "status": status,
                    "raw": {"errorMsg": f"ORA-01428 on {table}"} if status == "FAILED" else {},
                    "metrics": {"rows_read": 10, "rows_written": 10, "rows_errored": 0,
                                "bytes_read": 0, "bytes_written": 0},
                    "table_metrics": {table.casefold(): {"rows_read": 10, "rows_written": 10}},
                }

            async def stop_job(self, job_id):
                world.running.discard(world.jobs[job_id])
                world.events.append(("stop", world.jobs[job_id]))

            async def aclose(self):
                return None

        monkeypatch.setattr(settings, "BATCH_PARTIAL_SUCCESS_ENABLED", True)
        monkeypatch.setattr(settings, "SEATUNNEL_POLL_INTERVAL_SEC", 0)
        monkeypatch.setattr(st, "SeaTunnelClient", Client)
        for name, _fn in inspect.getmembers(st.db, inspect.iscoroutinefunction):
            monkeypatch.setattr(st.db, name, AsyncMock(return_value=None))
        monkeypatch.setattr(st.db, "run_still_open", AsyncMock(side_effect=self._still_open))
        monkeypatch.setattr(st.db, "mark_terminal", AsyncMock(side_effect=self._terminal))
        monkeypatch.setattr(st.db, "mark_table_runs_started", AsyncMock(side_effect=self._started))
        monkeypatch.setattr(st.db, "is_cancel_requested", AsyncMock(side_effect=self._canceled))
        monkeypatch.setattr(st.db, "finalize_table_runs", AsyncMock(side_effect=self._finalize))
        monkeypatch.setattr(st.db, "close_table_runs", AsyncMock(side_effect=self._close))
        monkeypatch.setattr(st.db, "close_unstarted_table_runs", AsyncMock(side_effect=self._close_open))
        monkeypatch.setattr(st.db, "aggregate_table_run_status", AsyncMock(side_effect=self._aggregate))
        monkeypatch.setattr(st.db, "terminal_metrics_from_table_runs", AsyncMock(side_effect=self._totals))
        monkeypatch.setattr(st.db, "update_watermark", AsyncMock(side_effect=self._watermark))
        monkeypatch.setattr(st.db, "stamp_last_success", AsyncMock(return_value=1))
        monkeypatch.setattr(st.wap, "stage_wave", AsyncMock(side_effect=self._stage))
        monkeypatch.setattr(st.wap, "publish_staged", AsyncMock(side_effect=self._publish))
        monkeypatch.setattr(st.wap, "abandon_staged", AsyncMock(side_effect=self._abandon))
        monkeypatch.setattr(heal, "heal_intents", AsyncMock(return_value={}))
        monkeypatch.setattr(retype, "settle_open", AsyncMock(return_value={}))
        monkeypatch.setattr(retype, "unsettled_for_run", AsyncMock(return_value=[]))
        monkeypatch.setattr(st._gate, "source_quota", AsyncMock(return_value=None))
        monkeypatch.setattr(st, "_record_checked_columns", AsyncMock())
        monkeypatch.setattr(st, "_deliver_post_run", AsyncMock(return_value=None))
        self.flag_writes: list = []

        async def flags(run_ids, tables=None):
            # What the flags would show now: each table's current status.
            self.flag_writes.append((tuple(tables) if tables else None,
                                     {t: self.status.get(t, "running") for t in (tables or [])}))
            return {}

        monkeypatch.setattr(st._sync_flag, "sync_runs", flags)

    async def _still_open(self, run_id):
        if self.closed:
            return None
        return "canceling" if self._cancel_now() else "running"

    async def _terminal(self, run_id, **kw):
        self.closed = True

    def _cancel_now(self) -> bool:
        return self.cancel_after_polls is not None and self.polls >= self.cancel_after_polls

    async def _canceled(self, run_id):
        return self._cancel_now()

    async def _started(self, run_id, sink_tables=None):
        for table in sink_tables or self.status:
            if self.status.get(table) == "pending":
                self.status[table] = "running"

    async def _finalize(self, run_id, **kw):
        scope = kw.get("scope_metrics") or {}
        for table in self.status:
            if table.casefold() in scope:
                self.status[table] = "success" if kw["raw_terminal_status"] == "success" else "failed"
                self.events.append(("judged", table, self.status[table]))
        return "success"

    async def _close(self, run_id, tables, *, status, error_message, started_ts):
        for table in tables:
            if self.status.get(table) not in ("failed", "canceled", "skipped"):
                self.status[table] = status
                self.events.append(("close", table, status, error_message))
        return len(tables)

    async def _close_open(self, run_id, status, message):
        for table, current in self.status.items():
            if current in ("pending", "running"):
                self.status[table] = status
                self.events.append(("close_open", table, status))
        return 0

    async def _aggregate(self, run_id):
        ok = sum(s == "success" for s in self.status.values())
        return "success" if ok == len(self.status) else "partial_success" if ok else "failed"

    async def _totals(self, run_id, fallback):
        ok = sum(s == "success" for s in self.status.values())
        return {"rows_read": 10 * ok, "rows_written": 10 * ok, "rows_errored": 0,
                "bytes_read": 0, "bytes_written": 0}

    async def _watermark(self, pipeline_id, rows, *, run_id=None, only_sink_tables=None):
        self.events.append(("watermark", tuple(only_sink_tables or ())))

    async def _stage(self, run_id, hocon, *, fanout_targets, range_slices):
        table = json.loads(hocon)["sink"][0]["table"]
        self.events.append(("stage", table))
        return hocon, {table: f"run_{RUN[:8]}"}

    async def _publish(self, run_id, table_metrics, *, only_tables=None):
        tables = tuple(only_tables or ())
        self.events.append(("publish", tables))
        refused = {t: "COUNT lệch" for t in tables if t.upper() in self.publish_refuses}
        for table in refused:
            self.status[table.upper()] = "failed"
        return {"published": {t: {} for t in tables if t not in refused}, "failures": refused}

    async def _abandon(self, run_id, reason, *, status="failed", only_tables=None):
        self.events.append(("abandon", tuple(only_tables or ())))
        return list(only_tables or ())

    def ctx(self):
        from types import SimpleNamespace

        logs: list = []
        log = SimpleNamespace(info=logs.append, warning=logs.append, error=logs.append)
        return SimpleNamespace(log=log), logs


# ─── planning ───────────────────────────────────────────────────────────────

@pytest.mark.parametrize("raw, expected", [
    ("", False), ("*", True), ("bss_monthly", True),
    ("BSS_MONTHLY", True), ("other", False),
])
def test_only_pipelines_on_the_rollout_list_run_table_jobs(monkeypatch, raw, expected):
    from types import SimpleNamespace

    from app.services.codegen.seatunnel_generator import independent_table_jobs

    monkeypatch.setattr(settings, "BATCH_TABLE_JOBS_PIPELINES", raw)
    pipe = SimpleNamespace(name="BSS_MONTHLY", id="26c9c18a")
    assert independent_table_jobs(pipe) is expected


def test_the_shared_job_path_is_untouched_without_a_budget():
    from orchestration.assets import seatunnel as st

    cfg = st.IngestPipelineConfig(
        pipeline_id=PIPE, pipeline_run_id=RUN, seatunnel_config=_wave("A"),
        seatunnel_waves=[_wave("A"), _wave("B")],
    )
    assert cfg.table_job_reader_budget == 0


# ─── running ────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_a_failed_table_does_not_hold_back_the_tables_that_finished(monkeypatch):
    world = _World(monkeypatch, _waves(3), {
        "BSS_T0": ["RUNNING", "FINISHED"],
        "BSS_T1": ["RUNNING", "RUNNING", "FAILED"],
        "BSS_T2": ["RUNNING", "UNTIL_PUBLISHED:BSS_T0", "FINISHED"],
    })
    ctx, _ = world.ctx()

    result = await world.st._run_all_waves(ctx, world.cfg)

    assert world.status == {"BSS_T0": "success", "BSS_T1": "failed", "BSS_T2": "success"}
    # Each finished table was published and its cursor committed on its own.
    assert ("publish", ("bss_t0",)) in world.events
    assert ("publish", ("bss_t2",)) in world.events
    assert ("publish", ("bss_t1",)) not in world.events
    assert ("watermark", ("BSS_T0",)) in world.events
    assert ("watermark", ("BSS_T1",)) not in world.events
    # T0 was published while T2 was still being read.
    assert world.events.index(("publish", ("bss_t0",))) < world.events.index(("finished", "BSS_T2"))
    # The failed table's staging branch was dropped, and only its own.
    assert ("abandon", ("BSS_T1",)) in world.events
    assert not [e for e in world.events if e[0] == "abandon" and e[1] != ("BSS_T1",)]
    terminal = world.st.db.mark_terminal.await_args.kwargs
    assert terminal["status"] == "partial_success"
    assert terminal["error_message"] is None
    assert result["rows_written"] == 20
    assert world.max_running == 3
    # Each job's id went to its own table only.
    recorded = {
        tuple(c.kwargs["sink_tables"]): c.args[1]
        for c in world.st.db.record_seatunnel_job_id.await_args_list
    }
    assert recorded == {("BSS_T0",): "job-BSS_T0", ("BSS_T1",): "job-BSS_T1",
                        ("BSS_T2",): "job-BSS_T2"}
    # The post-run delivery hook runs once for the tables that landed.
    world.st._deliver_post_run.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_failed_table_job_closes_only_its_table_with_its_error(monkeypatch):
    world = _World(monkeypatch, _waves(2), {"BSS_T0": ["FINISHED"], "BSS_T1": ["FAILED"]})
    ctx, _ = world.ctx()
    await world.st._run_all_waves(ctx, world.cfg)
    closes = [e for e in world.events if e[0] == "close"]
    assert [(e[1], e[2]) for e in closes] == [("BSS_T1", "failed")]
    assert "ORA-01428" in closes[0][3]
    # The failed job was never judged as a success, and never published.
    assert ("judged", "BSS_T1", "success") not in world.events


@pytest.mark.asyncio
async def test_the_source_budget_limits_jobs_at_once_in_the_operators_order(monkeypatch):
    world = _World(monkeypatch, _waves(4, readers=2), {
        f"BSS_T{i}": ["RUNNING", "RUNNING", "FINISHED"] for i in range(4)
    }, budget=4)
    ctx, _ = world.ctx()
    await world.st._run_all_waves(ctx, world.cfg)
    assert world.max_running == 2
    assert world.st.db.mark_terminal.await_args.kwargs["status"] == "success"
    submits = [e[1] for e in world.events if e[0] == "submit"]
    assert submits == ["BSS_T0", "BSS_T1", "BSS_T2", "BSS_T3"]


@pytest.mark.asyncio
async def test_table_jobs_are_let_in_longest_first_by_their_last_run(monkeypatch):
    """One job at a time: the table that took longest last time starts first,
    a never-loaded one before it; ties keep the operator's order."""
    world = _World(monkeypatch, _waves(5, readers=2), {
        f"BSS_T{i}": ["RUNNING", "FINISHED"] for i in range(5)
    }, budget=2)
    monkeypatch.setattr(settings, "BATCH_TABLE_JOBS_LONGEST_FIRST", True)
    monkeypatch.setattr(world.st.db, "recent_table_seconds", AsyncMock(return_value={
        "BSS_T0": 5.0, "BSS_T1": 5.0, "BSS_T2": 90.0, "BSS_T3": 30.0,
    }))
    ctx, _ = world.ctx()
    await world.st._run_all_waves(ctx, world.cfg)
    assert world.max_running == 1
    submits = [e[1] for e in world.events if e[0] == "submit"]
    assert submits == ["BSS_T4", "BSS_T2", "BSS_T3", "BSS_T0", "BSS_T1"]
    assert world.st.db.mark_terminal.await_args.kwargs["status"] == "success"


@pytest.mark.asyncio
async def test_a_table_needing_more_than_the_budget_still_runs_alone(monkeypatch):
    world = _World(monkeypatch, [_wave("BIG", readers=12), _wave("SMALL", readers=1)], {
        "BIG": ["RUNNING", "FINISHED"], "SMALL": ["FINISHED"],
    }, budget=4)
    ctx, _ = world.ctx()
    await world.st._run_all_waves(ctx, world.cfg)
    assert world.status == {"BIG": "success", "SMALL": "success"}


@pytest.mark.asyncio
async def test_all_tables_failing_fails_the_run(monkeypatch):
    world = _World(monkeypatch, _waves(2), {"BSS_T0": ["FAILED"], "BSS_T1": ["FAILED"]})
    ctx, _ = world.ctx()
    with pytest.raises(RuntimeError, match="ORA-01428"):
        await world.st._run_all_waves(ctx, world.cfg)
    [call] = world.st.db.mark_terminal.await_args_list
    assert call.kwargs["status"] == "failed"
    assert "BSS_T0" in call.kwargs["error_message"] and "BSS_T1" in call.kwargs["error_message"]
    world.st._deliver_post_run.assert_not_awaited()


@pytest.mark.asyncio
async def test_cancel_stops_every_table_job_and_starts_no_more(monkeypatch):
    world = _World(monkeypatch, _waves(4, readers=2), {
        f"BSS_T{i}": ["RUNNING"] for i in range(4)
    }, budget=4, cancel_after_polls=2)
    ctx, _ = world.ctx()
    with pytest.raises(world.st.RunCanceledByUser):
        await world.st._run_all_waves(ctx, world.cfg)
    stopped = {e[1] for e in world.events if e[0] == "stop"}
    submitted = {e[1] for e in world.events if e[0] == "submit"}
    assert stopped == submitted == {"BSS_T0", "BSS_T1"}
    assert set(world.status.values()) == {"canceled"}
    [call] = world.st.db.mark_terminal.await_args_list
    assert call.kwargs["status"] == "canceled"


@pytest.mark.asyncio
async def test_a_failed_setup_starts_no_table_job(monkeypatch):
    from orchestration.assets import _retype_recovery as retype

    world = _World(monkeypatch, _waves(2), {"BSS_T0": ["FINISHED"], "BSS_T1": ["FINISHED"]})
    monkeypatch.setattr(retype, "unsettled_for_run", AsyncMock(return_value=["BSS_T0"]))
    ctx, _ = world.ctx()
    with pytest.raises(RuntimeError, match="đổi kiểu dở dang"):
        await world.st._run_all_waves(ctx, world.cfg)
    assert not [e for e in world.events if e[0] in ("submit", "stage")]
    assert world.st.db.mark_terminal.await_args.kwargs["status"] == "failed"


@pytest.mark.asyncio
async def test_the_runs_setup_happens_once_and_each_job_stages_its_own_table(monkeypatch):
    world = _World(monkeypatch, _waves(3), {f"BSS_T{i}": ["FINISHED"] for i in range(3)})
    ctx, _ = world.ctx()
    await world.st._run_all_waves(ctx, world.cfg)
    world.st.db.mark_running.assert_awaited_once()
    assert sorted(e[1] for e in world.events if e[0] == "stage") == ["BSS_T0", "BSS_T1", "BSS_T2"]
    started = [c.kwargs.get("sink_tables") for c in world.st.db.mark_table_runs_started.await_args_list]
    # Never the whole run at once: each call names one table.
    assert sorted(set(map(tuple, started))) == [("BSS_T0",), ("BSS_T1",), ("BSS_T2",)]


@pytest.mark.asyncio
async def test_cursor_commits_are_one_at_a_time(monkeypatch):
    """`update_watermark` rewrites the pipeline's whole state: never two at once."""
    world = _World(monkeypatch, _waves(3), {f"BSS_T{i}": ["FINISHED"] for i in range(3)})
    inside = {"now": 0, "max": 0}

    async def slow_watermark(pipeline_id, rows, *, run_id=None, only_sink_tables=None):
        inside["now"] += 1
        inside["max"] = max(inside["max"], inside["now"])
        await asyncio.sleep(0.01)
        inside["now"] -= 1

    monkeypatch.setattr(world.st.db, "update_watermark", AsyncMock(side_effect=slow_watermark))
    ctx, _ = world.ctx()
    await world.st._run_all_waves(ctx, world.cfg)
    assert inside["max"] == 1


@pytest.mark.asyncio
async def test_a_watermark_that_cannot_commit_fails_only_that_table(monkeypatch):
    world = _World(monkeypatch, _waves(2), {"BSS_T0": ["FINISHED"], "BSS_T1": ["FINISHED"]})

    async def watermark(pipeline_id, rows, *, run_id=None, only_sink_tables=None):
        if only_sink_tables == ["BSS_T1"]:
            raise RuntimeError("StarRocks không trả lời")

    monkeypatch.setattr(world.st.db, "update_watermark", AsyncMock(side_effect=watermark))
    ctx, _ = world.ctx()
    await world.st._run_all_waves(ctx, world.cfg)
    assert world.status == {"BSS_T0": "success", "BSS_T1": "failed"}
    assert world.st.db.mark_terminal.await_args.kwargs["status"] == "partial_success"


@pytest.mark.asyncio
async def test_a_publish_the_lake_refuses_fails_only_that_table(monkeypatch):
    world = _World(monkeypatch, _waves(2), {"BSS_T0": ["FINISHED"], "BSS_T1": ["FINISHED"]},
                   publish_refuses={"BSS_T1"})
    ctx, _ = world.ctx()
    await world.st._run_all_waves(ctx, world.cfg)
    assert world.status == {"BSS_T0": "success", "BSS_T1": "failed"}
    assert world.st.db.mark_terminal.await_args.kwargs["status"] == "partial_success"


@pytest.mark.asyncio
async def test_a_table_whose_job_is_refused_at_submit_fails_alone(monkeypatch):
    world = _World(monkeypatch, _waves(2), {"BSS_T0": ["FINISHED"], "BSS_T1": ["FINISHED"]},
                   submit_errors={"BSS_T1": ["Unable to create a source for identifier 'Jdbc'"]})
    ctx, _ = world.ctx()
    await world.st._run_all_waves(ctx, world.cfg)
    assert world.status == {"BSS_T0": "success", "BSS_T1": "failed"}
    assert ("abandon", ("BSS_T1",)) in world.events


@pytest.mark.asyncio
async def test_a_value_that_does_not_fit_is_healed_and_only_that_table_resent(monkeypatch):
    world = _World(monkeypatch, _waves(2), {
        "BSS_T0": ["FINISHED"], "BSS_T1": ["FAILED", "FINISHED"],
    })
    calls = {"n": 0}

    def failed_checks(cfg, error):
        calls["n"] += 1
        return [("chk", "GIACUOC_NH")] if "BSS_T1" in (error or "") and calls["n"] == 1 else []

    async def heal(context, cfg, failed, hocon):
        return [("GIACUOC_NH", (38, 0), (38, 18))], "GIACUOC_NH → decimal(38,18)"

    monkeypatch.setattr(world.st, "_failed_checks", failed_checks)
    monkeypatch.setattr(world.st, "_describe_failed_checks", lambda failed: "GIACUOC_NH có số lẻ.")
    monkeypatch.setattr(world.st, "_heal_failed_checks", heal)
    monkeypatch.setattr(world.st, "_with_numeric_patches", lambda hocon, patches: hocon)

    # The resend reads the table again: its job finishes the second time.
    original = world.script["BSS_T1"]
    world.script["BSS_T1"] = ["FAILED"]
    sent = {"n": 0}
    real_submit = world.st.SeaTunnelClient.submit_job

    async def submit(self, text, job_name):
        if json.loads(text)["sink"][0]["table"] == "BSS_T1":
            sent["n"] += 1
            if sent["n"] == 2:
                world.script["BSS_T1"] = ["FINISHED"]
        return await real_submit(self, text, job_name)

    monkeypatch.setattr(world.st.SeaTunnelClient, "submit_job", submit)
    ctx, _ = world.ctx()
    await world.st._run_all_waves(ctx, world.cfg)
    del original
    assert sent["n"] == 2
    assert [e[1] for e in world.events if e[0] == "submit"].count("BSS_T0") == 1
    assert world.status == {"BSS_T0": "success", "BSS_T1": "success"}
    assert world.st.db.mark_terminal.await_args.kwargs["status"] == "success"


@pytest.mark.asyncio
async def test_a_one_table_run_keeps_its_single_job(monkeypatch):
    world = _World(monkeypatch, _waves(1), {"BSS_T0": ["FINISHED"]})
    calls = []
    real = world.st._run_table_jobs

    async def spy(*a, **kw):
        calls.append(1)
        return await real(*a, **kw)

    monkeypatch.setattr(world.st, "_run_table_jobs", spy)
    monkeypatch.setattr(world.st.db, "update_watermark", AsyncMock())
    ctx, _ = world.ctx()
    await world.st._run_all_waves(ctx, world.cfg)
    assert calls == []


@pytest.mark.asyncio
async def test_the_runs_read_counters_are_the_sum_of_its_jobs(monkeypatch):
    """SeaTunnel does not attribute read counters per table: the run's
    rows_read is what its jobs read (CSDH_NET's first run showed 0, 20/10)."""
    world = _World(monkeypatch, _waves(3), {f"BSS_T{i}": ["FINISHED"] for i in range(3)})
    seen = {}

    async def totals(run_id, fallback):
        seen["fallback"] = dict(fallback)
        return dict(fallback, rows_written=30)

    monkeypatch.setattr(world.st.db, "terminal_metrics_from_table_runs", AsyncMock(side_effect=totals))
    ctx, _ = world.ctx()
    await world.st._run_all_waves(ctx, world.cfg)
    assert seen["fallback"]["rows_read"] == 30
    assert world.st.db.mark_terminal.await_args.kwargs["rows_read"] == 30


# ─── sync flags ─────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_each_table_flag_is_written_when_it_starts_and_when_it_ends(monkeypatch):
    """Transforms wait on a table's flag: it must not wait for the run to end."""
    world = _World(monkeypatch, _waves(2), {
        "BSS_T0": ["RUNNING", "FINISHED"],
        "BSS_T1": ["RUNNING", "UNTIL_PUBLISHED:BSS_T0", "FAILED"],
    })
    ctx, _ = world.ctx()
    await world.st._run_all_waves(ctx, world.cfg)
    writes = world.flag_writes

    # Requests made while a write is pending join it (`_flag_sync`), so one
    # write may carry several tables: follow each table through the writes
    # that include it.
    def seen(table):
        return [(i, w[1][table]) for i, w in enumerate(writes) if w[0] and table in w[0]]

    t0, t1 = seen("BSS_T0"), seen("BSS_T1")
    # Started (RUNNING), then ended with the table's own outcome.
    assert t0[0][1] == "running" and t0[-1][1] == "success"
    assert t1[-1][1] == "failed"
    # T0's final flag was written no later than T1's: it did not wait for the run.
    assert t0[-1][0] <= t1[-1][0]
    assert t0[-1][0] < len(writes) - 1
    # And the run ends with one write of all its tables, unstarted ones included.
    assert writes[-1][0] is None


@pytest.mark.asyncio
async def test_a_one_job_run_writes_its_flags_too(monkeypatch):
    world = _World(monkeypatch, _waves(1), {"BSS_T0": ["RUNNING", "FINISHED"]})
    monkeypatch.setattr(world.st.db, "update_watermark", AsyncMock())
    ctx, _ = world.ctx()
    await world.st._run_all_waves(ctx, world.cfg)
    assert [w[0] for w in world.flag_writes] == [("BSS_T0",), None]


@pytest.mark.asyncio
async def test_a_failed_setup_still_writes_the_runs_flags(monkeypatch):
    world = _World(monkeypatch, _waves(2), {"BSS_T0": ["FINISHED"], "BSS_T1": ["FINISHED"]})
    monkeypatch.setattr(world.st, "_run_ingest", AsyncMock(side_effect=RuntimeError("setup")))
    ctx, _ = world.ctx()
    with pytest.raises(RuntimeError):
        await world.st._run_all_waves(ctx, world.cfg)
    assert [w[0] for w in world.flag_writes] == [None]


@pytest.mark.asyncio
async def test_a_flag_write_that_fails_never_fails_the_table(monkeypatch):
    world = _World(monkeypatch, _waves(2), {"BSS_T0": ["FINISHED"], "BSS_T1": ["FINISHED"]})

    async def broken(run_ids, tables=None):
        raise ConnectionError("StarRocks down")

    monkeypatch.setattr(world.st._sync_flag, "sync_runs", broken)
    ctx, _ = world.ctx()
    await world.st._run_all_waves(ctx, world.cfg)
    assert world.status == {"BSS_T0": "success", "BSS_T1": "success"}
    assert world.st.db.mark_terminal.await_args.kwargs["status"] == "success"
