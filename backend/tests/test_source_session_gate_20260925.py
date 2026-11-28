"""Waves wait for a shared Oracle quota instead of failing the run (25/09).

TTS_COE_view allows five sessions and another system held two to four of
them through the day. Every four-reader wave sent then was refused with
ORA-02391, failed its run, and the retry re-read ~30M rows to be refused
again. A wave now checks the quota before it is sent, and a wave refused
anyway is sent again inside the same run after its draft is emptied.
"""
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from orchestration.assets import _source_session_gate as gate


def _hocon(*sources, sinks=("T_v2",)):
    return json.dumps({
        "source": list(sources),
        "sink": [{"plugin_name": "Jdbc", "table": t} for t in sinks],
    })


# ── reading what a wave needs ──────────────────────────────────────────────

def test_a_split_table_needs_its_readers_and_its_tail():
    """The XL_XULY wave: three split readers with bounds, one tail reader."""
    h = _hocon(
        {"plugin_name": "Jdbc", "parallelism": "3", "partition_column": "ID",
         "partition_lower_bound": "1", "partition_upper_bound": "9"},
        {"plugin_name": "Jdbc", "parallelism": "1"},
    )
    assert gate.wave_session_need(h) == 4


def test_an_unbounded_split_also_needs_its_enumerator():
    h = _hocon({"plugin_name": "Jdbc", "parallelism": 2, "partition_column": "ID"})
    assert gate.wave_session_need(h) == 3


def test_an_unreadable_job_needs_nothing_known():
    assert gate.wave_session_need("not json") is None
    assert gate.wave_session_need(json.dumps({"source": []})) is None


def test_sink_tables_and_their_recorded_names():
    h = _hocon(sinks=("TTS_QLSCDV_XL_XULY_v2", "TTS_QLSCDV_XL_XULY_v2"))
    assert gate.wave_sink_tables(h) == ["TTS_QLSCDV_XL_XULY_v2"]
    assert gate.base_table_name("TTS_QLSCDV_XL_XULY_v2") == "TTS_QLSCDV_XL_XULY"
    assert gate.base_table_name("ZZ_T__rr_2c84ba09") == "ZZ_T"
    assert gate.base_table_name("DULIEU_DS_GREENNET_V2") == "DULIEU_DS_GREENNET_V2"


@pytest.mark.parametrize("text, refused", [
    ("ORA-02391: exceeded simultaneous SESSIONS_PER_USER limit", True),
    ("ORA-00018: maximum number of sessions exceeded", True),
    ("ORA-00020: maximum number of processes (300) exceeded", True),
    ("ORA-00028: your session has been killed", False),
    ("Socket read timed out", False),
    ("", False),
])
def test_what_counts_as_a_session_refusal(text, refused):
    assert gate.is_session_refusal(text) is refused


# ── waiting for the quota ──────────────────────────────────────────────────

def _quota():
    return gate.SourceQuota(limit=5, params={})


@pytest.mark.asyncio
async def test_a_free_quota_lets_the_wave_go_at_once(monkeypatch):
    monkeypatch.setattr(gate, "_probe_sync", lambda params, need: (True, need, ""))
    beats = AsyncMock()
    got = await gate.wait_for_sessions(
        _quota(), 4, heartbeat=beats, canceled=AsyncMock(return_value=False),
        log=lambda m: None, label="Đợt 1/5",
    )
    assert got["outcome"] == "free" and got["attempts"] == 1
    beats.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_busy_quota_waits_with_the_heartbeat_alive(monkeypatch):
    answers = iter([(False, 1, "ORA-02391"), (False, 3, "ORA-02391"), (True, 4, "")])
    monkeypatch.setattr(gate, "_probe_sync", lambda params, need: next(answers))
    monkeypatch.setattr(gate.asyncio, "sleep", AsyncMock())
    beats = AsyncMock()
    logs: list[str] = []

    got = await gate.wait_for_sessions(
        _quota(), 4, heartbeat=beats, canceled=AsyncMock(return_value=False),
        log=logs.append, label="Đợt 1/5",
    )

    assert got["outcome"] == "free" and got["attempts"] == 3
    assert beats.await_count >= 2
    assert "nơi khác giữ khoảng 4/5" in logs[0]
    assert "nơi khác giữ khoảng 2/5" in logs[1]


@pytest.mark.asyncio
async def test_the_wait_is_bounded(monkeypatch):
    monkeypatch.setattr(gate, "_probe_sync", lambda params, need: (False, 2, "ORA-02391"))
    monkeypatch.setattr(gate.asyncio, "sleep", AsyncMock())
    clock = iter(range(0, 10_000, 100))
    monkeypatch.setattr(gate.time, "monotonic", lambda: next(clock))

    got = await gate.wait_for_sessions(
        _quota(), 4, heartbeat=AsyncMock(), canceled=AsyncMock(return_value=False),
        log=lambda m: None, label="Đợt 1/5", max_wait_sec=250,
    )
    assert got["outcome"] == "gave_up" and got["held_elsewhere"] == 3


@pytest.mark.asyncio
async def test_a_cancel_ends_the_wait(monkeypatch):
    monkeypatch.setattr(gate, "_probe_sync", lambda params, need: (False, 0, "ORA-02391"))
    got = await gate.wait_for_sessions(
        _quota(), 4, heartbeat=AsyncMock(), canceled=AsyncMock(return_value=True),
        log=lambda m: None, label="Đợt 1/5",
    )
    assert got["outcome"] == "canceled"


@pytest.mark.asyncio
async def test_a_probe_that_cannot_connect_does_not_block(monkeypatch):
    def boom(params, need):
        raise OSError("listener down")
    monkeypatch.setattr(gate, "_probe_sync", boom)
    got = await gate.wait_for_sessions(
        _quota(), 4, heartbeat=AsyncMock(), canceled=AsyncMock(return_value=False),
        log=lambda m: None, label="Đợt 1/5",
    )
    assert got["outcome"] == "probe_error"


def test_the_probe_closes_every_session_it_opened(monkeypatch):
    from app.services.codegen import numeric_profile

    opened = []

    class Session:
        def __init__(self):
            self.closed = False
            opened.append(self)

        def close(self):
            self.closed = True

    calls = {"n": 0}

    def connect(params):
        calls["n"] += 1
        if calls["n"] == 3:
            raise RuntimeError("ORA-02391: exceeded simultaneous SESSIONS_PER_USER limit")
        return Session()

    monkeypatch.setattr(numeric_profile, "_connect_oracle_sync", connect)
    ok, n, refusal = gate._probe_sync({}, 4)
    assert (ok, n) == (False, 2) and "ORA-02391" in refusal
    assert all(s.closed for s in opened)


# ── a refused wave is sent again inside the run ────────────────────────────

def _cfg(st, targets):
    return st.IngestPipelineConfig(
        pipeline_id="542b71a9-0d13-4969-a4fc-9f36498aac11",
        pipeline_run_id="9be248fe-dbbe-42ec-94c7-e0f72f51b093",
        seatunnel_config="unused", sync_mode="full_load",
        full_load_targets=targets,
        seatunnel_waves=[
            _hocon(sinks=("TTS_A_v2",)),
            _hocon(sinks=("TTS_B_v2",)),
        ],
    )


def _ctx(logs):
    return SimpleNamespace(log=SimpleNamespace(
        info=logs.append, warning=logs.append, error=logs.append,
    ))


@pytest.mark.asyncio
async def test_a_refused_wave_is_emptied_and_sent_again(monkeypatch):
    from orchestration.assets import seatunnel as st

    calls = []

    async def run_ingest(context, cfg, **kw):
        calls.append((kw["wave_index"], kw["resubmission"], kw["session_retry_allowed"]))
        if kw["wave_index"] == 1 and not kw["resubmission"]:
            raise st.WaveRefusedBySource("ORA-02391: exceeded simultaneous SESSIONS_PER_USER limit")
        return {"rows_written": 1, "wave_table_metrics": {}}

    monkeypatch.setattr(st, "_run_ingest", run_ingest)
    monkeypatch.setattr(st.db, "run_still_open", AsyncMock(return_value="running"))
    monkeypatch.setattr(st.db, "merge_run_metadata", AsyncMock())
    monkeypatch.setattr(st.db, "update_heartbeat", AsyncMock())
    truncate = AsyncMock(return_value=["TTS_B_v2"])
    monkeypatch.setattr(st.db, "truncate_full_load_targets", truncate)
    monkeypatch.setattr(st.asyncio, "sleep", AsyncMock())
    logs: list = []

    await st._run_all_waves(_ctx(logs), _cfg(st, ["TTS_A_v2", "TTS_B_v2"]))

    assert calls == [(0, False, True), (1, False, True), (1, True, True)]
    truncate.assert_awaited_once_with(
        "542b71a9-0d13-4969-a4fc-9f36498aac11", targets=["TTS_B_v2"]
    )
    assert any("nguồn từ chối session" in str(m) for m in logs)


@pytest.mark.asyncio
async def test_the_last_permitted_attempt_fails_the_run_normally(monkeypatch):
    from orchestration.assets import seatunnel as st

    monkeypatch.setattr(st.settings, "BATCH_SOURCE_SESSION_REFUSAL_RETRIES", 2)
    allowed = []

    async def run_ingest(context, cfg, **kw):
        allowed.append(kw["session_retry_allowed"])
        if kw["session_retry_allowed"]:
            raise st.WaveRefusedBySource("ORA-02391")
        raise RuntimeError("ORA-02391: finalized as failed")

    monkeypatch.setattr(st, "_run_ingest", run_ingest)
    for name in ("merge_run_metadata", "update_heartbeat", "truncate_full_load_targets",
                 "mark_terminal", "mark_table_runs_terminal"):
        monkeypatch.setattr(st.db, name, AsyncMock())
    monkeypatch.setattr(st.db, "run_still_open", AsyncMock(return_value=None))
    monkeypatch.setattr(st.asyncio, "sleep", AsyncMock())

    with pytest.raises(RuntimeError, match="finalized as failed"):
        await st._run_all_waves(_ctx([]), _cfg(st, ["TTS_A_v2", "TTS_B_v2"]))
    assert allowed == [True, True, False]


@pytest.mark.asyncio
async def test_a_wave_that_is_not_a_full_load_draft_is_never_resent(monkeypatch):
    """Rows a refused incremental wave wrote could not be removed safely."""
    from orchestration.assets import seatunnel as st

    allowed = []

    async def run_ingest(context, cfg, **kw):
        allowed.append(kw["session_retry_allowed"])
        return {"rows_written": 1, "wave_table_metrics": {}}

    monkeypatch.setattr(st, "_run_ingest", run_ingest)
    monkeypatch.setattr(st.db, "run_still_open", AsyncMock(return_value="running"))
    await st._run_all_waves(_ctx([]), _cfg(st, ["TTS_A_v2"]))
    assert allowed == [True, False]


def test_the_refusal_is_handed_back_before_the_run_is_finalized():
    """The resend must happen before finalize closes the run or marks tables."""
    from pathlib import Path

    import orchestration.assets.seatunnel as st

    source = Path(st.__file__).read_text()
    raise_at = source.index("raise WaveRefusedBySource(err_msg)")
    finalize_at = source.index('raw_terminal_status="failed",', raise_at - 5000)
    assert raise_at < source.index("final_status = await db.finalize_table_runs(", raise_at)
    assert "handing_off_to_next_wave = True" in source[raise_at - 200:raise_at]
    assert finalize_at > 0


# ── a canceled run sends no further wave (25/09, run #77) ──────────────────

@pytest.mark.asyncio
async def test_a_cancel_during_a_wave_stops_the_run_there(monkeypatch):
    from orchestration.assets import seatunnel as st

    sent = []

    async def run_ingest(context, cfg, **kw):
        sent.append(kw["wave_index"])
        if kw["wave_index"] == 0:
            raise st.RunCanceledByUser("Canceled by user")
        return {"rows_written": 1, "wave_table_metrics": {}}

    monkeypatch.setattr(st, "_run_ingest", run_ingest)
    monkeypatch.setattr(st.db, "run_still_open", AsyncMock(return_value=None))

    with pytest.raises(st.RunCanceledByUser):
        await st._run_all_waves(_ctx([]), _cfg(st, ["TTS_A_v2", "TTS_B_v2"]))
    assert sent == [0]


@pytest.mark.asyncio
async def test_no_wave_starts_for_a_run_that_is_no_longer_open(monkeypatch):
    from orchestration.assets import seatunnel as st

    sent = []

    async def run_ingest(context, cfg, **kw):
        sent.append(kw["wave_index"])
        return {"rows_written": 1, "wave_table_metrics": {}}

    monkeypatch.setattr(st, "_run_ingest", run_ingest)
    monkeypatch.setattr(st.db, "run_still_open", AsyncMock(return_value="canceling"))

    with pytest.raises(st.RunCanceledByUser):
        await st._run_all_waves(_ctx([]), _cfg(st, ["TTS_A_v2", "TTS_B_v2"]))
    assert sent == [0]


def test_the_cancel_branch_raises_instead_of_returning():
    from pathlib import Path

    import orchestration.assets.seatunnel as st

    source = Path(st.__file__).read_text()
    branch = source[source.index("Cancel requested cho run"):]
    branch = branch[:branch.index("info = await client.get_job_info(")]
    assert "raise RunCanceledByUser(" in branch
    assert "return {" not in branch
