"""Tables a wave finished are published before the next wave starts.

24/09: TTS_CU_FULLLOAD_ALL loaded five tables completely in waves 1-2, then
wave 3 of 6 was refused by SingleStore (resource pool out of memory). The
run published only at its very end, so the five finished tables were thrown
away and had to be read from Oracle again. The operator chose per-wave
publishing over keeping every table on the same load date.
"""
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

RUN_ID = "61ed5a2e-f24f-4a48-b050-1339b9b48856"


def _row(ordinal, sink, *, sync_mode="full_load", prior="running", version=2):
    return {
        "id": ordinal + 100,
        "ordinal": ordinal,
        "sink_table": sink,
        "prior_status": prior,
        "prior_rows_read": 0,
        "prior_rows_written": 0,
        "prior_bytes_read": 0,
        "prior_bytes_written": 0,
        "sync_mode": sync_mode,
        "sink_version": version,
        "source_schema_snapshot": None,
        "row_count_est": None,
    }


class _FakeConn:
    def __init__(self, rows):
        self.rows = rows
        self.executed: list[tuple[str, tuple]] = []

    async def fetch(self, sql, *args):
        return self.rows

    async def execute(self, sql, *args):
        self.executed.append((" ".join(sql.split()), args))

    async def fetchval(self, sql, *args):
        return "{}"

    async def close(self):
        pass

    def table_run_updates(self):
        return [
            args for sql, args in self.executed
            if sql.startswith("UPDATE pipeline_table_runs SET status=")
        ]


def _metric(rows):
    return {"rows_read": rows, "rows_written": rows, "rows_committed": rows}


@pytest.mark.asyncio
async def test_scoped_finalize_closes_only_the_waves_full_load_tables(monkeypatch):
    from orchestration.assets import _singlestore_run_metrics as m

    conn = _FakeConn([
        _row(0, "T_EARLIER", prior="success", version=1),  # published by wave 1
        _row(1, "T_THIS_WAVE"),
        _row(2, "T_INCREMENTAL", sync_mode="incremental", version=1),
        _row(3, "T_LATER_WAVE", prior="pending"),
    ])
    monkeypatch.setattr(m.asyncpg, "connect", AsyncMock(return_value=conn))

    status = await m.finalize_singlestore_table_runs(
        RUN_ID,
        seatunnel_job_id="42",
        raw_terminal_status="success",
        error_message=None,
        table_metrics={
            "t_earlier": _metric(10),
            "t_this_wave_v2": _metric(20),
            "t_incremental": _metric(30),
        },
        started_ts=0.0,
        scope_metrics={"t_this_wave_v2": _metric(20), "t_incremental": _metric(30)},
    )

    updates = conn.table_run_updates()
    assert [args[-1] for args in updates] == [101]  # T_THIS_WAVE only
    assert updates[0][0] == "success"
    assert status == "success"
    sqls = [sql for sql, _ in conn.executed]
    # The run's own finalize owns the run-level counters and job-id backfill.
    assert not any(sql.startswith("UPDATE pipeline_runs SET tables_succeeded") for sql in sqls)
    assert not any("seatunnel_job_id IS NULL" in sql for sql in sqls)
    # ...but the wave's transport counters are written now, because the wave
    # promotes right after this and the gate reads them (25/09).
    transport = [
        json.loads(args[0]) for sql, args in conn.executed
        if "transport_reconciliation" in sql
    ]
    assert transport == [{"T_THIS_WAVE": {
        "source_count": 20, "sink_count": 20, "source_attributed": False,
        "sink_attributed": False, "status": "success", "seatunnel_job_id": "42",
    }}]


@pytest.mark.asyncio
async def test_unscoped_finalize_is_unchanged(monkeypatch):
    from orchestration.assets import _singlestore_run_metrics as m

    conn = _FakeConn([_row(0, "A"), _row(1, "B")])
    monkeypatch.setattr(m.asyncpg, "connect", AsyncMock(return_value=conn))

    status = await m.finalize_singlestore_table_runs(
        RUN_ID, seatunnel_job_id="42", raw_terminal_status="success",
        error_message=None, table_metrics={"a_v2": _metric(1), "b_v2": _metric(2)},
        started_ts=0.0,
    )

    assert status == "success"
    assert len(conn.table_run_updates()) == 2
    assert any(sql.startswith("UPDATE pipeline_runs SET tables_succeeded") for sql, _ in conn.executed)


def _ctx(logs):
    return SimpleNamespace(log=SimpleNamespace(
        info=lambda msg: logs.append(("info", msg)),
        warning=lambda msg: logs.append(("warning", msg)),
        error=lambda msg: logs.append(("error", msg)),
    ))


def _cfg():
    return SimpleNamespace(pipeline_run_id=RUN_ID)


async def _publish(st, logs, *, carried, table_metrics):
    await st._publish_finished_wave(
        _ctx(logs), _cfg(),
        seatunnel_job_id="42",
        wave_label="2/6",
        last_metrics={"rows_read": 5, "rows_written": 5},
        table_metrics=table_metrics,
        carried_table_metrics=carried,
        started_ts=0.0,
    )


@pytest.mark.asyncio
async def test_a_finished_wave_is_published_and_stamped(monkeypatch):
    from orchestration.assets import seatunnel as st

    monkeypatch.setattr(st.settings, "USE_ICEBERG_SINK", False)
    finalize = AsyncMock(return_value="success")
    promote = AsyncMock(return_value=SimpleNamespace(
        promoted=["TTS_QLSCDV_XL_YEUCAU"], failures={}, aggregate_status="partial_success",
    ))
    stamp = AsyncMock(return_value=1)
    monkeypatch.setattr(st.db, "finalize_table_runs", finalize)
    monkeypatch.setattr(st, "promote_successful_schema_rebuilds", promote)
    monkeypatch.setattr(st.db, "stamp_last_success", stamp)
    logs: list = []

    await _publish(
        st, logs,
        carried={"tts_qlscdv_xl_xuly_v2": _metric(1)},
        table_metrics={"tts_qlscdv_xl_xuly_v2": _metric(1), "tts_qlscdv_xl_yeucau_v2": _metric(2)},
    )

    scope = finalize.await_args.kwargs["scope_metrics"]
    assert list(scope) == ["tts_qlscdv_xl_yeucau_v2"]  # earlier wave excluded
    promote.assert_awaited_once_with(RUN_ID)
    stamp.assert_awaited_once_with(RUN_ID, only_sink_tables=["TTS_QLSCDV_XL_YEUCAU"])
    assert any("đã chuyển sang bảng phục vụ" in msg for _, msg in logs)


@pytest.mark.asyncio
async def test_a_publish_failure_is_left_to_the_end_of_the_run(monkeypatch):
    from orchestration.assets import seatunnel as st

    monkeypatch.setattr(st.settings, "USE_ICEBERG_SINK", False)
    monkeypatch.setattr(st.db, "finalize_table_runs", AsyncMock(return_value="success"))
    monkeypatch.setattr(
        st, "promote_successful_schema_rebuilds", AsyncMock(side_effect=RuntimeError("lock busy"))
    )
    stamp = AsyncMock()
    monkeypatch.setattr(st.db, "stamp_last_success", stamp)
    logs: list = []

    await _publish(st, logs, carried={}, table_metrics={"t_v2": _metric(1)})

    stamp.assert_not_awaited()
    assert any(level == "warning" and "sẽ chuyển ở cuối run" in msg for level, msg in logs)


@pytest.mark.asyncio
async def test_nothing_new_in_the_wave_means_nothing_to_publish(monkeypatch):
    from orchestration.assets import seatunnel as st

    monkeypatch.setattr(st.settings, "USE_ICEBERG_SINK", False)
    finalize = AsyncMock()
    monkeypatch.setattr(st.db, "finalize_table_runs", finalize)

    await _publish(st, [], carried={"t_v2": _metric(1)}, table_metrics={"t_v2": _metric(1)})

    finalize.assert_not_awaited()


def test_only_intermediate_waves_publish_early_and_before_handing_off():
    import orchestration.assets.seatunnel as st

    lines = Path(st.__file__).read_text().splitlines()
    flag = next(i for i, line in enumerate(lines) if line.strip() == "handing_off_to_next_wave = True")
    branch = "\n".join(lines[flag - 6:flag])
    body = "\n".join(lines[flag:flag + 25])

    assert "not is_last_wave" in branch
    assert "await _publish_finished_wave(" in body
    assert body.index("await _publish_finished_wave(") < body.index("return {")


@pytest.mark.asyncio
async def test_a_table_whose_wave_never_started_says_so(monkeypatch):
    """With one table per wave, a run that stops at wave 2 leaves waves 3..n
    pending; blaming them for wave 2's error confused the operator."""
    from orchestration.assets import _singlestore_run_metrics as m

    conn = _FakeConn([
        _row(0, "T_DONE", prior="success", version=1),
        _row(1, "T_FAILED"),
        _row(2, "T_NEVER_STARTED", prior="pending"),
    ])
    monkeypatch.setattr(m.asyncpg, "connect", AsyncMock(return_value=conn))

    await m.finalize_singlestore_table_runs(
        RUN_ID, seatunnel_job_id="7", raw_terminal_status="failed",
        error_message="ORA-02391: exceeded simultaneous SESSIONS_PER_USER limit",
        table_metrics={}, started_ts=0.0,
    )

    errors = {args[-1]: args[7] for args in conn.table_run_updates()}
    assert "ORA-02391" in errors[101]
    assert errors[102].startswith("Chưa tới lượt nạp bảng này")



@pytest.mark.asyncio
async def test_a_table_live_progress_already_closed_still_leaves_its_counter(monkeypatch):
    """25/09 run #77: live progress had marked XL_XULY 'success' before the
    wave finalize ran; the finalize skipped it as settled and wrote no counter,
    so the promote gate counted the live source and refused a complete load."""
    from orchestration.assets import _singlestore_run_metrics as m

    conn = _FakeConn([_row(0, "TTS_QLSCDV_XL_XULY", prior="success")])
    monkeypatch.setattr(m.asyncpg, "connect", AsyncMock(return_value=conn))
    counter = {
        "rows_read": 21_831_479, "rows_written": 21_831_479,
        "rows_committed": 21_831_479, "sink_attributed": True,
        "source_attributed": False,
    }

    await m.finalize_singlestore_table_runs(
        RUN_ID, seatunnel_job_id="1155693919879561217",
        raw_terminal_status="success", error_message=None,
        table_metrics={"tts_qlscdv_xl_xuly_v2": counter}, started_ts=0.0,
        scope_metrics={"tts_qlscdv_xl_xuly_v2": counter},
    )

    written = [
        json.loads(args[0]) for sql, args in conn.executed
        if "transport_reconciliation" in sql
    ]
    assert written == [{"TTS_QLSCDV_XL_XULY": {
        "source_count": 21_831_479, "sink_count": 21_831_479,
        "source_attributed": False, "sink_attributed": True,
        "status": "success", "seatunnel_job_id": "1155693919879561217",
    }}]
    assert conn.table_run_updates() == []  # its row is left as live progress closed it
