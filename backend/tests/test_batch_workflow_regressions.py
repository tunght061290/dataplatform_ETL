"""Behavioral regressions for the 2026-09-14 batch workflow audit."""
import asyncio
import json
import sqlite3
import threading
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app.services.batch_failure import batch_error_message, describe_batch_failure
from app.services.codegen import source_segments as segments
from app.services.codegen.watermark_probe import classify_sample, _run_oracle_sync
from app.services.codegen.source_probe import run_oracle_probe
from app.services.codegen.split_bounds import tables_needing_bounds
from tests.test_partition_values import _table, _pipe, _oracle_conn


def test_full_load_fanout_contract_is_explicit_and_per_wave():
    from app.services.pipeline_run_service import (
        _iceberg_full_load_fanout_targets,
    )
    from orchestration.assets import seatunnel as st

    wave = json.dumps({"sink": [
        {"plugin_name": "Iceberg", "namespace": "raw", "table": "heavy",
         "data_save_mode": "APPEND_DATA"},
        {"plugin_name": "Iceberg", "namespace": "raw", "table": "heavy",
         "data_save_mode": "APPEND_DATA"},
        # Same shape but incremental: absent from full_load_targets, so it
        # must never be reset.
        {"plugin_name": "Iceberg", "namespace": "raw", "table": "tail",
         "data_save_mode": "APPEND_DATA"},
        {"plugin_name": "Iceberg", "namespace": "raw", "table": "tail",
         "data_save_mode": "APPEND_DATA"},
    ]})
    assert _iceberg_full_load_fanout_targets([wave], ["heavy"]) == ["raw.heavy"]

    cfg = st.IngestPipelineConfig(
        pipeline_id="26c9c18a-a1b9-4e08-b3ad-c15195ca9e41",
        pipeline_run_id="61ed5a2e-f24f-4a48-b050-1339b9b48856",
        seatunnel_config=wave,
        iceberg_full_load_fanout_targets=["raw.heavy"],
    )
    assert st._iceberg_fanout_targets_for_hocon(cfg, wave) == [("raw", "heavy")]
    assert st._iceberg_fanout_table_names(cfg) == ["heavy"]


def test_fanout_detection_does_not_count_sequential_waves_as_concurrent():
    from app.services.pipeline_run_service import (
        _iceberg_full_load_fanout_targets,
    )

    one_sink = json.dumps({"sink": [{
        "plugin_name": "Iceberg", "namespace": "raw", "table": "heavy",
        "data_save_mode": "APPEND_DATA",
    }]})
    assert _iceberg_full_load_fanout_targets(
        [one_sink, one_sink], ["heavy"]
    ) == []


def test_watchdog_outlives_explicit_oracle_read_timeout(monkeypatch):
    from orchestration.assets import seatunnel as st

    monkeypatch.setattr(st.settings, "SEATUNNEL_NO_PROGRESS_TIMEOUT_SEC", 1800)
    monkeypatch.setattr(st.settings, "SEATUNNEL_JOB_TIMEOUT_SEC", 345600)
    monkeypatch.setattr(st.settings, "SEATUNNEL_POLL_INTERVAL_SEC", 5)

    long_read = '\n'.join([
        '"oracle.net.READ_TIMEOUT": "3600000",',
        '"oracle.jdbc.ReadTimeout": "3600000"',
    ])
    assert st._effective_no_progress_timeout_sec(long_read) == 3660
    assert st._effective_no_progress_timeout_sec(
        '"oracle.net.READ_TIMEOUT": "600000"'
    ) == 1800
    assert st._effective_no_progress_timeout_sec("source {}") == 1800


@pytest.mark.parametrize("raw", [
    'Caused by: java.sql.SQLRecoverableException: ORA-00028: your session has been killed\n'
    'Caused by: Error : 28, Position : 1012, Sql = SELECT ' + 'private_column,' * 500,
    'Error : 28, Position : 1012, Sql = SELECT secret FROM data',
    'ORA-00028: your session has been killed',
])
def test_killed_session_summary_survives_jdbc_sql_annotation(raw):
    failure = describe_batch_failure(raw)
    assert failure.code == 'ORA-00028'
    assert failure.retryable
    assert len(failure.message()) < 300
    assert 'SELECT' not in failure.message()
    assert 'private_column' not in failure.message()
    assert batch_error_message(failure.message()) == failure.message()


def test_oracle_code_in_query_is_not_an_error_code():
    failure = describe_batch_failure("Failed parsing, Sql = SELECT 'ORA-00028' FROM t")
    assert failure.code != 'ORA-00028'
    assert not failure.retryable


def test_native_partition_strings_keep_distinct_bags():
    conn = sqlite3.connect(':memory:')
    conn.execute('CREATE TABLE t(code TEXT, value INTEGER)')
    conn.executemany('INSERT INTO t VALUES (?,?)', [('01', 1), ('1', 2), ('01', 1), ('02', 3)])
    pieces = [segments.Segment((('code', segments._decode_list_value(v)),), 1, v)
              for v in ("'01'", "'1'", "'02'")]
    read = []
    for group in segments.pack(pieces, 2):
        read.extend(conn.execute('SELECT * FROM t WHERE ' + segments.predicate_for(group)).fetchall())
    assert sorted(read) == sorted(conn.execute('SELECT * FROM t').fetchall())
    conn.close()


@pytest.mark.parametrize('value', ['99999999', '20260230', '202613', '202600'])
def test_invalid_calendar_values_do_not_become_watermarks(value):
    result = classify_sample([value])
    assert result['encoding'] == 'integer'
    assert result['grain'] is None


def test_february_28_is_not_always_month_end():
    assert classify_sample(['20260228', '20260328'])['grain'] == 'day'


def test_watermark_nulls_and_values_come_from_one_query(monkeypatch):
    calls = []
    cur = SimpleNamespace(execute=lambda sql: calls.append(sql), fetchall=lambda: [(None,), (20260901,), (None,)], close=lambda: calls.append('cursor_closed'))
    db = SimpleNamespace(cursor=lambda: cur, close=lambda: calls.append('db_closed'))
    monkeypatch.setattr('app.services.codegen.numeric_profile._connect_oracle_sync', lambda _: db)
    values, nulls = _run_oracle_sync({}, 'SELECT c FROM t WHERE ROWNUM <= 2000', 'DO NOT EXECUTE')
    assert nulls == 2 and values == [None, 20260901, None]
    assert calls == ['SELECT c FROM t WHERE ROWNUM <= 2000', 'cursor_closed', 'db_closed']
    assert 0 < db.call_timeout <= 15000


@pytest.mark.asyncio
async def test_probe_timeout_cancels_and_waits_for_cleanup():
    canceled = threading.Event()
    closed = threading.Event()
    def worker(params, *, request):
        request.db = SimpleNamespace(cancel=canceled.set)
        try:
            canceled.wait(2)
            request.checkpoint()
        finally:
            closed.set()
    with pytest.raises(TimeoutError):
        await run_oracle_probe({'host': 'probe-timeout'}, worker, timeout=.02)
    assert canceled.is_set() and closed.is_set()


@pytest.mark.asyncio
async def test_probe_cancellation_does_not_leave_a_reader_session():
    entered, canceled, closed = threading.Event(), threading.Event(), threading.Event()
    def worker(params, *, request):
        request.db = SimpleNamespace(cancel=canceled.set)
        entered.set()
        try:
            canceled.wait(2)
            request.checkpoint()
        finally:
            closed.set()
    task = asyncio.create_task(run_oracle_probe({'host': 'probe-cancel'}, worker, timeout=3))
    await asyncio.to_thread(entered.wait, 1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert canceled.is_set() and closed.is_set()


def test_small_single_native_and_explicit_bounds_skip_dictionary_query():
    pipe = _pipe()
    tables = [_table(source_table='tiny', partition_column=None),
              _table(source_table='single', reader_parallelism=1),
              _table(source_table='native', partition_values='auto:segments'),
              _table(source_table='bounded', partition_lower_bound='1', partition_upper_bound='100'),
              _table(source_table='range')]
    cols = {('QLSC', t.source_table): [{'name': 'PHANVUNG_ID', 'data_type': 'NUMBER(6,0)', 'nullable': False}] for t in tables}
    assert [t.source_table for t in tables_needing_bounds(pipe, tables, cols, {('QLSC', 'tiny'): 10})] == ['range']


@pytest.mark.asyncio
@pytest.mark.parametrize('failure', ['list', 'stop', 'duplicate'])
async def test_failed_fence_prevents_target_mutations_and_submission(monkeypatch, failure):
    from orchestration.assets import seatunnel as st
    events = []
    cfg = st.IngestPipelineConfig(pipeline_id='26c9c18a-a1b9-4e08-b3ad-c15195ca9e41',
        pipeline_run_id='61ed5a2e-f24f-4a48-b050-1339b9b48856', seatunnel_config='unused', sync_mode='full_load')
    class Client:
        async def __aenter__(self): return self
        async def __aexit__(self, *args): pass
        async def list_running_jobs(self, **kwargs):
            assert kwargs['strict'] is True
            if failure == 'list': raise RuntimeError('unreachable')
            return [{'jobId': '123', 'jobName': 'dp_pipeline_26c9c18a_' + ('61ed5a2e' if failure == 'duplicate' else 'old11111')}]
        async def stop_job_confirmed(self, job_id): raise RuntimeError('not confirmed')
    monkeypatch.setattr(st, 'SeaTunnelClient', Client)
    for name in ('mark_running', 'merge_run_metadata', 'mark_table_runs_started', 'ensure_sink_namespace', 'mark_terminal', 'mark_table_runs_terminal'):
        monkeypatch.setattr(st.db, name, AsyncMock())
    for name in ('truncate_full_load_targets', 'begin_full_load_maintenance'):
        monkeypatch.setattr(st.db, name, AsyncMock(side_effect=lambda *a, **k: events.append('mutation')))
    import orchestration.assets._range_replace as rr
    monkeypatch.setattr(rr, 'prepare', AsyncMock(side_effect=lambda *a: events.append('stage')))
    monkeypatch.setattr(st.wap, 'stage_wave', AsyncMock(side_effect=lambda *a, **k: events.append('branch')))
    monkeypatch.setattr(st, 'prepare_singlestore_targets', AsyncMock(side_effect=lambda *a: events.append('ddl')))
    ctx = SimpleNamespace(log=SimpleNamespace(info=lambda _: None, warning=lambda _: None))
    with pytest.raises(RuntimeError):
        await st._run_ingest(ctx, cfg)
    assert events == []
    if failure == 'duplicate':
        st.db.mark_terminal.assert_not_called()
    else:
        st.db.mark_terminal.assert_awaited_once()
