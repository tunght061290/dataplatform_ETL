"""Source limits met while running the SS daily pipelines on the lake (25/09).

- The numeric-profile probe of a first run opened one Oracle session per
  table at once: 15 on TTS cũ, whose account allows 5 (ORA-02391 at trigger).
- A reader placed on a SeaTunnel node without a route to the source failed
  with a generic "Socket read timed out"; it now names the unreachable source.
- The BI dictionary lookup needs ~11 s on a cold shared pool; 5 s failed it.
"""
from __future__ import annotations

import threading
import time
from types import SimpleNamespace

import pytest

from app.core.config import settings
from app.services.batch_failure import describe_batch_failure
from app.services.codegen import numeric_profile as np_svc


@pytest.mark.parametrize(
    "pool, sessions, expected",
    [(5, 5, 4), (10, "unlimited", 4), (2, None, 2), (10, 2, 1), (10, 1, 1)],
)
def test_probe_concurrency_stays_under_the_source_session_cap(pool, sessions, expected):
    extra = {} if sessions is None else {"source_sessions_per_user": sessions}
    conn = SimpleNamespace(max_pool_size=pool, extra=extra)
    assert np_svc._probe_concurrency(conn) == expected


@pytest.mark.asyncio
async def test_a_first_run_probes_at_most_the_allowed_sessions_at_once(monkeypatch):
    tables = [
        SimpleNamespace(source_schema="QLSCDV", source_table=f"T{i}", sink_table=f"t{i}",
                        sink_version=1, numeric_profile=None, id=None)
        for i in range(15)
    ]
    columns = {("QLSCDV", t.source_table): [{"name": "AMT", "data_type": "NUMBER"}] for t in tables}
    live, peak, lock = 0, 0, threading.Lock()

    def probe(_params, _owner, _table, cols):
        nonlocal live, peak
        with lock:
            live += 1
            peak = max(peak, live)
        time.sleep(0.05)
        with lock:
            live -= 1
        return {c: 5 for c in cols}

    async def no_sink(*_a):
        return {}

    monkeypatch.setattr(np_svc, "_probe_columns_sync", probe)
    monkeypatch.setattr(np_svc, "_fetch_stats_sync", lambda *_a: {})
    monkeypatch.setattr(np_svc, "fetch_sink_decimal_types", no_sink)
    monkeypatch.setattr(np_svc, "conn_params_from_connection", lambda _c: {})
    conn = SimpleNamespace(max_pool_size=5, extra={"source_sessions_per_user": 5}, db_type="oracle")
    await np_svc.ensure_numeric_profiles(conn, tables, columns, "raw")
    assert peak <= 4
    assert all(t.numeric_profile for t in tables)


def test_an_unreachable_source_is_named_not_reported_as_a_read_timeout():
    raw = (
        "JdbcConnectorException: open() failed.IO Error: The Network Adapter could not "
        "establish the connection\nCaused by: java.io.IOException: Socket read timed out, "
        "socket connect lapse 30000 ms. 10.0.0.32 1521  30000 (1/1) true\n"
        "Caused by: oracle.net.nt.TimeoutInterruptHandler$IOReadTimeoutException: Socket read timed out"
    )
    failure = describe_batch_failure(raw)
    assert failure.code == "SOURCE_UNREACHABLE" and failure.retryable
    assert "10.0.0.32:1521" in failure.summary
    # An Oracle error code still wins over the generic network pattern.
    assert describe_batch_failure("ORA-12170: TNS:Connect timeout occurred").code == "ORA-12170"


def test_the_dictionary_gate_allows_a_cold_warehouse_parse():
    assert settings.BATCH_ORACLE_DDL_TOKEN_TIMEOUT_MS >= 15000


def test_drift_gate_messages_do_not_name_singlestore():
    import inspect

    from app.services import batch_drift_service

    assert "SingleStore" not in inspect.getsource(batch_drift_service)



def test_batch_jobs_are_pinned_only_when_a_tag_filter_is_configured(monkeypatch):
    import json

    from orchestration.assets.seatunnel import apply_batch_tag_filter

    job = json.dumps({"env": {"parallelism": 2, "job.mode": "BATCH"}, "source": [], "sink": []})
    monkeypatch.setattr(settings, "SEATUNNEL_BATCH_TAG_FILTER", "")
    assert apply_batch_tag_filter(job) == job
    monkeypatch.setattr(settings, "SEATUNNEL_BATCH_TAG_FILTER", '{"dp_egress": "all_sources"}')
    pinned = json.loads(apply_batch_tag_filter(job))
    assert pinned["env"]["tag_filter"] == {"dp_egress": "all_sources"}
    assert pinned["env"]["parallelism"] == 2
    monkeypatch.setattr(settings, "SEATUNNEL_BATCH_TAG_FILTER", '["dp_egress"]')
    with pytest.raises(ValueError):
        apply_batch_tag_filter(job)
