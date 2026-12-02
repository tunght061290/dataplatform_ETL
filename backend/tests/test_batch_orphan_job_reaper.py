"""Tests for orphan batch SeaTunnel job prevention and reaping (2026-12-02).

Covers the live incident (`BSS_DAILY_FULLLOAD_QLSC_V_CEM` #180, #187, #188):
- Slow OracleCatalog metadata probe during submit caused `BATCH_SUBMIT_UNCONFIRMED`.
- SeaTunnel still created the job minutes later while `pipeline_runs` was already
  `failed` (or while sibling tables of a multi-table run kept running).
- Neither `orphan_run_sweeper` nor `cdc_orphan_job_reaper` reaped those orphans.
"""
import asyncio
import uuid
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from sqlalchemy import text

from app.integrations.seatunnel_client import SeaTunnelClient, SeaTunnelClientError
from orchestration.assets import seatunnel as st
from orchestration.sensors import batch_orphan_job_reaper as reaper
from orchestration.sensors.orphan_run_sweeper import _run_named_job_ids

PIPE_A = "26c9c18a-a1b9-4e08-b3ad-c15195ca9e41"
RUN_188 = "907bdcd0-1111-4444-8888-000000000188"
RUN_189 = "49691505-2222-4444-8888-000000000189"


@pytest.mark.parametrize(
    "name,expected",
    [
        (f"dp_pipeline_{PIPE_A[:8]}_{RUN_188[:8]}", (PIPE_A[:8], RUN_188[:8])),
        (f"dp_pipeline_{PIPE_A[:8]}_{RUN_188[:8]}_p3", (PIPE_A[:8], RUN_188[:8])),
        (f"dp_pipeline_{PIPE_A[:8]}_{RUN_188[:8]}_w2", (PIPE_A[:8], RUN_188[:8])),
        (f"dp_pipeline_{PIPE_A[:8]}_{RUN_188[:8]}_w2_p4", (PIPE_A[:8], RUN_188[:8])),
        ("cdc_b_BSS", None),
        ("cdc_a_BSS", None),
        ("bulk-abc-123", None),
        ("resync-26c9c18a-tbl", None),
        ("pipeline_BSS_DAILY_FULLLOAD_QLSC_V_CEM", None),
        ("dp_pipeline_nothex00_907bdcd0", None),
        ("dp_pipeline_26c9c18a_907bdcd0_custom", None),
        ("", None),
    ],
)
def test_parse_batch_job_name(name, expected):
    assert reaper.parse_batch_job_name(name) == expected


def test_classifier_reaps_failed_188_while_preserving_active_189_and_cdc():
    running = [
        {
            "jobId": "1180338563993042945",
            "jobName": f"dp_pipeline_{PIPE_A[:8]}_{RUN_188[:8]}",
            "jobStatus": "RUNNING",
        },
        {
            "jobId": "1180338563993108481",
            "jobName": f"dp_pipeline_{PIPE_A[:8]}_{RUN_189[:8]}",
            "jobStatus": "RUNNING",
        },
        {
            "jobId": "9999999999999999999",
            "jobName": "cdc_b_BSS",
            "jobStatus": "RUNNING",
        },
    ]
    db_rows = [
        {
            "pipe8": PIPE_A[:8],
            "run8": RUN_188[:8],
            "status": "failed",
            "finished_age_sec": 49.0,
            "abandoned_jobs": None,
        },
        {
            "pipe8": PIPE_A[:8],
            "run8": RUN_189[:8],
            "status": "running",
            "finished_age_sec": None,
            "abandoned_jobs": None,
        },
    ]

    plan = reaper.classify_running_batch_jobs(running, db_rows, set())
    assert plan["batch_checked"] == 2
    assert [x["job_id"] for x in plan["to_reap"]] == ["1180338563993042945"]
    assert plan["to_reap"][0]["reason"] == "run_terminal:failed"
    assert plan["grace"] == 0


@pytest.mark.parametrize(
    "status", ["running", "queued", "pending", "waiting_source", "canceling"]
)
def test_classifier_never_reaps_non_terminal_runs(status):
    running = [
        {
            "jobId": "100",
            "jobName": f"dp_pipeline_{PIPE_A[:8]}_{RUN_189[:8]}_w2",
            "jobStatus": "RUNNING",
        }
    ]
    db_rows = [
        {
            "pipe8": PIPE_A[:8],
            "run8": RUN_189[:8],
            "status": status,
            "finished_age_sec": None,
            "abandoned_jobs": None,
        }
    ]
    plan = reaper.classify_running_batch_jobs(running, db_rows, {"100"})
    assert plan["to_reap"] == []


def test_classifier_reaps_only_abandoned_wave_inside_active_multitable_run():
    w1 = f"dp_pipeline_{PIPE_A[:8]}_{RUN_189[:8]}_w1"
    w2 = f"dp_pipeline_{PIPE_A[:8]}_{RUN_189[:8]}_w2"
    w3_p1 = f"dp_pipeline_{PIPE_A[:8]}_{RUN_189[:8]}_w3_p1"
    running = [
        {"jobId": "j1", "jobName": w1, "jobStatus": "RUNNING"},
        {"jobId": "j2", "jobName": w2, "jobStatus": "RUNNING"},
        {"jobId": "j3", "jobName": w3_p1, "jobStatus": "RUNNING"},
    ]
    db_rows = [
        {
            "pipe8": PIPE_A[:8],
            "run8": RUN_189[:8],
            "status": "running",
            "finished_age_sec": None,
            "abandoned_jobs": {w2: {"reason": "submit_unconfirmed"}},
        }
    ]

    plan = reaper.classify_running_batch_jobs(running, db_rows, set())
    assert [x["job_id"] for x in plan["to_reap"]] == ["j2"]
    assert plan["to_reap"][0]["reason"] == "abandoned_submit"


def test_classifier_respects_terminal_grace_window():
    running = [
        {
            "jobId": "j-just-done",
            "jobName": f"dp_pipeline_{PIPE_A[:8]}_{RUN_188[:8]}",
            "jobStatus": "RUNNING",
        }
    ]
    db_rows = [
        {
            "pipe8": PIPE_A[:8],
            "run8": RUN_188[:8],
            "status": "success",
            "finished_age_sec": 3.0,
            "abandoned_jobs": None,
        }
    ]
    plan = reaper.classify_running_batch_jobs(running, db_rows, set())
    assert plan["to_reap"] == []
    assert plan["grace"] == 1

    db_rows[0]["finished_age_sec"] = reaper.TERMINAL_GRACE_SEC + 1
    plan2 = reaper.classify_running_batch_jobs(running, db_rows, set())
    assert [x["job_id"] for x in plan2["to_reap"]] == ["j-just-done"]


def test_classifier_skips_inactive_seatunnel_statuses():
    running = [
        {
            "jobId": "j-fin",
            "jobName": f"dp_pipeline_{PIPE_A[:8]}_{RUN_188[:8]}",
            "jobStatus": "FINISHED",
        },
        {
            "jobId": "j-canc",
            "jobName": f"dp_pipeline_{PIPE_A[:8]}_{RUN_188[:8]}_w2",
            "jobStatus": "CANCELING",
        },
    ]
    db_rows = [
        {
            "pipe8": PIPE_A[:8],
            "run8": RUN_188[:8],
            "status": "failed",
            "finished_age_sec": 300.0,
            "abandoned_jobs": None,
        }
    ]
    plan = reaper.classify_running_batch_jobs(running, db_rows, set())
    assert plan["batch_checked"] == 0
    assert plan["to_reap"] == []


def test_classifier_requires_two_strikes_for_missing_db_row():
    running = [
        {
            "jobId": "j-gone",
            "jobName": f"dp_pipeline_{PIPE_A[:8]}_{RUN_188[:8]}",
            "jobStatus": "RUNNING",
        }
    ]
    tick1 = reaper.classify_running_batch_jobs(running, [], set())
    assert tick1["to_reap"] == []
    assert tick1["grace"] == 1
    assert tick1["next_unknown_seen"] == {"j-gone"}

    tick2 = reaper.classify_running_batch_jobs(running, [], tick1["next_unknown_seen"])
    assert [x["job_id"] for x in tick2["to_reap"]] == ["j-gone"]
    assert tick2["to_reap"][0]["reason"] == "run_missing_2strike"


@pytest.mark.asyncio
async def test_lookup_sql_and_abandoned_merge_on_real_postgres(db_session):
    cid = uuid.uuid4()
    pid = uuid.uuid4()
    rid_failed = uuid.uuid4()
    rid_running = uuid.uuid4()
    await db_session.execute(
        text(
            """
            INSERT INTO connections
                (id, name, slug, sink_table_prefix, db_type, host, port,
                 database_name, username, ssl_enabled, conn_timeout,
                 max_pool_size, roles)
            VALUES (:id, :name, :slug, :slug, 'postgresql', 'h', 5432, 'd',
                    'u', false, 30, 10, ARRAY['source'])
            """
        ),
        {"id": str(cid), "name": f"reap-{cid.hex[:8]}", "slug": f"rp{cid.hex[:8]}"},
    )
    await db_session.execute(
        text(
            """
            INSERT INTO pipelines
                (id, name, source_connection_id, source_table,
                 sink_table, sync_mode, status)
            VALUES (:id, :name, :conn, 't', :sink, 'full_load', 'active')
            """
        ),
        {
            "id": str(pid),
            "name": f"reap-pipe-{pid.hex[:8]}",
            "conn": str(cid),
            "sink": f"sink_{pid.hex[:8]}",
        },
    )
    finished_ago = datetime.now(timezone.utc) - timedelta(seconds=90)
    await db_session.execute(
        text(
            """
            INSERT INTO pipeline_runs
                (id, pipeline_id, run_number, status, triggered_by,
                 started_at, finished_at, created_at)
            VALUES
                (:r1, :pid, 1, 'failed', 'manual', :fin, :fin, :fin),
                (:r2, :pid, 2, 'running', 'auto_retry', NOW(), NULL, NOW())
            """
        ),
        {"r1": str(rid_failed), "r2": str(rid_running), "pid": str(pid), "fin": finished_ago},
    )

    j_w1 = f"dp_pipeline_{str(pid)[:8]}_{str(rid_running)[:8]}_w1"
    j_w2 = f"dp_pipeline_{str(pid)[:8]}_{str(rid_running)[:8]}_w2"
    for jname in (j_w1, j_w2):
        await db_session.execute(
            text(
                """
                UPDATE pipeline_runs
                SET metadata = jsonb_set(
                    COALESCE(metadata, '{}'::jsonb),
                    '{abandoned_seatunnel_jobs}',
                    COALESCE(metadata->'abandoned_seatunnel_jobs', '{}'::jsonb) || CAST(:entry AS jsonb),
                    true
                )
                WHERE id = :rid
                """
            ),
            {"entry": f'{{"{jname}": {{"reason": "submit_unconfirmed"}}}}', "rid": str(rid_running)},
        )

    res = await db_session.execute(
        reaper._LOOKUP_RUNS_SQL,
        {"pipe8s": [str(pid)[:8]], "run8s": [str(rid_failed)[:8], str(rid_running)[:8]]},
    )
    rows = [dict(r) for r in res.mappings().all()]
    assert len(rows) == 2

    running = [
        {"jobId": "st-failed", "jobName": f"dp_pipeline_{str(pid)[:8]}_{str(rid_failed)[:8]}", "jobStatus": "RUNNING"},
        {"jobId": "st-w1", "jobName": j_w1, "jobStatus": "RUNNING"},
        {"jobId": "st-w2", "jobName": j_w2, "jobStatus": "RUNNING"},
        {"jobId": "st-w3", "jobName": f"dp_pipeline_{str(pid)[:8]}_{str(rid_running)[:8]}_w3", "jobStatus": "RUNNING"},
    ]
    plan = reaper.classify_running_batch_jobs(running, rows, set())
    assert {x["job_id"] for x in plan["to_reap"]} == {"st-failed", "st-w1", "st-w2"}


def test_seatunnel_client_uses_fast_connect_and_long_submit_read_timeout():
    captured = {}

    class DummyAsyncClient:
        async def post(self, url, **kwargs):
            captured["timeout"] = kwargs["timeout"]
            return SimpleNamespace(status_code=200, json=lambda: {"jobId": "42"})

        async def aclose(self):
            return None

    client = SeaTunnelClient(
        base_url="http://seatunnel:5801", timeout=10.0, submit_timeout=900.0
    )
    client._client = DummyAsyncClient()
    jid = asyncio.run(client.submit_job("{}", "dp_pipeline_11111111_22222222"))
    assert jid == "42"
    t = captured["timeout"]
    assert isinstance(t, httpx.Timeout)
    assert t.connect == 10.0
    assert t.read == 900.0


@pytest.mark.asyncio
async def test_submit_job_pumps_heartbeat_during_slow_submit(monkeypatch):
    beats = []
    monkeypatch.setattr(st, "_SUBMIT_HEARTBEAT_INTERVAL_SEC", 0.02)
    monkeypatch.setattr(
        st.db, "update_heartbeat", AsyncMock(side_effect=lambda rid: beats.append(rid))
    )

    class SlowClient:
        async def submit_job(self, hocon, job_name):
            await asyncio.sleep(0.07)
            return "job-777"

    cfg = SimpleNamespace(pipeline_id=PIPE_A, pipeline_run_id=RUN_189)
    ctx = SimpleNamespace(log=SimpleNamespace(warning=lambda *_: None))
    jid = await st._submit_job(ctx, cfg, SlowClient(), "{}", "dp_pipeline_26c9c18a_49691505")
    assert jid == "job-777"
    assert len(beats) >= 2


@pytest.mark.asyncio
async def test_cleanup_unconfirmed_submit_records_and_stops_immediate_orphan(monkeypatch):
    recorded = []
    stopped = []
    monkeypatch.setattr(
        st.db,
        "record_abandoned_seatunnel_job",
        AsyncMock(side_effect=lambda rid, jn, **kw: recorded.append((rid, jn))),
    )

    class Client:
        async def list_running_jobs(self):
            return [
                {"jobId": "orphan-1", "jobName": f"dp_pipeline_{PIPE_A[:8]}_{RUN_188[:8]}_w2"},
                {"jobId": "sibling-1", "jobName": f"dp_pipeline_{PIPE_A[:8]}_{RUN_188[:8]}_w1"},
            ]

        async def stop_job(self, jid):
            stopped.append(jid)

    cfg = SimpleNamespace(pipeline_id=PIPE_A, pipeline_run_id=RUN_188)
    ctx = SimpleNamespace(log=SimpleNamespace(warning=lambda *_: None))
    await st._cleanup_unconfirmed_submit(
        ctx, cfg, Client(), f"dp_pipeline_{PIPE_A[:8]}_{RUN_188[:8]}_w2"
    )
    assert recorded == [(RUN_188, f"dp_pipeline_{PIPE_A[:8]}_{RUN_188[:8]}_w2")]
    assert stopped == ["orphan-1"]


@pytest.mark.asyncio
async def test_fence_recognizes_wave_and_part_suffixes_of_this_run():
    stopped = []

    class Client:
        async def list_running_jobs(self, **kw):
            return [
                {"jobId": "1", "jobName": f"dp_pipeline_{PIPE_A[:8]}_{RUN_189[:8]}_w2"},
            ]

        async def stop_job_confirmed(self, jid):
            stopped.append(jid)

    cfg = SimpleNamespace(pipeline_id=PIPE_A, pipeline_run_id=RUN_189)
    ctx = SimpleNamespace(log=SimpleNamespace(warning=lambda *_: None))
    with pytest.raises(st.BatchRunAlreadyActive):
        await st._fence_stale_pipeline_jobs(
            ctx, Client(), cfg, f"dp_pipeline_{PIPE_A[:8]}_{RUN_189[:8]}"
        )
    assert stopped == []


def test_sweeper_run_named_job_ids_finds_plain_wave_and_part_jobs():
    running = [
        {"jobId": "1", "jobName": f"dp_pipeline_{PIPE_A[:8]}_{RUN_188[:8]}"},
        {"jobId": "2", "jobName": f"dp_pipeline_{PIPE_A[:8]}_{RUN_188[:8]}_w2"},
        {"jobId": "3", "jobName": f"dp_pipeline_{PIPE_A[:8]}_{RUN_188[:8]}_w2_p3"},
        {"jobId": "4", "jobName": f"dp_pipeline_{PIPE_A[:8]}_{RUN_188[:8]}_p1"},
        {"jobId": "5", "jobName": f"dp_pipeline_{PIPE_A[:8]}_{RUN_189[:8]}"},
        {"jobId": "6", "jobName": f"dp_pipeline_{RUN_188[:8]}_{RUN_189[:8]}"},
        {"jobId": "7", "jobName": "cdc_b_BSS"},
    ]
    assert _run_named_job_ids(running, [RUN_188]) == ["1", "2", "3", "4"]


@pytest.mark.asyncio
async def test_reap_once_preserves_2strike_state_when_seatunnel_unreachable(monkeypatch):
    reaper._unknown_orphan_seen_prev = {"keep-me"}

    class BrokenClient:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return None

        async def list_running_jobs(self, *, strict=False):
            assert strict is True
            raise SeaTunnelClientError("unreachable")

    monkeypatch.setattr(reaper, "SeaTunnelClient", BrokenClient)
    with pytest.raises(SeaTunnelClientError):
        await reaper._reap_once()
    assert reaper._unknown_orphan_seen_prev == {"keep-me"}
    reaper._unknown_orphan_seen_prev = set()


def test_batch_orphan_job_reaper_registered_in_dagster_definitions():
    from orchestration.definitions import defs

    sensor_names = {s.name for s in (defs.sensors or [])}
    assert "batch_orphan_job_reaper" in sensor_names
