"""Iceberg write-audit-publish against Postgres: intent rows and post-mortem.

The intent row is what makes a crash between fork and publish recoverable, and
post-mortem must judge a staged table on its branch — `main` is deliberately
untouched until publish, so judging `main` would fail every staged full load.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

import asyncpg
import pytest

from app.services.pipeline_postmortem_service import PipelinePostmortemService
from orchestration.assets import _iceberg_publish_intents as intents
from tests.test_pipeline_postmortem import (  # noqa: F401 — fixtures
    _asyncpg_dsn,
    _fetch_table_runs,
    _install_fake_catalog,
    _mk_run_with_table_runs,
    conn_record,
    pipe_with_tables,
)
from tests.test_iceberg_wap_20260925 import _BranchTable, _Snap


async def _intent_rows(run_id: str) -> list[dict]:
    conn = await asyncpg.connect(_asyncpg_dsn())
    try:
        return [dict(r) for r in await conn.fetch(
            "SELECT base_table, phase, candidate_table FROM batch_publish_intents "
            "WHERE run_id=$1::uuid ORDER BY base_table", run_id,
        )]
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_one_open_intent_per_table_and_redelivery_reopens_it(pipe_with_tables):
    pipe, tables = pipe_with_tables
    run_id = await _mk_run_with_table_runs(
        pipe, tables, started_at=datetime.now(timezone.utc)
    )
    first = await intents.upsert(run_id, "raw", "orders", branch="b1", tag="t1",
                                 detail={"kind": "full"})
    again = await intents.upsert(run_id, "raw", "orders", branch="b1", tag="t1",
                                 detail={"kind": "full", "attempt": 2})
    assert first == again
    other_run = await _mk_run_with_table_runs(
        pipe, tables, started_at=datetime.now(timezone.utc)
    )
    with pytest.raises(intents.IntentConflict, match="đang được run"):
        await intents.upsert(other_run, "raw", "orders", branch="b2", tag="t2",
                             detail={"kind": "full"})
    await intents.set_phase(first, "resolved")
    await intents.upsert(other_run, "raw", "orders", branch="b2", tag="t2",
                         detail={"kind": "full"})
    assert [r["phase"] for r in await _intent_rows(run_id)] == ["resolved"]
    assert [r["phase"] for r in await _intent_rows(other_run)] == ["pending"]


@pytest.mark.asyncio
async def test_orphaned_intents_are_only_those_of_finished_runs(pipe_with_tables):
    pipe, tables = pipe_with_tables
    alive = await _mk_run_with_table_runs(
        pipe, tables, started_at=datetime.now(timezone.utc), run_status="running",
    )
    dead = await _mk_run_with_table_runs(
        pipe, tables, started_at=datetime.now(timezone.utc), run_status="failed",
    )
    await intents.upsert(alive, "raw", "customers", branch="b", tag="", detail={})
    await intents.upsert(dead, "raw", "products", branch="b", tag="", detail={})
    orphaned = {r["base_table"] for r in await intents.orphaned(0)}
    assert "products" in orphaned and "customers" not in orphaned
    assert not {r["base_table"] for r in await intents.orphaned(3600)} & {"products"}


@pytest.mark.asyncio
async def test_demote_fails_a_success_that_was_not_published(pipe_with_tables):
    pipe, tables = pipe_with_tables
    run_id = await _mk_run_with_table_runs(
        pipe, tables, started_at=datetime.now(timezone.utc)
    )
    conn = await asyncpg.connect(_asyncpg_dsn())
    try:
        await conn.execute(
            "UPDATE pipeline_table_runs SET status='success' WHERE run_id=$1::uuid", run_id
        )
    finally:
        await conn.close()
    assert await intents.demote(run_id, ["ORDERS"], status="failed", message="không publish") == 1
    by_table = {r["sink_table"]: r for r in await _fetch_table_runs(run_id)}
    assert by_table["orders"]["status"] == "failed"
    assert by_table["orders"]["error_message"] == "không publish"
    assert by_table["customers"]["status"] == "success"


@pytest.mark.asyncio
async def test_postmortem_judges_a_staged_table_on_its_branch(monkeypatch, pipe_with_tables):
    pipe, tables = pipe_with_tables
    started = datetime.now(timezone.utc) - timedelta(minutes=2)
    run_id = await _mk_run_with_table_runs(pipe, tables, started_at=started)
    stale = int((started - timedelta(days=1)).timestamp() * 1000)
    fresh = int((started + timedelta(seconds=30)).timestamp() * 1000)
    staged = _BranchTable(
        [_Snap(1, None, {"total-records": "900"}, stale), _Snap(2, 1, {}, fresh),
         _Snap(3, 2, {"added-records": "70"}, fresh)],
        {"main": 1, "br": 3},
    )
    fresh_main = _BranchTable([_Snap(9, None, {"total-records": "5"}, fresh)], {"main": 9})
    _install_fake_catalog(monkeypatch, {
        ("raw", "orders"): staged, ("raw", "customers"): fresh_main,
        ("raw", "products"): fresh_main,
    })
    intent_id = await intents.upsert(run_id, "raw", "orders", branch="br", tag="",
                                     detail={"kind": "full"})
    await intents.merge_detail(intent_id, {"fork_snapshot_id": 2, "base_snapshot_id": 1})

    service = PipelinePostmortemService(_asyncpg_dsn())
    # One finished wave: only its table is judged.
    await service.evaluate_run(run_id, raw_terminal_status="success", only_sink_tables=["ORDERS"])
    by_table = {r["sink_table"]: r for r in await _fetch_table_runs(run_id)}
    assert (by_table["orders"]["status"], by_table["orders"]["rows_written"]) == ("success", 70)
    assert by_table["customers"]["status"] == "running"

    await service.evaluate_run(run_id, raw_terminal_status="success")
    by_table = {r["sink_table"]: r for r in await _fetch_table_runs(run_id)}
    assert by_table["customers"]["status"] == "success"
    assert by_table["customers"]["rows_written"] == 5


@pytest.mark.asyncio
async def test_live_refresh_never_greens_a_staged_table_early(monkeypatch, pipe_with_tables):
    pipe, tables = pipe_with_tables
    started = datetime.now(timezone.utc) - timedelta(minutes=2)
    run_id = await _mk_run_with_table_runs(pipe, tables, started_at=started)
    fresh = int((started + timedelta(seconds=30)).timestamp() * 1000)
    fresh_main = _BranchTable([_Snap(9, None, {"total-records": "5"}, fresh)], {"main": 9})
    _install_fake_catalog(monkeypatch, {
        ("raw", t): fresh_main for t in ("orders", "customers", "products")
    })
    intent_id = await intents.upsert(run_id, "raw", "orders", branch="br", tag="",
                                     detail={"kind": "full"})
    await intents.merge_detail(intent_id, {"fork_snapshot_id": 2})
    await PipelinePostmortemService(_asyncpg_dsn()).refresh_committed_tables(run_id)
    by_table = {r["sink_table"]: r["status"] for r in await _fetch_table_runs(run_id)}
    assert by_table == {"customers": "success", "orders": "running", "products": "success"}


@pytest.mark.asyncio
async def test_postmortem_leaves_a_staged_table_of_an_unfinished_job_alone(
    monkeypatch, pipe_with_tables,
):
    pipe, tables = pipe_with_tables
    started = datetime.now(timezone.utc) - timedelta(minutes=2)
    run_id = await _mk_run_with_table_runs(pipe, tables, started_at=started)
    fresh = int((started + timedelta(seconds=30)).timestamp() * 1000)
    fresh_main = _BranchTable([_Snap(9, None, {"total-records": "5"}, fresh)], {"main": 9})
    _install_fake_catalog(monkeypatch, {
        ("raw", t): fresh_main for t in ("orders", "customers", "products")
    })
    intent_id = await intents.upsert(run_id, "raw", "orders", branch="br", tag="",
                                     detail={"kind": "full"})
    await intents.merge_detail(intent_id, {"fork_snapshot_id": 2})
    await PipelinePostmortemService(_asyncpg_dsn()).evaluate_run(
        run_id, raw_terminal_status="canceled", fallback_error="Canceled by user",
    )
    by_table = {r["sink_table"]: r["status"] for r in await _fetch_table_runs(run_id)}
    assert by_table["orders"] == "running"  # abandon_staged labels it next
