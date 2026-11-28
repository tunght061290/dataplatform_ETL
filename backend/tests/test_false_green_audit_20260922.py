"""Regressions for the paths that reported success they had not earned.

Every test here reproduces a defect found in the 2026-09-22 batch/CDC audit.
They share one shape: a check, a probe or a lifecycle guard that could be
skipped, and a surface that went green anyway. Grouped by the audit's finding
ids so a failure points straight at what it is protecting.

The point of pinning them together is that they are one class of bug. Nothing
here is about a load going wrong; it is about the platform not being able to
tell that it had. A green surface over an unverified target costs more than a
red one over a broken target, because nobody goes looking.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch
from uuid import uuid4

import pytest



# ── F09 — a reconciliation must log the verdict it returned ──────────────









# ── F05 — history completeness needs evidence about that table ───────────















# ── F02 — a cursor that was not committed is not a success ───────────────

@pytest.mark.asyncio
async def test_watermark_probe_failure_is_raised_not_swallowed():
    """The error was recorded and the function returned normally, so the
    orchestrator's `except` never fired and the run went terminal `success`."""
    from orchestration.assets import _pipeline_run_db as db

    pipeline_id, run_id = str(uuid4()), str(uuid4())
    conn = MagicMock()
    conn.fetchrow = AsyncMock(
        return_value={
            "sink_database": "lake",
            "sink_schema": "lake",
            "sink_table": "ORA_S_T",
            "sync_mode": "incremental",
            "watermark_column": "UPDATED_AT",
            # The cursor as it stood before this run: the next window is
            # `> 10`, and rows past it landed even though MAX() could not be
            # read back.
            "last_sync_state": {"tables": {"ORA_S_T": {"last_watermark": "10"}}},
        }
    )
    conn.fetch = AsyncMock(
        return_value=[
            {
                "sink_table": "ORA_S_T",
                "sink_version": 1,
                "watermark_column": "UPDATED_AT",
                "sync_mode": "incremental",
            }
        ]
    )
    conn.fetchval = AsyncMock(return_value={})
    conn.execute = AsyncMock()
    conn.close = AsyncMock()

    with patch.object(db, "asyncpg") as pg, patch.object(
        db,
        "_read_max_watermark",
        AsyncMock(return_value=(None, "Lost connection to SingleStore")),
    ):
        pg.connect = AsyncMock(return_value=conn)
        with pytest.raises(db.WatermarkNotCommittedError):
            await db.update_watermark(pipeline_id, 100, run_id=run_id)

    # Durable before it raises: the operator has to be able to see which table
    # is short, and the next planner reads this to force the cleanup.
    written = [
        call.args[1] for call in conn.execute.await_args_list
        if "last_sync_state" in str(call.args[0])
    ]
    assert written and "watermark_error" in written[0]


def test_planner_forces_cleanup_when_the_cursor_never_committed():
    """A successful table run normally means no delete is needed. Not here:
    rows above the stored cursor did land, so reloading from it duplicates."""
    from app.services.pipeline_run_service import _sinks_with_uncommitted_cursor

    pipe = SimpleNamespace(
        sink_table=None,
        last_sync_state={
            "tables": {
                "ORA_S_OK": {"last_watermark": "30"},
                "ORA_S_BAD": {"last_watermark": "10", "watermark_error": "boom"},
            }
        },
    )
    assert _sinks_with_uncommitted_cursor(pipe) == {"ORA_S_BAD"}


# ── F01 — the generic routes are the batch lifecycle, not every lifecycle ─



@pytest.mark.asyncio
async def test_generic_delete_refuses_while_a_run_is_in_flight():
    """Cascade removes the run rows; it does not stop the writer."""
    from app.core.exceptions import ConflictException
    from app.services.pipeline_service import PipelineService

    svc = PipelineService.__new__(PipelineService)
    svc.pipe_repo = SimpleNamespace(
        session=SimpleNamespace(
            execute=AsyncMock(
                return_value=SimpleNamespace(
                    first=lambda: SimpleNamespace(id=uuid4(), status="running")
                )
            )
        )
    )
    with pytest.raises(ConflictException):
        await svc._assert_no_inflight_run(
            SimpleNamespace(id=uuid4(), name="batch_x"), "xoá"
        )


def test_batch_trigger_rejects_a_non_batch_pipeline():
    import inspect

    from app.services.pipeline_run_service import PipelineRunService

    source = inspect.getsource(PipelineRunService.enqueue)
    assert 'ptype != "batch"' in source


# ── F06/F08 — one executor, and a job id recorded the moment it exists ────

# The claim, the one-executor guarantee, per-job recording and pipeline
# scoping are now tested against the real database with two sessions in
# `test_cdc_operations_20260923.py` (claims race, lease takeover, crash on the
# second submit, orphaned job by name). What stays here is the scoping rule,
# which is a property of the query itself.








# ── F04 — publish is two renames, so recovery must know all three states ──

def test_promote_finishes_a_swap_that_died_between_the_renames():
    """base gone, backup and candidate present: the worst reachable state.

    It used to hit the "backup already exists" refusal, which left the serving
    name missing and required a human. The swap is completable, and idempotent.
    """
    import inspect

    from orchestration.assets import _schema_rebuild

    source = inspect.getsource(_schema_rebuild._promote_one)
    recovery = "if base not in objects and candidate in objects and backup in objects:"
    refusal = 'raise RuntimeError(\n            f"Backup {backup} đã tồn tại'
    assert recovery in source
    assert source.index(recovery) < source.index(refusal), (
        "mid-swap recovery has to be tried before the manual-inspection refusal"
    )






# ── redeploy must stop every writer it is about to replace ────────────────







# ── CDC count tolerance is not a match ───────────────────────────────────





# ── resume/redeploy keep the slot layout the pipeline runs with ──────────

def _t(name):
    return {"source_schema": "S", "source_table": name, "sink_table": f"S_{name}"}






# ── Lake StarRocks port (25/09) ───────────────────────────────────────────
# The batch half of this audit is ported and must pass. The CDC half tests
# the durable table-set operations and evidence-based reconciliation of SS
# 19b7884 (migrations 126/127), which the lake has not taken yet; they are
# skipped by name, not deleted, so porting that commit turns them back on.

def test_batch_count_has_no_tolerance():
    from app.services.reconciliation_service import _Probe, _classify_full

    pipe = SimpleNamespace(pipeline_type="batch", cdc_tolerance_seconds=300)
    assert _classify_full(pipe, None, _Probe(10), _Probe(9), "count") == "UNMATCH"
