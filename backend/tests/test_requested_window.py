"""What a run was asked to load stays readable after it finishes.

Until 01/10/2026 `update_watermark` overwrote each window's `hi` with the
target's MAX — also for the run's failed tables, from older state — so a
backfilled day read as "that day up to today", and a retry replaying it
reloaded the wrong range.
"""
import json
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch
from uuid import uuid4
from zoneinfo import ZoneInfo

import pytest

from app.services.batch_run_contract import requested_window

VN = ZoneInfo("Asia/Ho_Chi_Minh")
T2 = "{{ to_yyyymmdd(run_date_offset(days=-2)) }}"


@pytest.mark.asyncio
async def test_the_window_keeps_the_request_and_only_successful_tables_complete():
    from orchestration.assets import _pipeline_run_db as db

    conn = MagicMock()
    conn.fetchrow = AsyncMock(return_value={
        "sink_database": "lake", "sink_schema": "lake", "sink_table": "A",
        "sync_mode": "incremental", "watermark_column": "DAY_KEY",
        "last_sync_state": {"tables": {
            "A": {"last_watermark": "20260929"}, "B": {"last_watermark": "20260929"},
        }},
    })
    # Only A succeeded in this run; B failed.
    conn.fetch = AsyncMock(return_value=[{
        "sink_table": "A", "sink_version": 1, "watermark_column": "DAY_KEY",
        "sync_mode": "incremental",
    }])
    window = {"mode": "incremental", "watermark_column": "DAY_KEY", "lower_inclusive": True}
    # Only the windows are read: the rest of the run's metadata is never
    # rewritten from a copy (its table jobs may be writing it meanwhile).
    conn.fetchval = AsyncMock(return_value={
        "A": {**window, "lo": "20251231", "hi": "20251231"},
        "B": {**window, "lo": "20251231", "hi": "20251231"},
    })
    conn.execute = AsyncMock()
    conn.close = AsyncMock()
    with patch.object(db, "asyncpg") as pg, patch.object(
        db, "_read_max_watermark", AsyncMock(return_value=("20260929", None))
    ):
        pg.connect = AsyncMock(return_value=conn)
        await db.update_watermark(str(uuid4()), 10, run_id=str(uuid4()))

    assert "metadata->'ingest_windows'" in conn.fetchval.await_args.args[0]
    [merge] = [
        call for call in conn.execute.await_args_list
        if "UPDATE pipeline_runs" in str(call.args[0])
    ]
    assert "'{ingest_windows}'" in merge.args[0] and "||" in merge.args[0]
    written = json.loads(merge.args[1])
    assert (written["A"]["lo"], written["A"]["hi"]) == ("20251231", "20251231")
    assert written["A"]["committed_max"] == "20260929" and "completed_at" in written["A"]
    # B failed: its window is not in the merge, so it stays as requested.
    assert "B" not in written


def _table(**extra):
    return SimpleNamespace(
        id=uuid4(), sink_table="A", watermark_column="DAY_KEY", watermark_initial=T2, **extra
    )


def _run(window=None, request=None, run_date=None, created=None):
    metadata = {"ingest_windows": {"A": window} if window else {}}
    if request:
        metadata["trigger_request"] = request
    if run_date:
        metadata["run_date"] = run_date
    return SimpleNamespace(run_metadata=metadata, created_at=created or datetime(2026, 9, 30, 3, 31, tzinfo=VN))


def test_a_reload_request_is_its_own_range():
    table = _table()
    run = _run(
        window={"mode": "incremental", "lo": "20251231", "hi": "20260929",
                "lower_inclusive": True, "completed_at": "x"},
        request={"backfill_tables": [{"table_id": str(table.id), "backfill_from": "20251231",
                                      "backfill_to": "20251231"}]},
    )
    assert requested_window(run, table) == ("20251231", "20251231")
    pipeline_wide = _run(request={"backfill_from": "20260101", "backfill_to": None})
    assert requested_window(pipeline_wide, table) == ("20260101", "20260101")


def test_a_window_recorded_since_the_fix_is_read_as_recorded():
    window = {"mode": "incremental", "lo": "20260928", "hi": "20260928",
              "lower_inclusive": True, "completed_at": "x", "committed_max": "20260929"}
    assert requested_window(_run(window=window), _table()) == ("20260928", "20260928")
    unfinished = {**window}
    unfinished.pop("completed_at"), unfinished.pop("committed_max")
    assert requested_window(_run(window=unfinished), _table()) == ("20260928", "20260928")


def test_a_window_overwritten_before_the_fix_is_re_cut_from_its_slice():
    legacy = {"mode": "incremental", "lo": "20260928", "hi": "20261231",
              "lower_inclusive": True, "completed_at": "x"}
    assert requested_window(_run(window=legacy, run_date="2026-09-30"), _table()) == (
        "20260928", "20260928",
    )
    # No run_date recorded: the day the run was created, in app time.
    assert requested_window(_run(window=legacy), _table()) == ("20260928", "20260928")
    # The re-cut slice must start where the run did, or nothing is replayed.
    assert requested_window(_run(window=legacy, run_date="2026-10-05"), _table()) is None
    # A literal start (first load, open-ended) has nothing to re-cut.
    literal = SimpleNamespace(
        id=uuid4(), sink_table="A", watermark_column="DAY_KEY", watermark_initial="20250101",
    )
    assert requested_window(_run(window=legacy), literal) is None


def test_a_cursor_window_has_no_fixed_range():
    cursor = {"mode": "incremental", "lo": "2026-09-29 00:00:00", "hi": None,
              "lower_inclusive": False}
    assert requested_window(_run(window=cursor), _table()) is None
