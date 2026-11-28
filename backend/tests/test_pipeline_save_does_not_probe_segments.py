"""Saving a pipeline does not ask the source for read segments; a run does.

02/11/2026 (SingleStore stack, same code on the lake): rebuilding the stored
job of a 13-table pipeline asked the source for each table's segments in turn,
171 s with the pipeline row locked; the browser gave up at 30 s and the
wizard's pause → save → resume left the pipeline paused. The stored job is a
display snapshot and every run plans its own segments.
"""
from __future__ import annotations

from types import SimpleNamespace

import pytest

from app.services.codegen import partition_values, source_segments


def _segment_table():
    return SimpleNamespace(source_schema="TINHCUOC", source_table="DBTB_NV",
                           partition_values="auto:segments", reader_parallelism=8)


@pytest.mark.asyncio
async def test_a_save_does_not_probe_segments(monkeypatch):
    seen: list[str] = []

    async def _segments(_conn, _schema, table, **_k):
        seen.append(table)
        return source_segments.SegmentPlan([], 0, "none")

    monkeypatch.setattr(source_segments, "fetch_segments", _segments)
    await partition_values.resolve_partition_values(
        SimpleNamespace(db_type="oracle"), [_segment_table()], probe_segments=False,
    )
    assert seen == []


@pytest.mark.asyncio
async def test_a_run_still_reads_segments(monkeypatch):
    seen: list[str] = []

    async def _segments(_conn, _schema, table, **_k):
        seen.append(table)
        return source_segments.SegmentPlan([], 0, "none")

    monkeypatch.setattr(source_segments, "fetch_segments", _segments)
    await partition_values.resolve_partition_values(
        SimpleNamespace(db_type="oracle"), [_segment_table()],
    )
    assert seen == ["DBTB_NV"]


def test_both_save_paths_skip_the_probe():
    import inspect

    from app.services import pipeline_service

    src = inspect.getsource(pipeline_service)
    assert src.count("probe_segments=False") >= 2
