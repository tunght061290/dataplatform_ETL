"""Readiness check SQL follows the day the run loads.

BI completion flags were first written as `TRUNC(SYSDATE) - 2`: a history
backfill of 29/07 then waited for today's flag, and the check would not follow
the table if its slice moved from T-2 to T-1 (29/09/2026).
"""
from __future__ import annotations

import uuid
from datetime import date
from types import SimpleNamespace

import pytest

from app.models.pipeline_run import PipelineRun
from app.models.pipeline_table import PipelineTable
from app.modules.pipeline import readiness_service as rs
from app.modules.pipeline.exceptions import InvalidReadinessSqlError
from app.modules.pipeline.readiness_service import ReadinessService, poll_with_snapshots
from app.modules.pipeline.readiness_sql_validator import validate_readiness_sql
from app.modules.pipeline.readiness_template import (
    render_check_sql,
    render_for_run,
    window_of_run,
    window_of_table,
)
from tests.pipeline.test_readiness import _mk_connection, _mk_pipeline

FLAG = "select 1 from ocdm_stage.stg_etl_log a where a.etl_processor_name = 'P' and a.data_process_day = "
T2 = "{{ to_yyyymmdd(run_date_offset(days=-2)) }}"


class TestRender:
    def test_the_slice_renders_as_a_number(self):
        sql = render_check_sql(FLAG + "{{ slice_to }}", window=("20260926", "20260927"))
        assert sql.endswith("= 20260927")

    def test_run_date_helpers_follow_the_run_date(self):
        sql = render_check_sql(
            FLAG + "{{ to_yyyymmdd(run_date_offset(days=-1)) | int }}", run_date=date(2026, 9, 30)
        )
        assert sql.endswith("= 20260929")

    def test_non_numeric_slices_are_quoted(self):
        assert render_check_sql("select 1 from t where d = {{ slice_to }}",
                                window=("2026-09-27", "2026-09-27")).endswith("= '2026-09-27'")

    def test_plain_sql_is_untouched(self):
        assert render_check_sql("SELECT 1 FROM x WHERE a = 'b';") == "SELECT 1 FROM x WHERE a = 'b';"

    def test_a_slice_without_a_window_is_an_error(self):
        with pytest.raises(ValueError, match="slice_from/slice_to"):
            render_check_sql(FLAG + "{{ slice_to }}")


class TestWindows:
    def test_a_bounded_run_window(self):
        assert window_of_run({"mode": "incremental", "lo": "20260729", "hi": "20260730"}) == ("20260729", "20260730")
        assert window_of_run({"mode": "full_load"}) is None
        assert window_of_run({"mode": "incremental", "lo": "20260729", "hi": None}) is None

    def test_a_dynamic_watermark_gives_the_scheduled_slice(self):
        table = SimpleNamespace(sync_mode="incremental", watermark_initial=T2)
        assert window_of_table(table, run_date=date(2026, 9, 29)) == ("20260927", "20260927")
        assert window_of_table(SimpleNamespace(sync_mode="incremental", watermark_initial="20250101")) is None
        assert window_of_table(SimpleNamespace(sync_mode="full_load", watermark_initial=T2)) is None


class TestValidation:
    def test_templates_are_validated_after_rendering(self):
        validate_readiness_sql(FLAG + "{{ slice_to }}")
        with pytest.raises(InvalidReadinessSqlError, match="Biến"):
            validate_readiness_sql(FLAG + "{{ no_such_function() }}")
        with pytest.raises(InvalidReadinessSqlError):
            validate_readiness_sql("delete from t where d = {{ slice_to }}")


async def _table(session, pipe, sink, mode, initial):
    table = PipelineTable(pipeline_id=pipe.id, source_schema="S", source_table=sink, sink_table=sink,
                          sync_mode=mode, watermark_column="DAY_KEY" if mode == "incremental" else None,
                          watermark_initial=initial)
    session.add(table)
    await session.flush()
    return table


@pytest.mark.asyncio
async def test_a_slice_needs_a_table_with_a_dynamic_watermark(db_session):
    svc = ReadinessService(db_session)
    conn = await _mk_connection(db_session)
    pipe = await _mk_pipeline(db_session, conn.id)
    inc = await _table(db_session, pipe, "INC", "incremental", T2)
    full = await _table(db_session, pipe, "FULL", "full_load", None)

    for table_id in (None, full.id):
        with pytest.raises(InvalidReadinessSqlError, match="slice_from/slice_to"):
            await svc.create_check(pipeline_id=pipe.id, pipeline_table_id=table_id, name="c",
                                   connection_id=conn.id, check_sql=FLAG + "{{ slice_to }}")
    check = await svc.create_check(pipeline_id=pipe.id, pipeline_table_id=inc.id, name="c",
                                   connection_id=conn.id, check_sql=FLAG + "{{ slice_to }}")
    # Moving it to a table without a slice is refused too.
    with pytest.raises(InvalidReadinessSqlError):
        await svc.update_check(check.id, pipeline_table_id=full.id, pipeline_table_id_provided=True)

    preview = await svc.preview_sql(pipe.id, FLAG + "{{ slice_to }}", inc.id)
    assert preview.endswith("= " + window_of_table(inc)[1])


@pytest.mark.asyncio
async def test_a_backfill_asks_for_the_backfilled_day(db_session):
    conn = await _mk_connection(db_session)
    pipe = await _mk_pipeline(db_session, conn.id)
    inc = await _table(db_session, pipe, "INC", "incremental", T2)
    full = await _table(db_session, pipe, "FULL", "full_load", None)
    other = await _table(db_session, pipe, "OTHER", "incremental", T2)
    run = PipelineRun(id=uuid.uuid4(), pipeline_id=pipe.id, run_number=1, status="running",
                      triggered_by="manual", run_metadata={
                          "run_date": "2026-09-29",
                          "ingest_windows": {"INC": {"mode": "incremental", "lo": "20260729", "hi": "20260730"},
                                             "FULL": {"mode": "full_load"}}})
    db_session.add(run)
    await db_session.flush()
    checks = [
        SimpleNamespace(id=1, pipeline_table_id=inc.id, check_sql=FLAG + "{{ slice_to }}"),
        SimpleNamespace(id=2, pipeline_table_id=full.id, check_sql=FLAG + "{{ to_yyyymmdd(run_date_offset(days=-1)) | int }}"),
        SimpleNamespace(id=3, pipeline_table_id=full.id, check_sql=FLAG + "{{ slice_to }}"),
        SimpleNamespace(id=4, pipeline_table_id=None, check_sql="SELECT 1"),
        # Bound to a table this run does not load: not this run's concern.
        SimpleNamespace(id=5, pipeline_table_id=other.id, check_sql=FLAG + "{{ slice_to }}"),
    ]

    applicable, rendered = await render_for_run(db_session, run.id, checks)

    assert [c.id for c in applicable] == [1, 2, 3, 4]
    assert rendered[1].endswith("= 20260730")
    assert rendered[2].endswith("= 20260928")  # the run's date, not the clock
    assert isinstance(rendered[3], ValueError)
    assert 4 not in rendered


@pytest.mark.asyncio
async def test_an_unresolvable_check_fails_at_once(monkeypatch):
    probes = []

    async def probe(conn, sql):
        probes.append(sql)
        return 1, None

    monkeypatch.setattr(rs, "_probe_check", probe)
    check = SimpleNamespace(id=uuid.uuid4(), name="c", connection_id="k", check_sql="x",
                            poll_interval_seconds=60, timeout_seconds=600)
    result = await poll_with_snapshots(uuid.uuid4(), uuid.uuid4(), [check], {"k": object()},
                                       {check.id: ValueError("SQL dùng slice_from/slice_to ...")})
    assert result["ready"] is False and probes == []
    assert "slice_from" in result["attempts"][0]["error"]
