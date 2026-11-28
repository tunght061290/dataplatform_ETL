"""One unreadable source object no longer blocks every other table.

24/09: QLSC.V_BAODUONG_MANGNGOAIVI_COE was INVALID on the read-only BSS
standby (ORA-04045 / ORA-16000). The source check refused the whole
BSS_QLSC_VIEWS pipeline, so V_XLSC_MANGNGOAIVI — perfectly readable —
did not load either, every morning. A run now loads what it can read and
records the unreadable objects as failed table runs naming the object and
Oracle's error.
"""
import asyncio
import types
import uuid
from datetime import datetime, timezone
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import encrypt_password
from app.models.connection import Connection
from app.models.pipeline import Pipeline
from app.models.pipeline_run import PipelineRun
from app.models.pipeline_table import PipelineTable, PipelineTableRun
from app.services.batch_drift_service import (
    BatchDriftService,
    OracleObjectToken,
    SourceObjectsUnreadable,
)
from app.services.pipeline_run_service import split_unreadable_tables

DDL_AT = datetime(2026, 8, 1, tzinfo=timezone.utc)
ORA = "ORA-04045: errors during recompilation/revalidation | ORA-16000: read-only access"


def _oracle_conn():
    return types.SimpleNamespace(db_type="oracle", username="REPORT_TD")


def _t(name, ordinal):
    return types.SimpleNamespace(source_schema="QLSC", source_table=name, ordinal=ordinal)


# ── the source check says exactly which objects are unreadable ────────────

@pytest.mark.asyncio
async def test_the_refusal_carries_each_unreadable_object_and_its_reason(monkeypatch):
    svc = BatchDriftService(types.SimpleNamespace())
    tables = [_t("V_GOOD", 0), _t("V_BROKEN", 1), _t("V_GONE", 2)]

    async def _tokens(_conn, _tables):  # noqa: ANN001
        return {
            ("QLSC", "V_GOOD"): OracleObjectToken(1, DDL_AT, "VALID"),
            ("QLSC", "V_BROKEN"): OracleObjectToken(2, DDL_AT, "INVALID", probe_error=ORA),
        }

    monkeypatch.setattr(svc, "_fetch_oracle_ddl_tokens", _tokens)
    monkeypatch.setattr(svc, "_load_oracle_cache", lambda *_a: asyncio.sleep(0, {}))

    with pytest.raises(SourceObjectsUnreadable) as excinfo:
        await svc._prepare_oracle_fetch(
            types.SimpleNamespace(parallelism=1), _oracle_conn(), tables
        )

    objects = excinfo.value.objects
    assert set(objects) == {("QLSC", "V_BROKEN"), ("QLSC", "V_GONE")}
    assert "QLSC.V_BROKEN (INVALID)" in objects[("QLSC", "V_BROKEN")]
    assert "ORA-16000" in objects[("QLSC", "V_BROKEN")]
    assert "không thấy QLSC.V_GONE" in objects[("QLSC", "V_GONE")]


def _refusal(*pairs):
    return SourceObjectsUnreadable(
        "x", {pair: f"lý do {pair[1]}" for pair in pairs}, detail={}
    )


def test_readable_tables_go_ahead_and_the_rest_are_named():
    good, bad = _t("V_XLSC_MANGNGOAIVI", 0), _t("V_BAODUONG_MANGNGOAIVI_COE", 1)

    split = split_unreadable_tables(
        _oracle_conn(), [good, bad], _refusal(("QLSC", "V_BAODUONG_MANGNGOAIVI_COE"))
    )

    assert split is not None
    readable, skipped = split
    assert readable == [good]
    assert skipped == [(bad, "lý do V_BAODUONG_MANGNGOAIVI_COE")]


def test_nothing_readable_still_refuses_the_run():
    only = _t("V_BROKEN", 0)
    assert split_unreadable_tables(_oracle_conn(), [only], _refusal(("QLSC", "V_BROKEN"))) is None


def test_a_refusal_that_names_no_selected_table_is_not_routed_around():
    tables = [_t("A", 0), _t("B", 1)]
    assert split_unreadable_tables(_oracle_conn(), tables, _refusal(("OTHER", "X"))) is None


# ── the run records them as failed, with the reason ───────────────────────

@pytest_asyncio.fixture
async def _pipeline(db_session: AsyncSession):
    enc, iv = encrypt_password("test")
    conn = Connection(
        slug=f"src-{uuid.uuid4().hex[:8]}", name="bss", db_type="oracle",
        host="dummy", port=1521, database_name="ORCL", username="REPORT_TD",
        encrypted_password=enc, password_iv=iv,
    )
    db_session.add(conn)
    await db_session.flush()
    pipe = Pipeline(
        name=f"views-{uuid.uuid4().hex[:8]}", source_connection_id=conn.id,
        source_schema="QLSC", source_table="V_A", sink_database="raw",
        sink_schema="raw", sink_table="BSS_QLSC_V_A", sync_mode="full_load",
        field_mappings=[], status="active",
    )
    db_session.add(pipe)
    await db_session.flush()
    tables = [
        PipelineTable(
            pipeline_id=pipe.id, source_schema="QLSC", source_table=name,
            sink_table=f"BSS_QLSC_{name}", field_mappings=[], ordinal=i,
        )
        for i, name in enumerate(["V_A", "V_B"])
    ]
    db_session.add_all(tables)
    await db_session.flush()
    run = PipelineRun(pipeline_id=pipe.id, run_number=1, status="pending", triggered_by="schedule")
    db_session.add(run)
    await db_session.commit()
    return pipe, tables, run


def _service(db_session):
    from app.repositories.connection_repository import ConnectionRepository
    from app.repositories.pipeline_repository import PipelineRepository
    from app.repositories.pipeline_run_repository import PipelineRunRepository
    from app.repositories.pipeline_table_repository import (
        PipelineTableRepository,
        PipelineTableRunRepository,
    )
    from app.services.pipeline_run_service import PipelineRunService

    return PipelineRunService(
        run_repo=PipelineRunRepository(db_session),
        pipe_repo=PipelineRepository(db_session),
        conn_repo=ConnectionRepository(db_session),
        table_repo=PipelineTableRepository(db_session),
        table_run_repo=PipelineTableRunRepository(db_session),
    )


@pytest.mark.asyncio
async def test_a_full_run_turns_the_skipped_tables_pending_row_into_a_failure(
    db_session: AsyncSession, _pipeline,
):
    _pipe, tables, run = _pipeline
    db_session.add_all([
        PipelineTableRun(run_id=run.id, pipeline_table_id=t.id, source_schema="QLSC",
                         source_table=t.source_table, sink_table=t.sink_table,
                         ordinal=t.ordinal, status="pending")
        for t in tables
    ])
    await db_session.commit()
    svc = _service(db_session)

    run = await svc._record_skipped_unreadable(
        run, [(tables[1], "Oracle không đọc được QLSC.V_B (INVALID): ORA-04045")]
    )

    rows = {tr.ordinal: tr for tr in await svc.table_run_repo.list_by_run(run.id)}
    assert rows[0].status == "pending"
    assert rows[1].status == "failed"
    assert "QLSC.V_B (INVALID)" in rows[1].error_message
    assert rows[1].finished_at is not None
    assert (run.total_tables, run.tables_failed) == (2, 1)


@pytest.mark.asyncio
async def test_a_subset_run_gains_a_failed_row_for_the_skipped_table(
    db_session: AsyncSession, _pipeline,
):
    _pipe, tables, run = _pipeline
    db_session.add(PipelineTableRun(
        run_id=run.id, pipeline_table_id=tables[0].id, source_schema="QLSC",
        source_table="V_A", sink_table="BSS_QLSC_V_A", ordinal=0, status="pending",
    ))
    await db_session.commit()
    svc = _service(db_session)

    run = await svc._record_skipped_unreadable(run, [(tables[1], "lý do")])

    rows = {tr.ordinal: tr for tr in await svc.table_run_repo.list_by_run(run.id)}
    assert set(rows) == {0, 1}
    assert rows[1].status == "failed" and rows[1].sink_table == "BSS_QLSC_V_B"
    assert (run.total_tables, run.tables_failed) == (2, 1)


# ── the job's outcome never turns a skipped table green ───────────────────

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


def _row(ordinal, sink, prior):
    return {
        "id": ordinal + 100, "ordinal": ordinal, "sink_table": sink,
        "prior_status": prior, "prior_rows_read": 0, "prior_rows_written": 0,
        "prior_bytes_read": 0, "prior_bytes_written": 0, "sync_mode": "full_load",
        "sink_version": 2, "source_schema_snapshot": None, "row_count_est": None,
    }


@pytest.mark.asyncio
async def test_a_successful_job_leaves_the_skipped_table_failed(monkeypatch):
    from orchestration.assets import _singlestore_run_metrics as m

    conn = _FakeConn([_row(0, "V_A", "running"), _row(1, "V_B", "failed")])
    monkeypatch.setattr(m.asyncpg, "connect", AsyncMock(return_value=conn))

    status = await m.finalize_singlestore_table_runs(
        "61ed5a2e-f24f-4a48-b050-1339b9b48856", seatunnel_job_id="7",
        raw_terminal_status="success", error_message=None,
        table_metrics={"v_a_v2": {"rows_read": 5, "rows_written": 5}}, started_ts=0.0,
    )

    updated = [
        args[-1] for sql, args in conn.executed
        if sql.startswith("UPDATE pipeline_table_runs SET status=")
    ]
    assert updated == [100]  # V_B, closed at trigger, is not touched
    counters = next(
        args for sql, args in conn.executed
        if sql.startswith("UPDATE pipeline_runs SET tables_succeeded")
    )
    assert counters[:2] == (1, 1)
    assert status == "partial_success"


# ── a retry of the skipped table is judged on the real reason ─────────────

def _contract_pipe():
    return types.SimpleNamespace(
        version=8, parallelism=4, source_connection_id=uuid.uuid4(),
        sink_database="raw_daily", sink_schema="raw", mapping_rules=None,
        updated_at=None,
    )


def _contract_table(name, ordinal):
    return types.SimpleNamespace(
        id=uuid.uuid4(), ordinal=ordinal, source_schema="QLSC", source_table=name,
        sink_table=f"BSS_QLSC_{name}", sync_mode="full_load", field_mappings=[],
    )


def test_the_run_snapshot_lets_a_retry_reach_the_skipped_table():
    """24/09 run 93c25010: the auto-retry of the skipped view was refused with
    "its load mode or scope changed" — the view was missing from the parent
    run's snapshot. The snapshot now lists every table the run was asked for."""
    from app.core.exceptions import ConflictException
    from app.services.batch_run_contract import resolve_retry_tables, run_contract

    pipe = _contract_pipe()
    good, bad = _contract_table("V_XLSC_MANGNGOAIVI", 1), _contract_table("V_BAODUONG_MANGNGOAIVI_COE", 0)
    failed = [types.SimpleNamespace(
        status="failed", pipeline_table_id=bad.id,
        source_schema="QLSC", source_table=bad.source_table,
    )]

    def parent(tables):
        return types.SimpleNamespace(
            run_metadata={"config_snapshot": run_contract(pipe, tables)}, created_at=None,
        )

    # What the fix records: readable tables + the skipped one.
    assert resolve_retry_tables(pipe, [good, bad], parent([good, bad]), failed) == [bad]
    # What was recorded before: the retry is refused for the wrong reason.
    with pytest.raises(ConflictException, match="đã thay đổi"):
        resolve_retry_tables(pipe, [good, bad], parent([good]), failed)


def test_the_trigger_records_skipped_tables_in_the_snapshot():
    from pathlib import Path

    import app.services.pipeline_run_service as mod

    source = Path(mod.__file__).read_text()
    assert "run_tables + [table for table, _ in skipped_unreadable]" in source
