"""Pipeline post-mortem service tests (Proposal 002 — partial-retry).

Coverage:
- aggregate_status() pure function — all branches incl. partial_success.
- _detect_table_iceberg() — mock PyIceberg catalog for committed /
  no_snapshot / stale_snapshot / catalog_error / NoSuchTable paths.
- PipelinePostmortemService.evaluate_run() — DB write-back with mixed
  outcomes, all-success, all-fail, canceled override, idempotency, no
  per-table rows fallback, seatunnel_job_id propagation.
"""
from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Optional
from unittest.mock import MagicMock

import asyncpg
import pytest
import pytest_asyncio
from pyiceberg.exceptions import NoSuchTableError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.security import encrypt_password
from app.models.connection import Connection
from app.models.pipeline import Pipeline
from app.models.pipeline_run import PipelineRun
from app.models.pipeline_table import PipelineTable, PipelineTableRun
from app.models.user import User
from app.services import pipeline_postmortem_service as svc_mod
from app.services.pipeline_postmortem_service import (
    PipelinePostmortemService,
    PostmortemResult,
    _detect_table_iceberg,
    _rows_from_snapshot_summary,
    _source_refs_from_error,
    aggregate_status,
)


# ─── Pure function: aggregate_status ─────────────────────────────────────
class TestAggregateStatus:
    def test_all_success(self):
        assert (
            aggregate_status(succeeded=5, failed=0, canceled=0, total=5)
            == "success"
        )

    def test_all_failed(self):
        assert (
            aggregate_status(succeeded=0, failed=5, canceled=0, total=5)
            == "failed"
        )

    def test_mixed_is_partial(self):
        assert (
            aggregate_status(succeeded=3, failed=2, canceled=0, total=5)
            == "partial_success"
        )

    def test_canceled_wins_even_with_successes(self):
        # User cancel intent must dominate — partial commits before cancel
        # still report as canceled to preserve audit trail of operator intent.
        assert (
            aggregate_status(succeeded=3, failed=0, canceled=2, total=5)
            == "canceled"
        )

    def test_canceled_wins_over_partial(self):
        assert (
            aggregate_status(succeeded=2, failed=2, canceled=1, total=5)
            == "canceled"
        )

    def test_zero_total_defensive(self):
        # Pre-D-028 single-table run path — caller shouldn't reach us but
        # don't crash; success is the conservative default since the
        # legacy mark_terminal already set whatever status the orchestrator
        # determined.
        assert (
            aggregate_status(succeeded=0, failed=0, canceled=0, total=0)
            == "success"
        )

    def test_all_pending_defensive(self):
        # 5 rows still pending, no successes/fails/cancels yet.
        # Defensive fallthrough: failed (better to surface as a problem
        # than silently report success).
        assert (
            aggregate_status(succeeded=0, failed=0, canceled=0, total=5)
            == "failed"
        )


def test_source_refs_from_oracle_jdbc_error():
    msg = (
        'Error : 29532, Sql = SELECT x FROM OCDM_STAGE.DWR_GEO_STATE src, '
        'Error Msg = ORA-29532'
    )
    assert _source_refs_from_error(msg) == {("OCDM_STAGE", "DWR_GEO_STATE")}


# ─── _detect_table_iceberg: mock PyIceberg ──────────────────────────────
class _FakeSnapshot:
    def __init__(self, ts_ms: int, summary: Optional[dict] = None):
        self.snapshot_id = 12345
        self.timestamp_ms = ts_ms
        self.summary = summary or {}


class _FakeTable:
    def __init__(self, snapshot: Optional[_FakeSnapshot]):
        self._snapshot = snapshot

    def current_snapshot(self):
        return self._snapshot


class _FakeCatalog:
    def __init__(self, tables: dict):
        self._tables = tables

    def load_table(self, identifier):
        key = tuple(identifier)
        if key not in self._tables:
            raise NoSuchTableError(f"no such table {key}")
        val = self._tables[key]
        if isinstance(val, Exception):
            raise val
        return val


def _install_fake_catalog(monkeypatch, tables: dict):
    """Patch get_iceberg_catalog so _detect_table_iceberg sees our fake."""
    fake = _FakeCatalog(tables)
    monkeypatch.setattr(
        "app.integrations.iceberg_client.get_iceberg_catalog",
        lambda: fake,
    )


def test_detect_committed_after_run_start(monkeypatch):
    started = datetime(2026, 5, 28, 12, 0, 0, tzinfo=timezone.utc)
    snap_ts_ms = int(
        (started + timedelta(seconds=30)).timestamp() * 1000
    )
    _install_fake_catalog(monkeypatch, {
        ("raw", "customers"): _FakeTable(
            _FakeSnapshot(snap_ts_ms, {"added-records": "1500"})
        ),
    })
    outcome, rows, err = _detect_table_iceberg("raw", "customers", started)
    assert outcome == "committed"
    assert rows == 1500
    assert err == ""


def test_detect_no_such_table(monkeypatch):
    started = datetime(2026, 5, 28, 12, 0, 0, tzinfo=timezone.utc)
    _install_fake_catalog(monkeypatch, {})
    outcome, rows, err = _detect_table_iceberg("raw", "missing", started)
    assert outcome == "no_snapshot"
    assert rows == 0
    assert "chưa tồn tại" in err


def test_detect_table_exists_but_no_snapshot(monkeypatch):
    started = datetime(2026, 5, 28, 12, 0, 0, tzinfo=timezone.utc)
    _install_fake_catalog(monkeypatch, {
        ("raw", "empty"): _FakeTable(None),
    })
    outcome, rows, err = _detect_table_iceberg("raw", "empty", started)
    assert outcome == "no_snapshot"
    assert rows == 0


def test_detect_stale_snapshot_rejected(monkeypatch):
    # Snapshot 1 hour BEFORE run.started_at → stale, doesn't count.
    started = datetime(2026, 5, 28, 12, 0, 0, tzinfo=timezone.utc)
    snap_ts_ms = int(
        (started - timedelta(hours=1)).timestamp() * 1000
    )
    _install_fake_catalog(monkeypatch, {
        ("raw", "stale"): _FakeTable(
            _FakeSnapshot(snap_ts_ms, {"added-records": "999"})
        ),
    })
    outcome, rows, err = _detect_table_iceberg("raw", "stale", started)
    assert outcome == "stale_snapshot"
    assert rows == 0
    assert "cũ hơn" in err


def test_detect_within_clock_drift_tolerance(monkeypatch):
    # Snapshot 2 seconds BEFORE started_at — still within 5s tolerance.
    started = datetime(2026, 5, 28, 12, 0, 0, tzinfo=timezone.utc)
    snap_ts_ms = int(
        (started - timedelta(seconds=2)).timestamp() * 1000
    )
    _install_fake_catalog(monkeypatch, {
        ("raw", "drift"): _FakeTable(
            _FakeSnapshot(snap_ts_ms, {"added-records": "10"})
        ),
    })
    outcome, _, _ = _detect_table_iceberg("raw", "drift", started)
    assert outcome == "committed"


def test_detect_uses_max_of_added_and_total(monkeypatch):
    # Full-load (REPLACE op): added-records=0 but total-records=5000.
    started = datetime(2026, 5, 28, 12, 0, 0, tzinfo=timezone.utc)
    snap_ts_ms = int((started + timedelta(seconds=10)).timestamp() * 1000)
    _install_fake_catalog(monkeypatch, {
        ("raw", "fullload"): _FakeTable(
            _FakeSnapshot(snap_ts_ms, {
                "added-records": "0",
                "total-records": "5000",
            })
        ),
    })
    outcome, rows, _ = _detect_table_iceberg("raw", "fullload", started)
    assert outcome == "committed"
    assert rows == 5000


def test_incremental_rows_use_added_records_not_total_records():
    # Incremental APPEND snapshots can carry cumulative total-records. The UI
    # must show rows written by this run, not the whole table size.
    assert (
        _rows_from_snapshot_summary(
            {"added-records": "7", "total-records": "1000"},
            "append",
        )
        == 7
    )


def test_detect_catalog_error_returns_marker(monkeypatch):
    started = datetime(2026, 5, 28, 12, 0, 0, tzinfo=timezone.utc)
    _install_fake_catalog(monkeypatch, {
        ("raw", "boom"): ConnectionError("Lakekeeper 503"),
    })
    outcome, rows, err = _detect_table_iceberg("raw", "boom", started)
    assert outcome == "catalog_error"
    assert rows == 0
    assert "503" in err


def test_detect_summary_with_garbage_values(monkeypatch):
    # Defensive: PyIceberg returns dict[str, str] but if a future version
    # leaks a None or non-numeric the coerce path must not crash.
    started = datetime(2026, 5, 28, 12, 0, 0, tzinfo=timezone.utc)
    snap_ts_ms = int((started + timedelta(seconds=10)).timestamp() * 1000)
    _install_fake_catalog(monkeypatch, {
        ("raw", "garbage"): _FakeTable(
            _FakeSnapshot(snap_ts_ms, {
                "added-records": "not-a-number",
                "total-records": None,
            })
        ),
    })
    outcome, rows, _ = _detect_table_iceberg("raw", "garbage", started)
    assert outcome == "committed"
    assert rows == 0  # both unparseable → 0, but still 'committed'


# ─── PipelinePostmortemService.evaluate_run: integration with PG ────────
def _asyncpg_dsn() -> str:
    """Convert SQLAlchemy URL → asyncpg URL for the test DB."""
    return settings.TEST_DATABASE_URL.replace(
        "postgresql+asyncpg://", "postgresql://", 1
    )


@pytest_asyncio.fixture
async def conn_record(db_session: AsyncSession, admin_user: User) -> Connection:
    ct, iv = encrypt_password("src_pwd")
    c = Connection(
        name="pm_src",
        slug="pm_src",
        db_type="postgresql",
        host="src",
        port=5432,
        database_name="sales",
        username="src_user",
        encrypted_password=ct,
        password_iv=iv,
        ssl_enabled=False,
        conn_timeout=10,
        max_pool_size=5,
        roles=["source"],
        created_by=admin_user.id,
        last_test_status="untested",
    )
    db_session.add(c)
    await db_session.commit()
    await db_session.refresh(c)
    return c


@pytest_asyncio.fixture
async def pipe_with_tables(
    db_session: AsyncSession, conn_record: Connection
) -> tuple[Pipeline, list[PipelineTable]]:
    p = Pipeline(
        name="pm_pipe",
        source_connection_id=conn_record.id,
        source_schema="public",
        source_table="orders",
        sink_database="datalake",
        sink_schema="raw",
        sink_table="orders",
        sync_mode="full_load",
        status="active",
    )
    db_session.add(p)
    await db_session.commit()
    await db_session.refresh(p)
    tables = [
        PipelineTable(
            pipeline_id=p.id,
            source_schema="public",
            source_table=name,
            sink_table=name,
            field_mappings=[],
            ordinal=i,
        )
        for i, name in enumerate(["customers", "orders", "products"])
    ]
    for t in tables:
        db_session.add(t)
    await db_session.commit()
    for t in tables:
        await db_session.refresh(t)
    return p, tables


async def _mk_run_with_table_runs(
    pipe: Pipeline,
    tables: list[PipelineTable],
    *,
    started_at: datetime,
    run_status: str = "running",
) -> str:
    """Insert pipeline_runs + pipeline_table_runs via asyncpg (matches the
    orchestration path that the service consumes)."""
    run_id = uuid.uuid4()
    conn = await asyncpg.connect(_asyncpg_dsn())
    try:
        await conn.execute(
            """
            INSERT INTO pipeline_runs (
                id, pipeline_id, run_number, status, triggered_by,
                started_at, total_tables, tables_succeeded, tables_failed,
                rows_read, rows_written, rows_errored
            ) VALUES ($1, $2, $3, $4, 'manual', $5, $6, 0, 0, 0, 0, 0)
            """,
            run_id,
            pipe.id,
            1,
            run_status,
            started_at,
            len(tables),
        )
        for t in tables:
            await conn.execute(
                """
                INSERT INTO pipeline_table_runs (
                    id, run_id, pipeline_table_id, source_schema, source_table,
                    sink_table, ordinal, status, rows_read, rows_written,
                    rows_errored, started_at
                ) VALUES ($1, $2, $3, $4, $5, $6, $7, 'running', 0, 0, 0, $8)
                """,
                uuid.uuid4(),
                run_id,
                t.id,
                t.source_schema,
                t.source_table,
                t.sink_table,
                t.ordinal,
                started_at,
            )
    finally:
        await conn.close()
    return str(run_id)


async def _fetch_table_runs(run_id: str) -> list[dict]:
    conn = await asyncpg.connect(_asyncpg_dsn())
    try:
        rows = await conn.fetch(
            """
            SELECT sink_table, status, rows_written, error_message,
                   seatunnel_job_id
            FROM pipeline_table_runs
            WHERE run_id=$1::uuid
            ORDER BY ordinal
            """,
            run_id,
        )
        return [dict(r) for r in rows]
    finally:
        await conn.close()


async def _fetch_run(run_id: str) -> dict:
    conn = await asyncpg.connect(_asyncpg_dsn())
    try:
        row = await conn.fetchrow(
            """
            SELECT status, tables_succeeded, tables_failed
            FROM pipeline_runs WHERE id=$1::uuid
            """,
            run_id,
        )
        return dict(row) if row else {}
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_evaluate_all_committed_marks_success(
    monkeypatch, pipe_with_tables
):
    pipe, tables = pipe_with_tables
    started = datetime.now(timezone.utc) - timedelta(minutes=1)
    run_id = await _mk_run_with_table_runs(pipe, tables, started_at=started)

    snap_ts = int((started + timedelta(seconds=10)).timestamp() * 1000)
    _install_fake_catalog(monkeypatch, {
        ("raw", "customers"): _FakeTable(
            _FakeSnapshot(snap_ts, {"added-records": "100"})
        ),
        ("raw", "orders"): _FakeTable(
            _FakeSnapshot(snap_ts, {"added-records": "200"})
        ),
        ("raw", "products"): _FakeTable(
            _FakeSnapshot(snap_ts, {"added-records": "50"})
        ),
    })

    service = PipelinePostmortemService(_asyncpg_dsn())
    result = await service.evaluate_run(
        run_id, seatunnel_job_id="seatunnel-job-001"
    )

    assert isinstance(result, PostmortemResult)
    assert result.succeeded == 3
    assert result.failed == 0
    assert result.total == 3
    assert result.aggregate_status == "success"
    assert result.errors == {}

    rows = await _fetch_table_runs(run_id)
    assert all(r["status"] == "success" for r in rows)
    assert all(r["seatunnel_job_id"] == "seatunnel-job-001" for r in rows)
    assert [r["rows_written"] for r in rows] == [100, 200, 50]

    run = await _fetch_run(run_id)
    assert run["tables_succeeded"] == 3
    assert run["tables_failed"] == 0
    # post-mortem does NOT touch run.status (orchestrator's job)
    assert run["status"] == "running"


@pytest.mark.asyncio
async def test_evaluate_mixed_returns_partial_success(
    monkeypatch, pipe_with_tables
):
    pipe, tables = pipe_with_tables
    started = datetime.now(timezone.utc) - timedelta(minutes=1)
    run_id = await _mk_run_with_table_runs(pipe, tables, started_at=started)

    snap_ts = int((started + timedelta(seconds=10)).timestamp() * 1000)
    _install_fake_catalog(monkeypatch, {
        # customers committed
        ("raw", "customers"): _FakeTable(
            _FakeSnapshot(snap_ts, {"added-records": "100"})
        ),
        # orders never reached sink — NoSuchTable
        # products → stale snapshot (pre-existing from yesterday)
        ("raw", "products"): _FakeTable(
            _FakeSnapshot(
                int((started - timedelta(days=1)).timestamp() * 1000),
                {"added-records": "5"},
            )
        ),
    })

    service = PipelinePostmortemService(_asyncpg_dsn())
    result = await service.evaluate_run(
        run_id,
        seatunnel_job_id="seatunnel-job-002",
        fallback_error="JDBC connection refused at table #2",
    )

    assert result.succeeded == 1
    assert result.failed == 2
    assert result.aggregate_status == "partial_success"
    assert set(result.errors.keys()) == {1, 2}  # orders + products ordinals
    # SeaTunnel root cause prefix is preserved.
    for err in result.errors.values():
        assert "JDBC connection refused" in err

    rows = await _fetch_table_runs(run_id)
    by_sink = {r["sink_table"]: r for r in rows}
    assert by_sink["customers"]["status"] == "success"
    assert by_sink["orders"]["status"] == "failed"
    assert by_sink["products"]["status"] == "failed"

    run = await _fetch_run(run_id)
    assert run["tables_succeeded"] == 1
    assert run["tables_failed"] == 2


@pytest.mark.asyncio
async def test_evaluate_canceled_run_overrides_aggregate(
    monkeypatch, pipe_with_tables
):
    # Even if some tables committed before the cancel, the run-level intent
    # is 'canceled' and that must dominate the aggregate.
    pipe, tables = pipe_with_tables
    started = datetime.now(timezone.utc) - timedelta(minutes=1)
    run_id = await _mk_run_with_table_runs(
        pipe, tables, started_at=started, run_status="canceling"
    )

    snap_ts = int((started + timedelta(seconds=5)).timestamp() * 1000)
    _install_fake_catalog(monkeypatch, {
        ("raw", "customers"): _FakeTable(
            _FakeSnapshot(snap_ts, {"added-records": "10"})
        ),
        ("raw", "orders"): _FakeTable(
            _FakeSnapshot(snap_ts, {"added-records": "20"})
        ),
        # products: cancel hit before reaching it
    })

    service = PipelinePostmortemService(_asyncpg_dsn())
    result = await service.evaluate_run(
        run_id, fallback_error="Canceled by user"
    )

    # 2 success + 1 failed, but run.status='canceling' → override to canceled.
    assert result.succeeded == 2
    assert result.failed == 1
    assert result.aggregate_status == "canceled"


@pytest.mark.asyncio
async def test_evaluate_idempotent_skips_terminal_rows(
    monkeypatch, pipe_with_tables
):
    pipe, tables = pipe_with_tables
    started = datetime.now(timezone.utc) - timedelta(minutes=1)
    run_id = await _mk_run_with_table_runs(pipe, tables, started_at=started)

    snap_ts = int((started + timedelta(seconds=10)).timestamp() * 1000)
    _install_fake_catalog(monkeypatch, {
        ("raw", "customers"): _FakeTable(
            _FakeSnapshot(snap_ts, {"added-records": "100"})
        ),
        ("raw", "orders"): _FakeTable(
            _FakeSnapshot(snap_ts, {"added-records": "200"})
        ),
        ("raw", "products"): _FakeTable(
            _FakeSnapshot(snap_ts, {"added-records": "50"})
        ),
    })

    service = PipelinePostmortemService(_asyncpg_dsn())
    first = await service.evaluate_run(run_id)
    assert first.aggregate_status == "success"

    # Second pass: even if we swap the Iceberg state (e.g. table deleted
    # in the meantime), terminal rows must NOT be re-evaluated. Use an
    # empty catalog this time to prove that.
    _install_fake_catalog(monkeypatch, {})

    second = await service.evaluate_run(run_id)
    # Counts are recounted from DB but rows weren't touched.
    assert second.succeeded == 3
    assert second.failed == 0
    assert second.aggregate_status == "success"
    assert second.errors == {}  # no NEW failures attributed this pass

    rows = await _fetch_table_runs(run_id)
    assert all(r["status"] == "success" for r in rows)


@pytest.mark.asyncio
async def test_evaluate_returns_success_when_no_table_rows(
    monkeypatch, pipe_with_tables
):
    # Pre-D-028 single-table run — pipeline_table_runs is empty. Service
    # returns the safe default; orchestrator falls back to legacy marking.
    pipe, _ = pipe_with_tables
    started = datetime.now(timezone.utc) - timedelta(minutes=1)
    run_id = await _mk_run_with_table_runs(
        pipe, [], started_at=started
    )

    _install_fake_catalog(monkeypatch, {})

    service = PipelinePostmortemService(_asyncpg_dsn())
    result = await service.evaluate_run(run_id)
    assert result.total == 0
    assert result.aggregate_status == "success"


async def _set_table_sync_mode(pipe_id, mode, only=None):
    """Đặt pipeline_tables.sync_mode (per-table) cho test granularity."""
    conn = await asyncpg.connect(_asyncpg_dsn())
    try:
        if only is None:
            await conn.execute(
                "UPDATE pipeline_tables SET sync_mode=$2 WHERE pipeline_id=$1",
                pipe_id, mode,
            )
        else:
            await conn.execute(
                "UPDATE pipeline_tables SET sync_mode=$2 "
                "WHERE pipeline_id=$1 AND sink_table = ANY($3::text[])",
                pipe_id, mode, list(only),
            )
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_refresh_committed_tables_marks_only_fresh_commits(
    monkeypatch, pipe_with_tables
):
    pipe, tables = pipe_with_tables
    await _set_table_sync_mode(pipe.id, "incremental")
    started = datetime.now(timezone.utc) - timedelta(minutes=1)
    run_id = await _mk_run_with_table_runs(pipe, tables, started_at=started)

    fresh = int((started + timedelta(seconds=10)).timestamp() * 1000)
    yday = int((started - timedelta(days=1)).timestamp() * 1000)
    _install_fake_catalog(monkeypatch, {
        ("raw", "customers"): _FakeTable(
            _FakeSnapshot(
                fresh,
                {"added-records": "7", "total-records": "1000"},
            )
        ),
        ("raw", "orders"): _FakeTable(
            _FakeSnapshot(yday, {"total-records": "999"})
        ),
        # products missing while job is still running -> leave it running.
    })

    result = await PipelinePostmortemService(
        _asyncpg_dsn()
    ).refresh_committed_tables(run_id, seatunnel_job_id="seatunnel-live-001")

    assert result.committed == 1
    by_sink = {r["sink_table"]: r for r in await _fetch_table_runs(run_id)}
    assert by_sink["customers"]["status"] == "success"
    assert by_sink["customers"]["rows_written"] == 7
    assert by_sink["customers"]["seatunnel_job_id"] == "seatunnel-live-001"
    assert by_sink["orders"]["status"] == "running"
    assert by_sink["products"]["status"] == "running"
    run = await _fetch_run(run_id)
    assert run["status"] == "running"
    assert run["tables_succeeded"] == 1
    assert run["tables_failed"] == 0


@pytest.mark.asyncio
async def test_evaluate_incremental_table_stale_is_success(
    monkeypatch, pipe_with_tables
):
    """[2026-06-01] INCREMENTAL table + job OK: snapshot cũ (không có dữ liệu
    mới) = success 0 rows, KHÔNG failed. (Trước đây báo lỗi giả mỗi run —
    mysql_cards_batch.)"""
    pipe, tables = pipe_with_tables
    await _set_table_sync_mode(pipe.id, "incremental")  # cả 3 bảng incremental

    started = datetime.now(timezone.utc) - timedelta(minutes=1)
    run_id = await _mk_run_with_table_runs(pipe, tables, started_at=started)
    fresh = int((started + timedelta(seconds=10)).timestamp() * 1000)
    yday = int((started - timedelta(days=1)).timestamp() * 1000)
    _install_fake_catalog(monkeypatch, {
        ("raw", "customers"): _FakeTable(_FakeSnapshot(fresh, {"added-records": "100"})),
        # orders + products: snapshot CŨ (không có dữ liệu mới)
        ("raw", "orders"): _FakeTable(_FakeSnapshot(yday, {"total-records": "999"})),
        ("raw", "products"): _FakeTable(_FakeSnapshot(yday, {"total-records": "5"})),
    })

    # KHÔNG fallback_error → job thành công.
    result = await PipelinePostmortemService(_asyncpg_dsn()).evaluate_run(run_id)
    assert result.failed == 0
    assert result.succeeded == 3
    assert result.aggregate_status == "success"
    assert result.errors == {}
    by_sink = {r["sink_table"]: r for r in await _fetch_table_runs(run_id)}
    assert by_sink["orders"]["status"] == "success"
    assert by_sink["orders"]["rows_written"] == 0


@pytest.mark.asyncio
async def test_evaluate_full_load_table_stale_still_failed(
    monkeypatch, pipe_with_tables
):
    """Guard: FULL-LOAD table vẫn strict — snapshot cũ = lỗi thật (phải ghi lại
    mỗi run)."""
    pipe, tables = pipe_with_tables
    await _set_table_sync_mode(pipe.id, "full_load")

    started = datetime.now(timezone.utc) - timedelta(minutes=1)
    run_id = await _mk_run_with_table_runs(pipe, tables, started_at=started)
    fresh = int((started + timedelta(seconds=10)).timestamp() * 1000)
    yday = int((started - timedelta(days=1)).timestamp() * 1000)
    _install_fake_catalog(monkeypatch, {
        ("raw", "customers"): _FakeTable(_FakeSnapshot(fresh, {"added-records": "100"})),
        ("raw", "orders"): _FakeTable(_FakeSnapshot(fresh, {"added-records": "200"})),
        ("raw", "products"): _FakeTable(_FakeSnapshot(yday, {"added-records": "5"})),
    })

    result = await PipelinePostmortemService(_asyncpg_dsn()).evaluate_run(run_id)
    assert result.failed == 1
    assert result.aggregate_status == "partial_success"
    by_sink = {r["sink_table"]: r for r in await _fetch_table_runs(run_id)}
    assert by_sink["products"]["status"] == "failed"


@pytest.mark.asyncio
async def test_evaluate_mixed_per_table_sync_mode(monkeypatch, pipe_with_tables):
    """[2026-06-01] PER-TABLE granularity (lỗi user phát hiện). CÙNG 1 run:
    - orders = full_load + stale  → FAILED (lỗi thật, phải ghi lại).
    - products = incremental + stale → SUCCESS (không có dữ liệu mới).
    Dùng sync_mode cấp PIPELINE sẽ che mất lỗi của bảng full_load."""
    pipe, tables = pipe_with_tables
    await _set_table_sync_mode(pipe.id, "full_load", only=["orders"])
    await _set_table_sync_mode(pipe.id, "incremental", only=["customers", "products"])

    started = datetime.now(timezone.utc) - timedelta(minutes=1)
    run_id = await _mk_run_with_table_runs(pipe, tables, started_at=started)
    fresh = int((started + timedelta(seconds=10)).timestamp() * 1000)
    yday = int((started - timedelta(days=1)).timestamp() * 1000)
    _install_fake_catalog(monkeypatch, {
        ("raw", "customers"): _FakeTable(_FakeSnapshot(fresh, {"added-records": "10"})),
        # orders FULL_LOAD nhưng stale → phải FAILED
        ("raw", "orders"): _FakeTable(_FakeSnapshot(yday, {"added-records": "0"})),
        # products INCREMENTAL stale → SUCCESS
        ("raw", "products"): _FakeTable(_FakeSnapshot(yday, {"total-records": "5"})),
    })

    result = await PipelinePostmortemService(_asyncpg_dsn()).evaluate_run(run_id)
    by_sink = {r["sink_table"]: r for r in await _fetch_table_runs(run_id)}
    assert by_sink["orders"]["status"] == "failed"      # full_load stale = lỗi thật
    assert by_sink["products"]["status"] == "success"   # incremental stale = OK
    assert by_sink["customers"]["status"] == "success"
    assert result.failed == 1
    assert result.aggregate_status == "partial_success"


@pytest.mark.asyncio
async def test_evaluate_source_specific_error_does_not_fail_other_incremental_stale(
    monkeypatch, pipe_with_tables
):
    """SeaTunnel exposes one job-level error. If that error contains SQL for
    public.orders, an unrelated incremental table with a stale snapshot is
    still "no new data", not failed."""
    pipe, tables = pipe_with_tables
    await _set_table_sync_mode(pipe.id, "incremental")

    started = datetime.now(timezone.utc) - timedelta(minutes=1)
    run_id = await _mk_run_with_table_runs(pipe, tables, started_at=started)
    fresh = int((started + timedelta(seconds=10)).timestamp() * 1000)
    yday = int((started - timedelta(days=1)).timestamp() * 1000)
    _install_fake_catalog(monkeypatch, {
        ("raw", "customers"): _FakeTable(_FakeSnapshot(fresh, {"added-records": "10"})),
        # orders missing/no snapshot and is the table named by fallback_error.
        ("raw", "products"): _FakeTable(_FakeSnapshot(yday, {"total-records": "5"})),
    })

    result = await PipelinePostmortemService(_asyncpg_dsn()).evaluate_run(
        run_id,
        fallback_error=(
            'Error : 29532, Sql = SELECT * FROM public.orders src, '
            'Error Msg = ORA-29532'
        ),
    )

    by_sink = {r["sink_table"]: r for r in await _fetch_table_runs(run_id)}
    assert by_sink["orders"]["status"] == "failed"
    assert "ORA-29532" in by_sink["orders"]["error_message"]
    assert by_sink["products"]["status"] == "success"
    assert by_sink["products"]["error_message"] is None
    assert result.failed == 1
    assert result.aggregate_status == "partial_success"


@pytest.mark.asyncio
async def test_evaluate_failed_job_full_load_zero_snapshot_with_prior_rows_failed(
    monkeypatch, pipe_with_tables
):
    """Full-load DROP_DATA can create a fresh empty snapshot before a later
    source error aborts the job. If a prior success had rows, do not mark that
    table green with 0 rows."""
    pipe, tables = pipe_with_tables
    await _set_table_sync_mode(pipe.id, "full_load")
    started = datetime.now(timezone.utc) - timedelta(minutes=1)

    conn = await asyncpg.connect(_asyncpg_dsn())
    try:
        prev_run_id = uuid.uuid4()
        await conn.execute(
            """
            INSERT INTO pipeline_runs (
                id, pipeline_id, run_number, status, triggered_by, started_at,
                total_tables, tables_succeeded, tables_failed,
                rows_read, rows_written, rows_errored
            ) VALUES ($1, $2, 1, 'success', 'manual', $3, 1, 1, 0, 0, 1234, 0)
            """,
            prev_run_id,
            pipe.id,
            started - timedelta(days=1),
        )
        await conn.execute(
            """
            INSERT INTO pipeline_table_runs (
                id, run_id, pipeline_table_id, source_schema, source_table,
                sink_table, ordinal, status, rows_read, rows_written,
                rows_errored, started_at, finished_at
            ) VALUES ($1, $2, $3, 'public', 'customers', 'customers', 0,
                      'success', 0, 1234, 0, $4, $4)
            """,
            uuid.uuid4(),
            prev_run_id,
            tables[0].id,
            started - timedelta(days=1),
        )
    finally:
        await conn.close()

    run_id = await _mk_run_with_table_runs(pipe, tables, started_at=started)
    fresh = int((started + timedelta(seconds=10)).timestamp() * 1000)
    _install_fake_catalog(monkeypatch, {
        # Fresh empty snapshot after DROP_DATA, but previous success had rows.
        ("raw", "customers"): _FakeTable(_FakeSnapshot(fresh, {"total-records": "0"})),
        ("raw", "orders"): _FakeTable(_FakeSnapshot(fresh, {"total-records": "200"})),
        ("raw", "products"): _FakeTable(_FakeSnapshot(fresh, {"total-records": "5"})),
    })

    result = await PipelinePostmortemService(_asyncpg_dsn()).evaluate_run(
        run_id,
        fallback_error=(
            'Error : 29532, Sql = SELECT * FROM public.orders src, '
            'Error Msg = ORA-29532'
        ),
    )

    by_sink = {r["sink_table"]: r for r in await _fetch_table_runs(run_id)}
    assert by_sink["customers"]["status"] == "failed"
    assert "snapshot 0 dòng" in by_sink["customers"]["error_message"]
    assert by_sink["orders"]["status"] == "success"
    assert by_sink["products"]["status"] == "success"
    assert result.failed == 1
    assert result.aggregate_status == "partial_success"


@pytest.mark.asyncio
async def test_evaluate_failed_first_full_load_delete_snapshot_is_failed(
    monkeypatch, pipe_with_tables
):
    """A failed first full-load may leave only DROP_DATA's fresh DELETE
    snapshot. The timestamp is fresh but it is not evidence that the source
    read or sink commit completed."""
    pipe, tables = pipe_with_tables
    await _set_table_sync_mode(pipe.id, "full_load")
    started = datetime.now(timezone.utc) - timedelta(minutes=1)
    run_id = await _mk_run_with_table_runs(
        pipe, [tables[0]], started_at=started
    )
    fresh = int((started + timedelta(seconds=10)).timestamp() * 1000)
    _install_fake_catalog(monkeypatch, {
        ("raw", "customers"): _FakeTable(
            _FakeSnapshot(fresh, {"operation": "delete", "total-records": "0"})
        ),
    })

    result = await PipelinePostmortemService(_asyncpg_dsn()).evaluate_run(
        run_id,
        raw_terminal_status="failed",
    )

    row = (await _fetch_table_runs(run_id))[0]
    assert row["status"] == "failed"
    assert "SeaTunnel job FAILED" in row["error_message"]
    assert result.failed == 1
    assert result.succeeded == 0
    assert result.aggregate_status == "failed"


@pytest.mark.asyncio
async def test_evaluate_incremental_no_snapshot_is_failed(
    monkeypatch, pipe_with_tables
):
    """[2026-06-01 review] no_snapshot (bảng CHƯA TỪNG tạo sink / NoSuchTable)
    KHÔNG lenient dù incremental — để không che lỗi first-run/watermark sai.
    Chỉ 'stale_snapshot' (đã có snapshot cũ) mới = no-new-data success."""
    pipe, tables = pipe_with_tables
    await _set_table_sync_mode(pipe.id, "incremental")
    started = datetime.now(timezone.utc) - timedelta(minutes=1)
    run_id = await _mk_run_with_table_runs(pipe, tables, started_at=started)
    fresh = int((started + timedelta(seconds=10)).timestamp() * 1000)
    _install_fake_catalog(monkeypatch, {
        ("raw", "customers"): _FakeTable(_FakeSnapshot(fresh, {"added-records": "10"})),
        ("raw", "orders"): _FakeTable(_FakeSnapshot(fresh, {"added-records": "20"})),
        # products KHÔNG có trong catalog → NoSuchTable → no_snapshot → failed.
    })
    result = await PipelinePostmortemService(_asyncpg_dsn()).evaluate_run(run_id)
    by_sink = {r["sink_table"]: r for r in await _fetch_table_runs(run_id)}
    assert by_sink["products"]["status"] == "failed"   # never-created → failed
    assert result.failed == 1
    assert result.aggregate_status == "partial_success"


@pytest.mark.asyncio
async def test_evaluate_empty_first_slice_is_success_but_cursor_first_run_is_not(
    monkeypatch, pipe_with_tables
):
    """A day slice / rolling window with no row yet (table created, nothing
    committed) is an empty result; the slice is read again next run. A
    cumulative `> cursor` first run that commits nothing still fails."""
    pipe, tables = pipe_with_tables
    await _set_table_sync_mode(pipe.id, "incremental")
    conn = await asyncpg.connect(_asyncpg_dsn())
    try:
        await conn.execute(
            "UPDATE pipeline_tables SET watermark_column='updated_at', watermark_initial=$2 "
            "WHERE pipeline_id=$1 AND sink_table='customers'",
            pipe.id, "{{ run_date_offset(days=-6) }}..{{ run_date }}",
        )
        await conn.execute(
            "UPDATE pipeline_tables SET watermark_column='updated_at', watermark_initial='2026-01-01' "
            "WHERE pipeline_id=$1 AND sink_table='orders'",
            pipe.id,
        )
    finally:
        await conn.close()
    started = datetime.now(timezone.utc) - timedelta(minutes=1)
    run_id = await _mk_run_with_table_runs(pipe, tables, started_at=started)
    fresh = int((started + timedelta(seconds=10)).timestamp() * 1000)
    _install_fake_catalog(monkeypatch, {
        ("raw", "customers"): _FakeTable(None),   # window empty: created, no snapshot
        ("raw", "orders"): _FakeTable(None),      # cursor first run read nothing
        ("raw", "products"): _FakeTable(_FakeSnapshot(fresh, {"added-records": "5"})),
    })
    await PipelinePostmortemService(_asyncpg_dsn()).evaluate_run(run_id)
    by_sink = {r["sink_table"]: r for r in await _fetch_table_runs(run_id)}
    assert by_sink["customers"]["status"] == "success"
    assert by_sink["customers"]["rows_written"] == 0
    assert by_sink["orders"]["status"] == "failed"
    assert by_sink["products"]["status"] == "success"


@pytest.mark.asyncio
async def test_evaluate_raises_on_missing_run():
    service = PipelinePostmortemService(_asyncpg_dsn())
    with pytest.raises(ValueError, match="not found"):
        await service.evaluate_run(str(uuid.uuid4()))


# ─── finalize_table_runs orchestration helper: flag-OFF preservation ─────
def _patch_orchestration_dsn(monkeypatch):
    """Orchestration helpers compute `asyncpg_dsn()` from settings.DATABASE_URL
    (prod DB). Tests live in TEST_DATABASE_URL; redirect for the duration
    of the test so finalize_table_runs sees the same rows we set up."""
    monkeypatch.setattr(settings, "DATABASE_URL", settings.TEST_DATABASE_URL)


@pytest.mark.asyncio
async def test_finalize_flag_off_uses_legacy_marking(
    monkeypatch, pipe_with_tables
):
    """When BATCH_PARTIAL_SUCCESS_ENABLED=False, the helper must call the
    legacy mark_table_runs_terminal path verbatim and NEVER touch Iceberg.
    Catches regressions where someone hard-codes the new path or forgets
    the flag check."""
    _patch_orchestration_dsn(monkeypatch)
    monkeypatch.setattr(
        settings, "BATCH_PARTIAL_SUCCESS_ENABLED", False
    )
    pipe, tables = pipe_with_tables
    started = datetime.now(timezone.utc) - timedelta(minutes=1)
    started_ts = started.timestamp()
    run_id = await _mk_run_with_table_runs(pipe, tables, started_at=started)

    # Install a poisoned catalog — if the legacy path accidentally hits
    # Iceberg the test will blow up here.
    _install_fake_catalog(monkeypatch, {
        ("raw", "customers"): RuntimeError("Iceberg must NOT be called"),
        ("raw", "orders"): RuntimeError("Iceberg must NOT be called"),
        ("raw", "products"): RuntimeError("Iceberg must NOT be called"),
    })

    # Call the orchestration helper directly (imported lazily inside the fn).
    from orchestration.assets._pipeline_run_db import finalize_table_runs

    status = await finalize_table_runs(
        run_id,
        seatunnel_job_id="seatunnel-legacy-001",
        raw_terminal_status="failed",
        error_message="Legacy fallback test",
        total_rows_read=900,
        total_rows_written=900,
        started_ts=started_ts,
    )
    # Legacy: aggregate is the raw status unchanged.
    assert status == "failed"
    rows = await _fetch_table_runs(run_id)
    # All 3 tables marked failed via equal-split legacy logic.
    assert all(r["status"] == "failed" for r in rows)
    # seatunnel_job_id is NOT propagated through legacy mark_table_runs_terminal
    # (only the postmortem path sets it). Assert NULL so the column meaning
    # stays well-defined.
    assert all(r["seatunnel_job_id"] is None for r in rows)


@pytest.mark.asyncio
async def test_finalize_flag_on_invokes_postmortem(
    monkeypatch, pipe_with_tables
):
    """Flip the flag ON, install a fake Iceberg catalog with mixed outcomes,
    and verify finalize_table_runs returns 'partial_success' + updates
    per-table rows accordingly."""
    _patch_orchestration_dsn(monkeypatch)
    monkeypatch.setattr(
        settings, "BATCH_PARTIAL_SUCCESS_ENABLED", True
    )
    monkeypatch.setattr(settings, "USE_ICEBERG_SINK", True)
    pipe, tables = pipe_with_tables
    started = datetime.now(timezone.utc) - timedelta(minutes=1)
    started_ts = started.timestamp()
    run_id = await _mk_run_with_table_runs(pipe, tables, started_at=started)

    snap_ts = int((started + timedelta(seconds=10)).timestamp() * 1000)
    _install_fake_catalog(monkeypatch, {
        ("raw", "customers"): _FakeTable(
            _FakeSnapshot(snap_ts, {"added-records": "100"})
        ),
        # orders never reached sink
        # products never reached sink
    })

    from orchestration.assets._pipeline_run_db import finalize_table_runs

    status = await finalize_table_runs(
        run_id,
        seatunnel_job_id="seatunnel-pm-001",
        raw_terminal_status="failed",
        error_message="SeaTunnel job FAILED on table #2",
        total_rows_read=300,
        total_rows_written=100,
        started_ts=started_ts,
    )
    assert status == "partial_success"
    rows = await _fetch_table_runs(run_id)
    by_sink = {r["sink_table"]: r for r in rows}
    assert by_sink["customers"]["status"] == "success"
    assert by_sink["orders"]["status"] == "failed"
    assert by_sink["products"]["status"] == "failed"
    # seatunnel_job_id propagated by postmortem path.
    assert by_sink["customers"]["seatunnel_job_id"] == "seatunnel-pm-001"


@pytest.mark.asyncio
async def test_finalize_postmortem_failure_falls_back_to_legacy(
    monkeypatch, pipe_with_tables
):
    """If post-mortem raises (e.g. catalog init blows up), the helper must
    log + fall through to legacy marking so the run lifecycle can complete.
    The orchestrator MUST NOT be left hanging on a half-finalized run."""
    _patch_orchestration_dsn(monkeypatch)
    monkeypatch.setattr(
        settings, "BATCH_PARTIAL_SUCCESS_ENABLED", True
    )
    monkeypatch.setattr(settings, "USE_ICEBERG_SINK", True)
    pipe, tables = pipe_with_tables
    started = datetime.now(timezone.utc) - timedelta(minutes=1)
    started_ts = started.timestamp()
    run_id = await _mk_run_with_table_runs(pipe, tables, started_at=started)

    # Force the SERVICE to raise — patch evaluate_run on the class.
    async def _boom(*args, **kwargs):
        raise RuntimeError("Catalog init exploded")

    monkeypatch.setattr(
        "app.services.pipeline_postmortem_service."
        "PipelinePostmortemService.evaluate_run",
        _boom,
    )

    from orchestration.assets._pipeline_run_db import finalize_table_runs

    status = await finalize_table_runs(
        run_id,
        seatunnel_job_id="seatunnel-fallback-001",
        raw_terminal_status="failed",
        error_message="real error",
        total_rows_read=50,
        total_rows_written=50,
        started_ts=started_ts,
    )
    # Falls back to legacy: status mirrors raw_terminal_status.
    assert status == "failed"
    rows = await _fetch_table_runs(run_id)
    assert all(r["status"] == "failed" for r in rows)
