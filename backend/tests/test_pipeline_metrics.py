"""Pipeline metrics tests — Phase 3.8 (D-053 Amended).

Scope:
- Unit: static methods _compute_success_rate / _last_success / _avg_and_trend
  / _next_run / _parse_window
- HTTP integration: GET /pipelines/{id}/metrics
  - happy path: 4 success + 1 failed → percent=80, last_success populated
  - empty: pipeline chưa có run → 0/null
  - invalid window → 400 ValidationException
  - 404 pipeline không tồn tại
  - RBAC: DA → 403
"""
from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone

import pytest
import pytest_asyncio
from httpx import AsyncClient
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.exceptions import NotFoundException, ValidationException
from app.core.security import encrypt_password, hash_password
from app.models.connection import Connection
from app.models.pipeline import Pipeline
from app.models.pipeline_run import PipelineRun
from app.models.user import User
from app.services.pipeline_metrics_service import PipelineMetricsService


# ─── Autouse: redirect dbt codegen tmp_path ──────────────────────────────
@pytest.fixture(autouse=True)
def _patch_dbt_root(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "DBT_PROJECT_DIR", str(tmp_path))
    return tmp_path


# ─── Helpers ─────────────────────────────────────────────────────────────
async def _login(client: AsyncClient, username: str, password: str) -> str:
    res = await client.post(
        "/api/v1/auth/login", json={"username": username, "password": password}
    )
    assert res.status_code == 200, res.text
    return res.json()["access_token"]


async def _admin_token(client: AsyncClient) -> str:
    return await _login(client, "admin", "Admin@123456")


def _mk_run(
    pipeline_id: uuid.UUID,
    run_number: int,
    status: str = "success",
    duration: int | None = 10,
    rows_written: int = 100,
    started_at: datetime | None = None,
) -> PipelineRun:
    """Build PipelineRun ORM instance (chưa add session).

    Set `id` rõ ràng vì unit test không flush qua session (default value
    chỉ chạy khi commit), nhưng Pydantic schema yêu cầu UUID không None."""
    now = datetime.now(timezone.utc)
    started = started_at or (now - timedelta(hours=run_number))
    finished = started + timedelta(seconds=duration) if duration else None
    return PipelineRun(
        id=uuid.uuid4(),
        pipeline_id=pipeline_id,
        run_number=run_number,
        status=status,
        triggered_by="manual",
        started_at=started,
        finished_at=finished,
        duration_seconds=duration,
        rows_written=rows_written,
        rows_read=rows_written,
    )


# ═══ UNIT TESTS — static methods (no DB) ════════════════════════════════


class TestParseWindow:
    def test_valid_windows(self):
        assert PipelineMetricsService._parse_window("1d") == 1
        assert PipelineMetricsService._parse_window("7d") == 7
        assert PipelineMetricsService._parse_window("30d") == 30

    def test_invalid_window_raises(self):
        with pytest.raises(ValidationException):
            PipelineMetricsService._parse_window("99d")
        with pytest.raises(ValidationException):
            PipelineMetricsService._parse_window("")


class TestComputeSuccessRate:
    def test_all_success(self):
        pid = uuid.uuid4()
        runs = [_mk_run(pid, i, status="success") for i in range(1, 5)]
        r = PipelineMetricsService._compute_success_rate(runs)
        assert r.total == 4
        assert r.success == 4
        assert r.failed == 0
        assert r.percent == 100

    def test_mixed(self):
        pid = uuid.uuid4()
        runs = [_mk_run(pid, i, status="success") for i in range(1, 13)]
        runs += [_mk_run(pid, i, status="failed") for i in range(13, 15)]
        r = PipelineMetricsService._compute_success_rate(runs)
        # 12/14 = 85.7% → round to 86
        assert r.total == 14
        assert r.success == 12
        assert r.failed == 2
        assert r.percent == 86

    def test_empty(self):
        r = PipelineMetricsService._compute_success_rate([])
        assert r.total == 0
        assert r.percent == 0

    def test_partial_success_counts_as_failed(self):
        """D-028: partial_success (1+ table failed) treated as failed for
        reliability metric — operator phải biết có vấn đề."""
        pid = uuid.uuid4()
        runs = [
            _mk_run(pid, 1, status="success"),
            _mk_run(pid, 2, status="partial_success"),
            _mk_run(pid, 3, status="canceled"),
        ]
        r = PipelineMetricsService._compute_success_rate(runs)
        assert r.success == 1
        assert r.failed == 2  # partial_success + canceled

    def test_pending_running_excluded_from_reliability_denominator(self):
        pid = uuid.uuid4()
        runs = [
            _mk_run(pid, 1, status="success"),
            _mk_run(pid, 2, status="running"),
            _mk_run(pid, 3, status="pending"),
        ]
        r = PipelineMetricsService._compute_success_rate(runs)
        assert r.success == 1
        assert r.failed == 0  # running/pending không tính failed
        assert r.total == 1
        assert r.percent == 100

    def test_only_non_terminal_runs_do_not_create_zero_percent_health(self):
        pid = uuid.uuid4()
        runs = [
            _mk_run(pid, 1, status="running"),
            _mk_run(pid, 2, status="pending"),
        ]
        r = PipelineMetricsService._compute_success_rate(runs)
        assert r.total == 0
        assert r.success == 0
        assert r.failed == 0
        assert r.percent == 0


class TestLastSuccess:
    def test_picks_most_recent_success(self):
        pid = uuid.uuid4()
        # runs DESC theo started_at — run_number=1 mới nhất
        runs = [
            _mk_run(pid, 1, status="failed"),  # mới nhất, failed
            _mk_run(pid, 2, status="success", rows_written=500),  # last success
            _mk_run(pid, 3, status="success", rows_written=100),  # cũ hơn
        ]
        r = PipelineMetricsService._last_success(runs)
        assert r is not None
        assert r.rows == 500
        assert r.duration_seconds == 10

    def test_no_success_returns_none(self):
        pid = uuid.uuid4()
        runs = [_mk_run(pid, i, status="failed") for i in range(1, 4)]
        assert PipelineMetricsService._last_success(runs) is None

    def test_empty_returns_none(self):
        assert PipelineMetricsService._last_success([]) is None


class TestAvgAndTrend:
    def test_empty(self):
        avg, trend = PipelineMetricsService._avg_and_trend([])
        assert avg == 0
        assert trend == "stable"

    def test_single_success(self):
        pid = uuid.uuid4()
        runs = [_mk_run(pid, 1, status="success", duration=10)]
        avg, trend = PipelineMetricsService._avg_and_trend(runs)
        assert avg == 10
        assert trend == "stable"  # < _TREND_MIN_RUNS

    def test_increasing(self):
        """Newer runs slower than older → trend=increasing.

        runs DESC theo started_at: index 0 = mới nhất. Để mới chậm hơn cũ
        thì index 0..mid có duration cao hơn index mid.."""
        pid = uuid.uuid4()
        # 6 runs, newer half: 15,15,15 ; older half: 5,5,5 → ratio 3 > 1.2
        durs = [15, 15, 15, 5, 5, 5]
        runs = [
            _mk_run(pid, i + 1, status="success", duration=d)
            for i, d in enumerate(durs)
        ]
        avg, trend = PipelineMetricsService._avg_and_trend(runs)
        assert avg == 10  # (15*3 + 5*3) / 6
        assert trend == "increasing"

    def test_decreasing(self):
        pid = uuid.uuid4()
        # newer half 5,5,5 ; older 15,15,15 → ratio 5/15=0.33 < 0.8
        durs = [5, 5, 5, 15, 15, 15]
        runs = [
            _mk_run(pid, i + 1, status="success", duration=d)
            for i, d in enumerate(durs)
        ]
        _, trend = PipelineMetricsService._avg_and_trend(runs)
        assert trend == "decreasing"

    def test_stable(self):
        pid = uuid.uuid4()
        # newer 10,10,10 ; older 11,11,11 → ratio 0.91 in [0.8, 1.2]
        durs = [10, 10, 10, 11, 11, 11]
        runs = [
            _mk_run(pid, i + 1, status="success", duration=d)
            for i, d in enumerate(durs)
        ]
        _, trend = PipelineMetricsService._avg_and_trend(runs)
        assert trend == "stable"

    def test_failed_runs_ignored_for_duration(self):
        """Failed runs không có duration → không nên ảnh hưởng avg/trend."""
        pid = uuid.uuid4()
        runs = [
            _mk_run(pid, 1, status="success", duration=10),
            _mk_run(pid, 2, status="failed", duration=None),
            _mk_run(pid, 3, status="success", duration=10),
        ]
        avg, _ = PipelineMetricsService._avg_and_trend(runs)
        assert avg == 10  # chỉ tính 2 success runs


class TestNextRun:
    @staticmethod
    def _pipe(schedule_type: str, cron: str | None = None) -> Pipeline:
        p = Pipeline()
        p.schedule_type = schedule_type
        p.cron_expression = cron
        return p

    def test_manual(self):
        r = PipelineMetricsService._next_run(self._pipe("manual"))
        assert r.type == "manual"
        assert r.cron is None

    def test_cron_scheduled(self):
        r = PipelineMetricsService._next_run(
            self._pipe("cron", "0 */6 * * *")
        )
        assert r.type == "scheduled"
        assert r.schedule_type == "cron"
        assert r.cron == "0 */6 * * *"

    def test_event(self):
        r = PipelineMetricsService._next_run(self._pipe("event"))
        assert r.type == "event"


# ═══ HTTP INTEGRATION TESTS ══════════════════════════════════════════════


@pytest_asyncio.fixture
async def src_conn(db_session: AsyncSession, admin_user: User) -> Connection:
    ct, iv = encrypt_password("dummy_pwd")
    c = Connection(
        name="metrics_src_pg",
        slug="metrics_src_pg",
        db_type="postgresql",
        host="postgres",
        port=5432,
        database_name="dataplatform_test",
        username="root",
        encrypted_password=ct,
        password_iv=iv,
        ssl_enabled=False,
        conn_timeout=10,
        max_pool_size=5,
        roles=["source"],
        description="Metrics test source",
        created_by=admin_user.id,
        last_test_status="untested",
    )
    db_session.add(c)
    await db_session.commit()
    await db_session.refresh(c)
    return c


@pytest_asyncio.fixture
async def da_user(db_session: AsyncSession) -> User:
    u = User(
        username="metrics_da",
        email="metrics_da@example.com",
        full_name="DA",
        hashed_password=hash_password("Dapass@123"),
        roles=["da"],
        is_active=True,
    )
    db_session.add(u)
    await db_session.commit()
    await db_session.refresh(u)
    return u


async def _create_pipeline(
    client: AsyncClient, src_id: uuid.UUID, name: str = "metrics_pipe"
) -> str:
    """Tạo pipeline qua API, trả pipeline_id."""
    token = await _admin_token(client)
    payload = {
        "name": name,
        "source_connection_id": str(src_id),
        "source_schema": "public",
        "source_table": "orders",
        "sink_database": "datalake",
        "sink_schema": "raw",
        "sink_table": "orders",
        "sync_mode": "full_load",
        "field_mappings": [
            {"source": "id", "sink": "order_id", "transform": "NONE"}
        ],
        "batch_size": 5000,
        "parallelism": 2,
        "error_handling": "abort_job",
        "schedule_type": "manual",
        "retry_count": 3,
        "retry_interval_minutes": 5,
    }
    res = await client.post(
        "/api/v1/pipelines",
        headers={"Authorization": f"Bearer {token}"},
        json=payload,
    )
    assert res.status_code == 201, res.text
    return res.json()["id"]


@pytest.mark.asyncio
async def test_metrics_empty_pipeline_returns_zeros(
    client: AsyncClient, src_conn: Connection
):
    """Pipeline chưa có run nào → trả 0/null, không 404."""
    token = await _admin_token(client)
    pid = await _create_pipeline(client, src_conn.id, "empty_pipe")
    res = await client.get(
        f"/api/v1/pipelines/{pid}/metrics",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert res.status_code == 200, res.text
    body = res.json()
    assert body["window"] == "7d"
    assert body["success_rate"]["total"] == 0
    assert body["success_rate"]["percent"] == 0
    assert body["last_success"] is None
    assert body["avg_duration_seconds"] == 0
    assert body["duration_trend"] == "stable"
    assert body["next_run"]["type"] == "manual"


@pytest.mark.asyncio
async def test_metrics_happy_path(
    client: AsyncClient, db_session: AsyncSession, src_conn: Connection
):
    """4 success + 1 failed trong 7d → percent=80, last_success populated."""
    token = await _admin_token(client)
    pid = await _create_pipeline(client, src_conn.id, "happy_pipe")
    pipeline_uuid = uuid.UUID(pid)

    # Insert 5 runs trực tiếp qua db_session (bypass trigger để tránh Dagster)
    runs = [
        _mk_run(pipeline_uuid, 1, status="success", duration=12, rows_written=500),
        _mk_run(pipeline_uuid, 2, status="failed", duration=None),
        _mk_run(pipeline_uuid, 3, status="success", duration=10, rows_written=200),
        _mk_run(pipeline_uuid, 4, status="success", duration=8, rows_written=150),
        _mk_run(pipeline_uuid, 5, status="success", duration=15, rows_written=300),
    ]
    for r in runs:
        db_session.add(r)
    await db_session.commit()

    res = await client.get(
        f"/api/v1/pipelines/{pid}/metrics?window=7d",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert res.status_code == 200, res.text
    body = res.json()
    assert body["success_rate"]["total"] == 5
    assert body["success_rate"]["success"] == 4
    assert body["success_rate"]["failed"] == 1
    assert body["success_rate"]["percent"] == 80
    assert body["last_success"] is not None
    # run_number=1 mới nhất (smaller hours_ago) — rows_written=500
    assert body["last_success"]["rows"] == 500
    assert body["last_success"]["duration_seconds"] == 12
    # avg = (12+10+8+15)/4 = 11.25 → int 11
    assert body["avg_duration_seconds"] == 11


@pytest.mark.asyncio
async def test_metrics_counts_runs_that_failed_before_starting(
    client: AsyncClient, db_session: AsyncSession, src_conn: Connection
):
    """A run refused at preflight never gets `started_at`, and used to vanish.

    Live shape, 2026-09-23: the 04:30 scheduled BSS run and four retries
    failed on an invalid source view before SeaTunnel started; the data was
    four hours late and the tile read "100% · 8/8". Those are failures.
    """
    token = await _admin_token(client)
    pid = await _create_pipeline(client, src_conn.id, "preflight_pipe")
    pipeline_uuid = uuid.UUID(pid)

    db_session.add(_mk_run(pipeline_uuid, 1, status="success", duration=10))
    for n in (2, 3, 4):
        refused = _mk_run(pipeline_uuid, n, status="failed", duration=None)
        refused.started_at = None
        db_session.add(refused)
    await db_session.commit()

    res = await client.get(
        f"/api/v1/pipelines/{pid}/metrics?window=7d",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert res.status_code == 200, res.text
    rate = res.json()["success_rate"]
    assert rate["total"] == 4
    assert rate["failed"] == 3
    assert rate["percent"] == 25


@pytest.mark.asyncio
async def test_metrics_invalid_window_422(
    client: AsyncClient, src_conn: Connection
):
    """ValidationException → 422 (codebase convention,
    docs/03_RBAC_VA_API_CONTRACT.md)."""
    token = await _admin_token(client)
    pid = await _create_pipeline(client, src_conn.id, "invalid_w_pipe")
    res = await client.get(
        f"/api/v1/pipelines/{pid}/metrics?window=99d",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert res.status_code == 422
    assert res.json()["error"]["code"] == "validation_error"


@pytest.mark.asyncio
async def test_metrics_pipeline_not_found_404(
    client: AsyncClient, admin_user: User
):
    token = await _admin_token(client)
    fake_id = uuid.uuid4()
    res = await client.get(
        f"/api/v1/pipelines/{fake_id}/metrics",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert res.status_code == 404


@pytest.mark.asyncio
async def test_metrics_rbac_da_403(
    client: AsyncClient, db_session: AsyncSession, src_conn: Connection, da_user: User
):
    pid = await _create_pipeline(client, src_conn.id, "rbac_pipe")
    da_token = await _login(client, "metrics_da", "Dapass@123")
    res = await client.get(
        f"/api/v1/pipelines/{pid}/metrics",
        headers={"Authorization": f"Bearer {da_token}"},
    )
    assert res.status_code == 403


@pytest.mark.asyncio
async def test_metrics_unauthenticated_401(client: AsyncClient):
    fake_id = uuid.uuid4()
    res = await client.get(f"/api/v1/pipelines/{fake_id}/metrics")
    assert res.status_code == 401
