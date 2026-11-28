"""Pipeline trigger + runs tests (M2-D Phase 3.1).

Scope:
- Unit: substitute placeholders + resolve last_watermark
- Service: trigger với mock DagsterClient
  - status='active' bắt buộc → 'draft' raise ValidationException
  - decrypt password OK → run created với dagster_run_id
  - DagsterClientError → run.status='failed' + raise
  - run_number monotonic
- HTTP:
  - POST /trigger → 202 {run_id, dagster_run_id, status='pending'}
  - GET /runs paginated
  - GET /runs/{id}/logs → events từ mock Dagster
  - cross-pipeline run_id → 404
  - DA/Business → 403
"""
from __future__ import annotations

import json
from typing import Any, Optional
from uuid import UUID, uuid4

import pytest
import pytest_asyncio
from httpx import AsyncClient
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.security import encrypt_password, hash_password
from app.integrations.dagster_client import DagsterClient, DagsterClientError
from app.models.connection import Connection
from app.models.pipeline import Pipeline
from app.models.pipeline_run import PipelineRun
from app.models.user import User
from app.repositories.connection_repository import ConnectionRepository
from app.repositories.pipeline_repository import PipelineRepository
from app.repositories.pipeline_run_repository import PipelineRunRepository
from app.services.pipeline_run_service import (
    PipelineRunService,
    _resolve_last_watermark,
    _substitute_placeholders,
)


# ─── Autouse: redirect dbt codegen tmp_path (giống test_pipelines.py) ─────
@pytest.fixture(autouse=True)
def _patch_dbt_root(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "DBT_PROJECT_DIR", str(tmp_path))
    from app.services import singlestore_target_guard
    async def empty_target_catalog(_names):
        return []
    monkeypatch.setattr(singlestore_target_guard, "existing_managed_tables", empty_target_catalog)
    monkeypatch.setattr(settings, "LAKEHOUSE_URL", "mysql://test:test@unreachable-test-target:3306/batch_test")
    monkeypatch.setattr(settings, "STARROCKS_URL", "mysql://test:test@unreachable-test-target:3306/batch_test")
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


@pytest_asyncio.fixture
async def da_user(db_session: AsyncSession) -> User:
    u = User(
        username="da_user",
        email="da@example.com",
        full_name="DA",
        hashed_password=hash_password("Dapass@123"),
        roles=["da"],
        is_active=True,
    )
    db_session.add(u)
    await db_session.commit()
    await db_session.refresh(u)
    return u


@pytest_asyncio.fixture
async def src_conn(db_session: AsyncSession, admin_user: User) -> Connection:
    ct, iv = encrypt_password("real_src_pwd")
    c = Connection(
        name="run_src_pg",
        slug="run_src_pg",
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


def _mk_payload(name: str, src_id: UUID, **overrides) -> dict:
    base = {
        "name": name,
        "source_connection_id": str(src_id),
        "source_schema": "public",
        "source_table": "orders",
        "sink_database": "datalake",
        "sink_schema": "raw",
        "sink_table": "orders",
        "sync_mode": "full_load",
        "field_mappings": [
            {"source": "id", "sink": "order_id", "transform": "NONE"},
        ],
        "batch_size": 5000,
        "parallelism": 2,
        "error_handling": "abort_job",
        "schedule_type": "manual",
        "retry_count": 3,
        "retry_interval_minutes": 5,
    }
    base.update(overrides)
    return base


# ─── Mock Dagster ────────────────────────────────────────────────────────
class _MockDagster:
    """Drop-in mock cho DagsterClient — interface tối thiểu."""

    def __init__(
        self,
        run_id: str = "dagster-mock-001",
        raise_on_launch: Optional[Exception] = None,
        logs_payload: Optional[dict[str, Any]] = None,
        run_status: Optional[str] = None,
        raise_on_status: Optional[Exception] = None,
    ):
        self.run_id = run_id
        self.raise_on_launch = raise_on_launch
        # [2026-06-23] Trạng thái Dagster trả cho get_run_status (đối soát run
        # mồ côi). None → run vẫn "STARTED" (đang sống). raise_on_status mô
        # phỏng API lỗi / run không tồn tại.
        self.run_status = run_status
        self.raise_on_status = raise_on_status
        self.logs_payload = logs_payload or {
            "cursor": "cursor-1",
            "events": [
                {"timestamp": "1", "level": "INFO", "message": "started"},
                {"timestamp": "2", "level": "INFO", "message": "finished"},
            ],
        }
        self.launch_calls: list[dict[str, Any]] = []
        self.logs_calls: list[tuple[str, Optional[str]]] = []
        self.terminate_calls: list[str] = []

    async def launch_run(
        self, job_name: str, run_config: dict[str, Any], tags=None
    ) -> str:
        self.launch_calls.append(
            {"job_name": job_name, "run_config": run_config, "tags": tags}
        )
        if self.raise_on_launch:
            raise self.raise_on_launch
        return self.run_id

    async def get_run_logs(self, run_id: str, cursor: Optional[str] = None):
        self.logs_calls.append((run_id, cursor))
        return self.logs_payload

    async def get_run_status(self, run_id: str) -> dict[str, Any]:
        if self.raise_on_status:
            raise self.raise_on_status
        return {
            "status": self.run_status or "STARTED",
            "startTime": 1.0,
            "endTime": 2.0 if self.run_status else None,
        }

    async def terminate_run(self, run_id: str) -> dict[str, Any]:
        self.terminate_calls.append(run_id)
        return {"ok": True, "status": None, "message": None}

    async def aclose(self):
        return None


# ─── Unit: substitute + watermark ────────────────────────────────────────
def test_substitute_placeholders_replaces_all_three():
    hocon = (
        'password = "${SOURCE_PASSWORD}"\n'
        'sink_pwd = "${SINK_PASSWORD}"\n'
        "WHERE updated_at > '${LAST_WATERMARK}'"
    )
    out = _substitute_placeholders(
        hocon, source_password="src_p", sink_password="sink_p", last_watermark="2026-05-13"
    )
    assert "${SOURCE_PASSWORD}" not in out
    assert "${SINK_PASSWORD}" not in out
    assert "${LAST_WATERMARK}" not in out
    assert "src_p" in out
    assert "sink_p" in out
    assert "2026-05-13" in out


def test_substitute_placeholders_supports_per_table_backfill_ranges():
    hocon = (
        "WHERE DAY_KEY > '${LAST_WATERMARK__customers}'\n"
        "WHERE DAY_KEY > '${LAST_WATERMARK__orders}'"
    )
    out = _substitute_placeholders(
        hocon,
        source_password="",
        sink_password="",
        last_watermark="",
        backfill_ranges_by_sink={"orders": ("20260618", "20260618")},
    )
    assert "DAY_KEY >= '20260618' AND DAY_KEY <= '20260618'" in out
    assert "${LAST_WATERMARK__orders}" not in out
    assert "${LAST_WATERMARK__customers}" not in out


def test_resolve_last_watermark_default_empty():
    pipe = Pipeline(
        name="x", source_connection_id=uuid4(), source_table="t",
        sink_table="t", last_sync_state=None,
    )
    assert _resolve_last_watermark(pipe) == ""

    pipe.last_sync_state = {"last_value": "2026-05-10T23:59:59"}
    assert _resolve_last_watermark(pipe) == "2026-05-10T23:59:59"


# ─── Service trigger: status guard ──────────────────────────────────────
@pytest.mark.asyncio
async def test_trigger_rejected_when_pipeline_not_active(
    db_session: AsyncSession, admin_user: User, src_conn: Connection
):
    pipe = Pipeline(
        name="draft_pipe",
        source_connection_id=src_conn.id,
        source_schema="public",
        source_table="orders",
        sink_database="datalake",
        sink_schema="raw",
        sink_table="orders",
        sync_mode="full_load",
        seatunnel_job_config="dummy",
        status="draft",
        created_by=admin_user.id,
    )
    db_session.add(pipe)
    await db_session.commit()
    await db_session.refresh(pipe)

    mock = _MockDagster()
    svc = PipelineRunService(
        PipelineRunRepository(db_session),
        PipelineRepository(db_session),
        ConnectionRepository(db_session),
        dagster=mock,
    )
    from app.core.exceptions import ValidationException

    with pytest.raises(ValidationException):
        await svc.trigger(pipe.id, admin_user.id)
    assert mock.launch_calls == []  # KHÔNG được gọi Dagster


@pytest.mark.asyncio
async def test_trigger_creates_run_with_dagster_id(
    db_session: AsyncSession, admin_user: User, src_conn: Connection
):
    """End-to-end service: substitute password + launch + persist run."""
    pipe = Pipeline(
        name="active_pipe",
        source_connection_id=src_conn.id,
        source_schema="public",
        source_table="orders",
        sink_database="datalake",
        sink_schema="raw",
        sink_table="orders",
        sync_mode="incremental",
        watermark_column="updated_at",
        seatunnel_job_config=(
            'password = "${SOURCE_PASSWORD}"\n'
            "WHERE updated_at > '${LAST_WATERMARK}'"
        ),
        last_sync_state={"last_value": "2026-05-10"},
        status="active",
        created_by=admin_user.id,
    )
    db_session.add(pipe)
    await db_session.commit()
    await db_session.refresh(pipe)

    mock = _MockDagster(run_id="dagster-run-XYZ")
    svc = PipelineRunService(
        PipelineRunRepository(db_session),
        PipelineRepository(db_session),
        ConnectionRepository(db_session),
        dagster=mock,
    )
    run = await svc.trigger(pipe.id, admin_user.id, reason="smoke")

    assert run.dagster_run_id == "dagster-run-XYZ"
    assert run.status == "pending"
    assert run.triggered_by == "manual"
    assert run.triggered_by_user == admin_user.id
    assert run.run_number == 1

    # launch_run gets the watermark substituted but never the password: the
    # run config lands in Dagster's run storage, so the op resolves
    # ${SOURCE_PASSWORD} in memory at submit time instead.
    assert len(mock.launch_calls) == 1
    cfg = mock.launch_calls[0]["run_config"]
    sub_hocon = cfg["ops"]["ingest_pipeline"]["config"]["seatunnel_config"]
    assert "real_src_pwd" not in sub_hocon
    assert "${SOURCE_PASSWORD}" in sub_hocon
    assert "2026-05-10" in sub_hocon  # watermark
    assert "${LAST_WATERMARK}" not in sub_hocon

    # Stored config trong DB KHÔNG bị thay đổi (vẫn placeholder)
    await db_session.refresh(pipe)
    assert "${SOURCE_PASSWORD}" in pipe.seatunnel_job_config

    # tags include reason
    tags = mock.launch_calls[0]["tags"]
    assert any(t["key"] == "reason" and t["value"] == "smoke" for t in tags)


@pytest.mark.asyncio
async def test_queued_envelope_is_prepared_into_same_business_run(
    db_session: AsyncSession, admin_user: User, src_conn: Connection
):
    pipe = Pipeline(
        name="queued_envelope",
        source_connection_id=src_conn.id,
        source_schema="public",
        source_table="orders",
        sink_database="datalake",
        sink_schema="raw",
        sink_table="orders",
        sync_mode="incremental",
        watermark_column="updated_at",
        seatunnel_job_config='password = "${SOURCE_PASSWORD}"',
        status="active",
        created_by=admin_user.id,
    )
    db_session.add(pipe)
    await db_session.commit()
    await db_session.refresh(pipe)

    mock = _MockDagster(run_id="dagster-dispatch-or-ingest")
    svc = PipelineRunService(
        PipelineRunRepository(db_session),
        PipelineRepository(db_session),
        ConnectionRepository(db_session),
        dagster=mock,
    )
    envelope = await svc.enqueue(pipe.id, admin_user.id, reason="queued")
    prepared = await svc.trigger(
        pipe.id,
        admin_user.id,
        reason="queued",
        _existing_run_id=envelope.id,
    )

    assert prepared.id == envelope.id
    assert prepared.run_number == 1
    assert prepared.status == "pending"
    assert len(mock.launch_calls) == 2
    assert mock.launch_calls[0]["job_name"] == "pipeline_trigger_job"
    assert mock.launch_calls[1]["job_name"] == settings.DAGSTER_JOB_NAME
    runs, total = await PipelineRunRepository(db_session).list_by_pipeline(pipe.id)
    assert total == 1
    assert [run.id for run in runs] == [envelope.id]


@pytest.mark.asyncio
async def test_trigger_dagster_failure_marks_run_failed(
    db_session: AsyncSession, admin_user: User, src_conn: Connection
):
    pipe = Pipeline(
        name="dagster_down",
        source_connection_id=src_conn.id,
        source_table="orders",
        sink_database="datalake",
        sink_schema="raw",
        sink_table="orders",
        sync_mode="full_load",
        seatunnel_job_config="env { parallelism = 2 }",
        status="active",
        created_by=admin_user.id,
    )
    db_session.add(pipe)
    await db_session.commit()
    await db_session.refresh(pipe)

    mock = _MockDagster(raise_on_launch=DagsterClientError("connection refused"))
    svc = PipelineRunService(
        PipelineRunRepository(db_session),
        PipelineRepository(db_session),
        ConnectionRepository(db_session),
        dagster=mock,
    )
    with pytest.raises(DagsterClientError):
        await svc.trigger(pipe.id, admin_user.id)

    # Run vẫn được tạo (nhưng status='failed')
    runs, total = await PipelineRunRepository(db_session).list_by_pipeline(pipe.id)
    assert total == 1
    assert runs[0].status == "failed"
    assert "connection refused" in (runs[0].error_message or "")


@pytest.mark.asyncio
async def test_run_number_monotonic(
    db_session: AsyncSession, admin_user: User, src_conn: Connection
):
    pipe = Pipeline(
        name="multi_runs",
        source_connection_id=src_conn.id,
        source_table="orders",
        sink_database="datalake",
        sink_schema="raw",
        sink_table="orders",
        sync_mode="full_load",
        seatunnel_job_config="env {}",
        status="active",
        created_by=admin_user.id,
    )
    db_session.add(pipe)
    await db_session.commit()
    await db_session.refresh(pipe)

    mock = _MockDagster()
    svc = PipelineRunService(
        PipelineRunRepository(db_session),
        PipelineRepository(db_session),
        ConnectionRepository(db_session),
        dagster=mock,
    )
    # [2026-06-23] Guard "đang có run pending" (commit f7bb5b7) chặn trigger
    # khi run trước chưa terminal. Mock Dagster để run ở 'pending' nên phải
    # đánh dấu terminal giữa các lần trigger để test chuỗi run_number.
    r1 = await svc.trigger(pipe.id, admin_user.id)
    r1.status = "success"
    await db_session.commit()
    r2 = await svc.trigger(pipe.id, admin_user.id)
    r2.status = "success"
    await db_session.commit()
    r3 = await svc.trigger(pipe.id, admin_user.id)
    assert (r1.run_number, r2.run_number, r3.run_number) == (1, 2, 3)


@pytest.mark.asyncio
async def test_pipelines_sharing_a_source_run_side_by_side_within_its_readers(
    db_session: AsyncSession, admin_user: User, src_conn: Connection
):
    """Two small loads of one source no longer wait for each other (20/10/2026):
    each takes its readers from the source's budget and both launch."""
    pipes = []
    for suffix in ("a", "b"):
        pipe = Pipeline(
            name=f"shared_source_{suffix}",
            source_connection_id=src_conn.id,
            source_table=f"orders_{suffix}",
            sink_database="datalake",
            sink_schema="raw",
            sink_table=f"orders_{suffix}",
            sync_mode="full_load",
            seatunnel_job_config="env {}",
            status="active",
            parallelism=1,
            created_by=admin_user.id,
        )
        db_session.add(pipe)
        pipes.append(pipe)
    await db_session.commit()

    mock = _MockDagster()
    svc = PipelineRunService(
        PipelineRunRepository(db_session),
        PipelineRepository(db_session),
        ConnectionRepository(db_session),
        dagster=mock,
    )
    first = await svc.trigger(pipes[0].id, admin_user.id)
    second = await svc.trigger(pipes[1].id, admin_user.id)
    assert len(mock.launch_calls) == 2
    for run in (first, second):
        meta = run.run_metadata or {}
        assert meta["source_readers"] >= 1 and meta["source_reader_budget"] >= 2


@pytest.mark.asyncio
async def test_stale_run_on_shared_source_is_reconciled_before_launch(
    db_session: AsyncSession, admin_user: User, src_conn: Connection
):
    """An orphan from pipeline A must not block every pipeline on its source."""
    pipes = []
    for suffix in ("stale", "next"):
        pipe = Pipeline(
            name=f"shared_source_{suffix}",
            source_connection_id=src_conn.id,
            source_table=f"orders_{suffix}",
            sink_database="datalake",
            sink_schema="raw",
            sink_table=f"orders_{suffix}",
            sync_mode="full_load",
            seatunnel_job_config="env {}",
            status="active",
            created_by=admin_user.id,
        )
        db_session.add(pipe)
        pipes.append(pipe)
    await db_session.commit()

    stale = PipelineRun(
        pipeline_id=pipes[0].id,
        run_number=1,
        dagster_run_id="dagster-orphan",
        status="running",
        triggered_by="manual",
    )
    db_session.add(stale)
    await db_session.commit()

    mock = _MockDagster(run_status="FAILURE")
    svc = PipelineRunService(
        PipelineRunRepository(db_session),
        PipelineRepository(db_session),
        ConnectionRepository(db_session),
        dagster=mock,
    )
    launched = await svc.trigger(pipes[1].id, admin_user.id)

    await db_session.refresh(stale)
    assert stale.status == "failed"
    assert launched.pipeline_id == pipes[1].id
    assert len(mock.launch_calls) == 1


# ─── HTTP: trigger / runs / logs ─────────────────────────────────────────
def _patch_run_svc(monkeypatch, mock: _MockDagster):
    """Monkeypatch _run_svc để inject mock Dagster vào service."""
    from app.api.v1 import pipelines as pipelines_api

    def _build(db):
        return PipelineRunService(
            PipelineRunRepository(db),
            PipelineRepository(db),
            ConnectionRepository(db),
            dagster=mock,
        )

    monkeypatch.setattr(pipelines_api, "_run_svc", _build)


@pytest.mark.asyncio
async def test_http_trigger_returns_202_with_dagster_id(
    client: AsyncClient, admin_user: User, src_conn: Connection, monkeypatch
):
    token = await _admin_token(client)
    headers = {"Authorization": f"Bearer {token}"}
    r = await client.post(
        "/api/v1/pipelines", headers=headers,
        json=_mk_payload("http_trig", src_conn.id),
    )
    assert r.status_code == 201, r.text
    pid = r.json()["id"]

    mock = _MockDagster(run_id="dg-http-001")
    _patch_run_svc(monkeypatch, mock)

    res = await client.post(
        f"/api/v1/pipelines/{pid}/trigger",
        headers=headers,
        json={"reason": "manual smoke"},
    )
    assert res.status_code == 202, res.text
    body = res.json()
    assert body["dagster_run_id"] == "dg-http-001"
    assert body["status"] == "queued"
    assert UUID(body["run_id"])  # parseable
    assert mock.launch_calls[0]["job_name"] == "pipeline_trigger_job"
    dispatch_cfg = mock.launch_calls[0]["run_config"]
    assert "seatunnel_config" not in str(dispatch_cfg)
    assert dispatch_cfg["ops"]["dispatch_pipeline_trigger"]["config"][
        "pipeline_run_id"
    ] == body["run_id"]

    # Verify run đã có trong list
    rl = await client.get(f"/api/v1/pipelines/{pid}/runs", headers=headers)
    assert rl.status_code == 200
    listed = rl.json()
    assert listed["total"] == 1
    assert listed["items"][0]["dagster_run_id"] == "dg-http-001"
    assert listed["items"][0]["run_number"] == 1


@pytest.mark.asyncio
async def test_http_trigger_404_for_unknown_pipeline(
    client: AsyncClient, admin_user: User, monkeypatch
):
    token = await _admin_token(client)
    mock = _MockDagster()
    _patch_run_svc(monkeypatch, mock)
    res = await client.post(
        f"/api/v1/pipelines/{uuid4()}/trigger",
        headers={"Authorization": f"Bearer {token}"},
        json={"reason": None},
    )
    assert res.status_code == 404
    assert res.json()["error"]["code"] == "not_found"
    assert mock.launch_calls == []


@pytest.mark.asyncio
async def test_http_trigger_da_forbidden(
    client: AsyncClient, admin_user: User, da_user: User,
    src_conn: Connection, monkeypatch
):
    # Tạo pipe với admin
    admin = await _admin_token(client)
    r = await client.post(
        "/api/v1/pipelines",
        headers={"Authorization": f"Bearer {admin}"},
        json=_mk_payload("da_forbidden", src_conn.id),
    )
    pid = r.json()["id"]

    da = await _login(client, "da_user", "Dapass@123")
    mock = _MockDagster()
    _patch_run_svc(monkeypatch, mock)
    res = await client.post(
        f"/api/v1/pipelines/{pid}/trigger",
        headers={"Authorization": f"Bearer {da}"},
        json={},
    )
    assert res.status_code == 403
    assert mock.launch_calls == []


@pytest.mark.asyncio
async def test_http_logs_returns_dagster_events(
    client: AsyncClient, admin_user: User, src_conn: Connection, monkeypatch
):
    admin = await _admin_token(client)
    headers = {"Authorization": f"Bearer {admin}"}
    r = await client.post(
        "/api/v1/pipelines", headers=headers,
        json=_mk_payload("logs_pipe", src_conn.id),
    )
    pid = r.json()["id"]

    mock = _MockDagster(
        run_id="dg-logs-1",
        logs_payload={
            "cursor": "next-cursor",
            "events": [
                {"timestamp": "100", "level": "INFO", "message": "step1"},
                {"timestamp": "200", "level": "ERROR", "message": "boom"},
            ],
        },
    )
    _patch_run_svc(monkeypatch, mock)

    trig = await client.post(
        f"/api/v1/pipelines/{pid}/trigger", headers=headers, json={}
    )
    run_id = trig.json()["run_id"]

    res = await client.get(
        f"/api/v1/pipelines/{pid}/runs/{run_id}/logs?cursor=abc", headers=headers
    )
    assert res.status_code == 200, res.text
    body = res.json()
    assert body["dagster_run_id"] == "dg-logs-1"
    assert body["cursor"] == "next-cursor"
    assert len(body["events"]) == 2
    assert body["events"][1]["level"] == "ERROR"
    # Mock được gọi với cursor từ query string
    assert mock.logs_calls == [("dg-logs-1", "abc")]


@pytest.mark.asyncio
async def test_http_logs_cross_pipeline_returns_404(
    client: AsyncClient, admin_user: User, src_conn: Connection, monkeypatch
):
    admin = await _admin_token(client)
    headers = {"Authorization": f"Bearer {admin}"}
    # 2 pipeline khác nhau
    rA = await client.post("/api/v1/pipelines", headers=headers,
                           json=_mk_payload("pA", src_conn.id))
    rB = await client.post("/api/v1/pipelines", headers=headers,
                           json=_mk_payload("pB", src_conn.id, source_table="other",
                                            sink_table="other"))
    pA, pB = rA.json()["id"], rB.json()["id"]

    mock = _MockDagster()
    _patch_run_svc(monkeypatch, mock)
    trig = await client.post(
        f"/api/v1/pipelines/{pA}/trigger", headers=headers, json={}
    )
    run_id = trig.json()["run_id"]

    # Truy logs của pA-run dưới đường dẫn pB → 404
    res = await client.get(
        f"/api/v1/pipelines/{pB}/runs/{run_id}/logs", headers=headers
    )
    assert res.status_code == 404


@pytest.mark.asyncio
async def test_http_runs_pagination(
    client: AsyncClient, admin_user: User, src_conn: Connection,
    db_session: AsyncSession, monkeypatch,
):
    admin = await _admin_token(client)
    headers = {"Authorization": f"Bearer {admin}"}
    r = await client.post(
        "/api/v1/pipelines", headers=headers,
        json=_mk_payload("pag_pipe", src_conn.id),
    )
    pid = r.json()["id"]

    mock = _MockDagster()
    _patch_run_svc(monkeypatch, mock)
    # [2026-06-23] Guard "đang có run pending" (commit f7bb5b7) chặn trigger
    # liên tiếp khi run trước còn pending. Đánh dấu mỗi run terminal qua
    # db_session trước khi trigger tiếp để tạo đủ 3 run cho test pagination.
    run_repo = PipelineRunRepository(db_session)
    for _ in range(3):
        await client.post(
            f"/api/v1/pipelines/{pid}/trigger", headers=headers, json={}
        )
        latest = await run_repo.get_latest_one(UUID(pid))
        latest.status = "success"
        await db_session.commit()

    res = await client.get(
        f"/api/v1/pipelines/{pid}/runs?page=1&page_size=2", headers=headers
    )
    assert res.status_code == 200
    body = res.json()
    assert body["total"] == 3
    assert body["pages"] == 2
    assert len(body["items"]) == 2
    # Sắp xếp theo run_number desc
    assert body["items"][0]["run_number"] == 3
    assert body["items"][1]["run_number"] == 2

    res2 = await client.get(
        f"/api/v1/pipelines/{pid}/runs?page=2&page_size=2", headers=headers
    )
    assert len(res2.json()["items"]) == 1
    assert res2.json()["items"][0]["run_number"] == 1


# ─── Proposal 002: trigger() with table_ordinals + parent_run_id ─────────
@pytest_asyncio.fixture
async def pipe_with_three_tables(
    db_session: AsyncSession, admin_user: User, src_conn: Connection
):
    """Active explicit-mode pipeline with 3 pipeline_tables (ordinals 0,1,2)."""
    from app.models.pipeline_table import PipelineTable
    pipe = Pipeline(
        name="retry_subset_pipe",
        source_connection_id=src_conn.id,
        source_schema="public",
        source_table="orders",
        sink_database="datalake",
        sink_schema="raw",
        sink_table="orders",
        sync_mode="full_load",
        seatunnel_job_config="env {}",
        status="active",
        created_by=admin_user.id,
    )
    db_session.add(pipe)
    await db_session.commit()
    await db_session.refresh(pipe)
    tables = [
        PipelineTable(
            pipeline_id=pipe.id,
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
    return pipe, tables


def _mk_svc_for_retry(db_session, mock_dagster):
    from app.repositories.pipeline_table_repository import (
        PipelineTableRepository,
        PipelineTableRunRepository,
    )
    return PipelineRunService(
        PipelineRunRepository(db_session),
        PipelineRepository(db_session),
        ConnectionRepository(db_session),
        dagster=mock_dagster,
        table_repo=PipelineTableRepository(db_session),
        table_run_repo=PipelineTableRunRepository(db_session),
    )


@pytest.mark.asyncio
async def test_backfill_rejected_before_first_started_run(
    db_session: AsyncSession, admin_user: User, pipe_with_three_tables
):
    """Backfill không hiện/không chạy khi pipeline mới chỉ được lưu cấu hình."""
    from app.core.exceptions import ValidationException

    pipe, _tables = pipe_with_three_tables
    svc = _mk_svc_for_retry(db_session, _MockDagster())

    with pytest.raises(ValidationException, match="từng chạy thực tế"):
        await svc.trigger(
            pipe.id,
            admin_user.id,
            backfill_from="20260610",
        )


@pytest.mark.asyncio
async def test_trigger_with_table_ordinals_filters_subset(
    db_session: AsyncSession, admin_user: User, pipe_with_three_tables
):
    """Retry only ordinals [0, 2] → table_runs has 2 rows, ordinal 1 absent."""
    pipe, _tables = pipe_with_three_tables
    mock = _MockDagster()

    # First, create a real parent run so the FK constraint is satisfied.
    parent = PipelineRun(
        pipeline_id=pipe.id,
        run_number=1,
        status="partial_success",
        triggered_by="manual",
    )
    db_session.add(parent)
    await db_session.commit()
    await db_session.refresh(parent)

    from app.models.pipeline_table import PipelineTableRun
    from app.services.batch_run_contract import run_contract
    parent.run_metadata = {'config_snapshot': run_contract(pipe, _tables)}
    for table in _tables:
        db_session.add(PipelineTableRun(run_id=parent.id, pipeline_table_id=table.id, ordinal=table.ordinal, source_schema=table.source_schema, source_table=table.source_table, sink_table=table.sink_table, status='failed' if table.ordinal in [0, 2] else 'success'))
    await db_session.commit()

    svc = _mk_svc_for_retry(db_session, mock)
    run = await svc.trigger(
        pipe.id,
        admin_user.id,
        table_ordinals=[0, 2],
        parent_run_id=parent.id,
        reason="retry failed",
    )

    assert run.is_retry is True
    assert run.parent_run_id == parent.id
    assert run.retry_of_table_ordinals == [0, 2]

    # The pre-created pipeline_table_runs should match the subset.
    from app.repositories.pipeline_table_repository import (
        PipelineTableRunRepository,
    )
    table_runs = await PipelineTableRunRepository(db_session).list_by_run(run.id)
    assert sorted(tr.ordinal for tr in table_runs) == [0, 2]
    assert {tr.sink_table for tr in table_runs} == {"customers", "products"}
    assert run.total_tables == 2


@pytest.mark.asyncio
async def test_trigger_without_ordinals_runs_all_tables(
    db_session: AsyncSession, admin_user: User, pipe_with_three_tables
):
    """Backward compat: trigger without table_ordinals runs every table."""
    pipe, _ = pipe_with_three_tables
    mock = _MockDagster()
    svc = _mk_svc_for_retry(db_session, mock)
    run = await svc.trigger(pipe.id, admin_user.id)

    assert run.is_retry is False
    assert run.parent_run_id is None
    assert run.retry_of_table_ordinals is None
    assert run.total_tables == 3


@pytest.mark.asyncio
async def test_incremental_trigger_defers_failed_tail_cleanup_to_worker(
    db_session: AsyncSession, admin_user: User, pipe_with_three_tables
):
    pipe, tables = pipe_with_three_tables
    table = tables[0]
    table.sync_mode = "incremental"
    table.watermark_column = "updated_at"
    pipe.sync_mode = "incremental"
    pipe.last_sync_state = {
        "tables": {
            table.sink_table: {
                "last_watermark": "2026-08-09 00:00:00",
                "watermark_column": "updated_at",
            }
        }
    }
    await db_session.commit()

    mock = _MockDagster()
    svc = _mk_svc_for_retry(db_session, mock)
    run = await svc.trigger(pipe.id, admin_user.id, table_ordinals=[0])

    cfg = mock.launch_calls[0]["run_config"]["ops"]["ingest_pipeline"]["config"]
    plan = json.loads(cfg["incremental_cleanup_plan"])
    assert plan["slices"] == [{
        "table_name": "customers",
        "state_key": "customers",
        "watermark_column": "updated_at",
        "lo": "2026-08-09 00:00:00",
        "hi": None,
        "lower_inclusive": False,
        "upper_inclusive": True,
    }]
    assert "updated_at > '2026-08-09 00:00:00'" in cfg["seatunnel_config"]
    assert run.run_metadata["ingest_windows"]["customers"]["lo"] == (
        "2026-08-09 00:00:00"
    )


@pytest.mark.asyncio
async def test_a_date_column_slice_reads_deletes_and_counts_whole_days(
    db_session: AsyncSession, admin_user: User, pipe_with_three_tables, monkeypatch,
):
    # 29/10/2026, BSS CSS.GHTT_CHUYENDOI.NGAY_CN (a DATE with a time): the
    # day is read, deleted and counted up to 00:00 of the next one, and the
    # window keeps naming the day it loaded (test_date_whole_days).
    from datetime import date
    from app.services import watermark_template

    pipe, tables = pipe_with_three_tables
    table = tables[0]
    table.sync_mode = "incremental"
    table.watermark_column = "updated_at"
    table.watermark_value_kind = "iso_date"
    table.watermark_initial = "{{ run_date_offset(days=-1) }}"
    pipe.sync_mode = "incremental"
    await db_session.commit()
    monkeypatch.setattr(watermark_template, "app_today", lambda: date(2026, 10, 29))

    mock = _MockDagster()
    svc = _mk_svc_for_retry(db_session, mock)
    run = await svc.trigger(pipe.id, admin_user.id, table_ordinals=[0])

    cfg = mock.launch_calls[0]["run_config"]["ops"]["ingest_pipeline"]["config"]
    plan = json.loads(cfg["incremental_cleanup_plan"])
    assert plan["slices"] == [{
        "table_name": "customers",
        "state_key": "customers",
        "watermark_column": "updated_at",
        "lo": "2026-10-28",
        "hi": "2026-10-29",
        "lower_inclusive": True,
        "upper_inclusive": False,
    }]
    assert "updated_at >= '2026-10-28' AND updated_at < '2026-10-29'" in cfg["seatunnel_config"]
    window = run.run_metadata["ingest_windows"]["customers"]
    assert (window["lo"], window["hi"], window["hi_exclusive"]) == (
        "2026-10-28", "2026-10-28", "2026-10-29",
    )


async def _slice_parent(db_session, pipe, tables, *, lo="20260927"):
    """Parent run that loaded the T-2 slice `lo` of `customers` (dynamic
    `watermark_initial`) and the full load of `orders`, both failed."""
    from app.models.pipeline_table import PipelineTableRun
    from app.services.batch_run_contract import run_contract

    sliced, full = tables[0], tables[1]
    sliced.sync_mode = "incremental"
    sliced.watermark_column = "day_key"
    sliced.watermark_initial = "{{ to_yyyymmdd(run_date_offset(days=-2)) }}"
    await db_session.commit()
    parent = PipelineRun(
        pipeline_id=pipe.id, run_number=1, status="failed", triggered_by="schedule",
        run_metadata={
            "config_snapshot": run_contract(pipe, tables),
            "run_date": "2026-09-29",
            "ingest_windows": {
                sliced.sink_table: {
                    "mode": "incremental", "watermark_column": "day_key",
                    "lo": lo, "hi": lo, "lower_inclusive": True,
                },
                full.sink_table: {"mode": "full_load"},
            },
        },
    )
    db_session.add(parent)
    await db_session.commit()
    await db_session.refresh(parent)
    for table in (sliced, full):
        db_session.add(PipelineTableRun(
            run_id=parent.id, pipeline_table_id=table.id, ordinal=table.ordinal,
            source_schema=table.source_schema, source_table=table.source_table,
            sink_table=table.sink_table, status="failed",
        ))
    await db_session.commit()
    return parent


@pytest.mark.asyncio
async def test_a_retry_reloads_the_slice_its_parent_was_loading(
    db_session: AsyncSession, admin_user: User, pipe_with_three_tables
):
    """A dynamic slice resolves from the day a run is prepared. Retried the
    next morning without its parent's window, the T-2 table loaded that day's
    slice and the failed one never came back."""
    pipe, tables = pipe_with_three_tables
    parent = await _slice_parent(db_session, pipe, tables)
    mock = _MockDagster()
    svc = _mk_svc_for_retry(db_session, mock)

    run = await svc.trigger(
        pipe.id, admin_user.id, table_ordinals=[0, 1], parent_run_id=parent.id,
        backfill_tables=[{
            "table_id": str(tables[0].id),
            "backfill_from": "20260927", "backfill_to": "20260927",
        }],
    )

    assert run.retry_of_table_ordinals == [0, 1]
    assert run.total_tables == 2
    windows = run.run_metadata["ingest_windows"]
    assert (windows["customers"]["lo"], windows["customers"]["hi"]) == ("20260927", "20260927")
    assert windows["orders"] == {"mode": "full_load"}
    cfg = mock.launch_calls[0]["run_config"]["ops"]["ingest_pipeline"]["config"]
    assert "day_key >= '20260927' AND day_key <= '20260927'" in cfg["seatunnel_config"]
    plan = json.loads(cfg["incremental_cleanup_plan"])
    assert [(s["lo"], s["hi"]) for s in plan["slices"]] == [("20260927", "20260927")]


@pytest.mark.asyncio
async def test_ranges_with_a_subset_stay_refused_outside_a_retry(
    db_session: AsyncSession, admin_user: User, pipe_with_three_tables
):
    from app.core.exceptions import ValidationException

    pipe, tables = pipe_with_three_tables
    await _slice_parent(db_session, pipe, tables)
    svc = _mk_svc_for_retry(db_session, _MockDagster())
    with pytest.raises(ValidationException, match="Không kết hợp"):
        await svc.trigger(
            pipe.id, admin_user.id, table_ordinals=[0, 1],
            backfill_tables=[{"table_id": str(tables[0].id), "backfill_from": "20260927"}],
        )


@pytest.mark.asyncio
async def test_http_retry_carries_the_parent_slices(
    client: AsyncClient, admin_user: User, db_session: AsyncSession,
    pipe_with_three_tables, monkeypatch,
):
    from sqlalchemy import select

    pipe, tables = pipe_with_three_tables
    parent = await _slice_parent(db_session, pipe, tables, lo="20260926")
    sliced_id = str(tables[0].id)
    _patch_run_svc(monkeypatch, _MockDagster(run_id="dg-retry-slice"))

    token = await _admin_token(client)
    res = await client.post(
        f"/api/v1/pipelines/{pipe.id}/runs/{parent.id}/retry-failed-tables",
        headers={"Authorization": f"Bearer {token}"},
    )

    assert res.status_code == 202, res.text
    assert res.json()["retry_of_table_ordinals"] == [0, 1]
    db_session.expire_all()
    envelope = (
        await db_session.execute(select(PipelineRun).where(PipelineRun.id == UUID(res.json()["id"])))
    ).scalar_one()
    request = envelope.run_metadata["trigger_request"]
    assert request["table_ordinals"] == [0, 1]
    assert request["backfill_tables"] == [{
        "table_id": sliced_id, "backfill_from": "20260926", "backfill_to": "20260926",
    }]


def test_only_inclusive_bounded_windows_are_replayed():
    """A `> MAX` cursor resumes from its own committed cursor; a first load
    from an open-ended start or a full load has nothing to pin."""
    from types import SimpleNamespace

    from app.services.batch_run_contract import retry_windows

    def table(sink, mode="incremental", col="wm"):
        return SimpleNamespace(id=uuid4(), sink_table=sink, sync_mode=mode, watermark_column=col)

    pipe = SimpleNamespace(sync_mode="full_load")
    win = lambda lo, hi, inclusive=True, col="wm": {  # noqa: E731
        "mode": "incremental", "watermark_column": col,
        "lo": lo, "hi": hi, "lower_inclusive": inclusive,
    }
    parent = SimpleNamespace(run_metadata={"ingest_windows": {
        "slice": win("20260927", "20260927"),
        "cursor": win("2026-09-29 00:00:00", None, inclusive=False),
        "first": win("20260101", None),
        "renamed": win("20260927", "20260927", col="old_wm"),
        "full": {"mode": "full_load"},
    }})
    tables = [table("slice"), table("cursor"), table("first"), table("renamed"),
              table("full", mode="full_load"), table("absent")]

    out = retry_windows(pipe, parent, tables)

    assert out == [{"table_id": str(tables[0].id), "backfill_from": "20260927", "backfill_to": "20260927"}]


async def _failed_parent(db_session, pipe, tables, failed, *, metadata=None, at=None):
    """A parent run whose `failed` tables failed and the rest succeeded."""
    from datetime import datetime, timedelta, timezone

    from app.models.pipeline_table import PipelineTableRun
    from app.services.batch_run_contract import run_contract

    parent = PipelineRun(
        pipeline_id=pipe.id, run_number=1, status="partial_success", triggered_by="schedule",
        created_at=at or datetime.now(timezone.utc) - timedelta(hours=1),
        run_metadata={"config_snapshot": run_contract(pipe, tables), **(metadata or {})},
    )
    db_session.add(parent)
    await db_session.commit()
    await db_session.refresh(parent)
    for table in tables:
        db_session.add(PipelineTableRun(
            run_id=parent.id, pipeline_table_id=table.id, ordinal=table.ordinal,
            source_schema=table.source_schema, source_table=table.source_table,
            sink_table=table.sink_table,
            status="failed" if table in failed else "success",
        ))
    await db_session.commit()
    return parent


async def _later_success(db_session, pipe, table, *, number, metadata=None, hours=2):
    from datetime import datetime, timedelta, timezone

    from app.models.pipeline_table import PipelineTableRun

    later = PipelineRun(
        pipeline_id=pipe.id, run_number=number, status="success", triggered_by="manual",
        created_at=datetime.now(timezone.utc) + timedelta(hours=hours),
        run_metadata=metadata or {},
    )
    db_session.add(later)
    await db_session.commit()
    await db_session.refresh(later)
    db_session.add(PipelineTableRun(
        run_id=later.id, pipeline_table_id=table.id, ordinal=table.ordinal,
        source_schema=table.source_schema, source_table=table.source_table,
        sink_table=table.sink_table, status="success",
    ))
    await db_session.commit()
    return later


@pytest.mark.asyncio
async def test_a_retry_loads_only_the_tables_it_was_asked_for(
    db_session: AsyncSession, admin_user: User, pipe_with_three_tables
):
    """Parent A and B failed, A was repaired by hand, the retry asks for B: the
    retry must not read and publish A again (13/10 audit F02)."""
    pipe, tables = pipe_with_three_tables
    parent = await _failed_parent(db_session, pipe, tables, [tables[0], tables[2]])
    svc = _mk_svc_for_retry(db_session, _MockDagster())

    run = await svc.trigger(
        pipe.id, admin_user.id, parent_run_id=parent.id, retry_table_ids=[tables[2].id],
    )

    assert run.retry_of_table_ordinals == [2]
    assert run.total_tables == 1


@pytest.mark.asyncio
async def test_a_queued_ordinal_retry_is_not_widened_either(
    db_session: AsyncSession, admin_user: User, pipe_with_three_tables
):
    """Requests queued before ids were sent carry ordinals; they keep their subset."""
    pipe, tables = pipe_with_three_tables
    parent = await _failed_parent(db_session, pipe, tables, [tables[0], tables[2]])
    svc = _mk_svc_for_retry(db_session, _MockDagster())

    run = await svc.trigger(pipe.id, admin_user.id, parent_run_id=parent.id, table_ordinals=[2])

    assert run.retry_of_table_ordinals == [2]


@pytest.mark.asyncio
async def test_a_removed_sibling_does_not_block_the_retry_of_another_table(
    db_session: AsyncSession, admin_user: User, pipe_with_three_tables
):
    pipe, tables = pipe_with_three_tables
    parent = await _failed_parent(db_session, pipe, tables, [tables[0], tables[2]])
    await db_session.delete(tables[0])
    await db_session.commit()
    svc = _mk_svc_for_retry(db_session, _MockDagster())

    run = await svc.trigger(
        pipe.id, admin_user.id, parent_run_id=parent.id, retry_table_ids=[tables[2].id],
    )

    assert run.retry_of_table_ordinals == [2]


@pytest.mark.asyncio
async def test_a_table_reloaded_since_the_parent_is_not_retried(
    db_session: AsyncSession, admin_user: User, pipe_with_three_tables
):
    pipe, tables = pipe_with_three_tables
    parent = await _failed_parent(db_session, pipe, tables, [tables[0], tables[2]])
    await _later_success(db_session, pipe, tables[0], number=2)
    svc = _mk_svc_for_retry(db_session, _MockDagster())

    run = await svc.trigger(pipe.id, admin_user.id, parent_run_id=parent.id)

    assert run.retry_of_table_ordinals == [2]


@pytest.mark.asyncio
async def test_a_retry_with_nothing_left_owed_says_so(
    db_session: AsyncSession, admin_user: User, pipe_with_three_tables
):
    from app.services.batch_retry_scope import RetryAlreadyHealed

    pipe, tables = pipe_with_three_tables
    parent = await _failed_parent(db_session, pipe, tables, [tables[0]])
    await _later_success(db_session, pipe, tables[0], number=2)
    svc = _mk_svc_for_retry(db_session, _MockDagster())

    with pytest.raises(RetryAlreadyHealed, match="run #2"):
        await svc.trigger(pipe.id, admin_user.id, parent_run_id=parent.id)


@pytest.mark.asyncio
async def test_a_later_success_of_another_slice_does_not_repair_the_parent_slice(
    db_session: AsyncSession, admin_user: User, pipe_with_three_tables
):
    """Tomorrow's run loading tomorrow's T-2 slice leaves today's slice missing."""
    pipe, tables = pipe_with_three_tables
    parent = await _slice_parent(db_session, pipe, tables)  # customers 20260927
    window = lambda lo: {"ingest_windows": {"customers": {  # noqa: E731
        "mode": "incremental", "watermark_column": "day_key",
        "lo": lo, "hi": lo, "lower_inclusive": True, "committed_max": lo,
        "completed_at": "x",
    }}}
    await _later_success(db_session, pipe, tables[0], number=2, metadata=window("20260928"))
    svc = _mk_svc_for_retry(db_session, _MockDagster())

    run = await svc.trigger(pipe.id, admin_user.id, parent_run_id=parent.id)

    assert run.retry_of_table_ordinals == [0, 1]
    windows = run.run_metadata["ingest_windows"]
    assert (windows["customers"]["lo"], windows["customers"]["hi"]) == ("20260927", "20260927")


@pytest.mark.asyncio
async def test_a_later_reload_of_the_same_slice_repairs_it(
    db_session: AsyncSession, admin_user: User, pipe_with_three_tables
):
    pipe, tables = pipe_with_three_tables
    parent = await _slice_parent(db_session, pipe, tables)
    await _later_success(db_session, pipe, tables[0], number=2, metadata={
        "trigger_request": {"backfill_tables": [{
            "table_id": str(tables[0].id), "backfill_from": "20260901", "backfill_to": "20260930",
        }]},
    })
    svc = _mk_svc_for_retry(db_session, _MockDagster())

    run = await svc.trigger(pipe.id, admin_user.id, parent_run_id=parent.id)

    assert run.retry_of_table_ordinals == [1]


@pytest.mark.asyncio
async def test_an_empty_table_list_is_refused_not_run_whole(
    db_session: AsyncSession, admin_user: User, pipe_with_three_tables
):
    from app.core.exceptions import ValidationException

    pipe, _tables = pipe_with_three_tables
    svc = _mk_svc_for_retry(db_session, _MockDagster())
    with pytest.raises(ValidationException, match="rỗng"):
        await svc.trigger(pipe.id, admin_user.id, table_ordinals=[])


def test_a_slice_its_parent_never_recorded_is_cut_for_the_parent_day():
    """A table whose preparation never reached it still has a known slice."""
    from datetime import datetime, timezone
    from types import SimpleNamespace

    from app.services.batch_run_contract import parent_window, unknown_slices

    pipe = SimpleNamespace(sync_mode="full_load")
    table = SimpleNamespace(
        id=uuid4(), sink_table="T", sync_mode="incremental", watermark_column="day_key",
        watermark_initial="{{ to_yyyymmdd(run_date_offset(days=-2)) }}",
        watermark_value_kind="yyyymmdd",
    )
    parent = SimpleNamespace(
        run_metadata={"run_date": "2026-09-29"},
        created_at=datetime(2026, 10, 2, tzinfo=timezone.utc),
    )
    assert parent_window(pipe, parent, table) == ("20260927", "20260927")
    assert unknown_slices(pipe, parent, [table]) == []

    # A recorded window that cannot be read is not guessed.
    legacy = SimpleNamespace(
        run_metadata={"ingest_windows": {"T": {"mode": "incremental", "lo": "x"}}},
        created_at=parent.created_at,
    )
    assert unknown_slices(pipe, legacy, [table]) == [table]


@pytest.mark.asyncio
async def test_trigger_ordinals_no_match_raises(
    db_session: AsyncSession, admin_user: User, pipe_with_three_tables
):
    """Ordinal 99 doesn't exist → ValidationException (caller passes 4-eyes 400)."""
    from app.core.exceptions import ValidationException
    pipe, _ = pipe_with_three_tables
    mock = _MockDagster()
    svc = _mk_svc_for_retry(db_session, mock)
    with pytest.raises(ValidationException, match="ordinals"):
        await svc.trigger(pipe.id, admin_user.id, table_ordinals=[99])


@pytest.mark.asyncio
async def test_trigger_ordinals_rejected_for_lazy_pipeline(
    db_session: AsyncSession, admin_user: User, src_conn: Connection
):
    """Lazy pattern pipelines have synthetic transient ordinals — reject."""
    from app.core.exceptions import ValidationException

    pipe = Pipeline(
        name="lazy_no_retry",
        source_connection_id=src_conn.id,
        source_schema="public",
        source_table="orders",
        sink_database="datalake",
        sink_schema="raw",
        sink_table="orders",
        sync_mode="full_load",
        seatunnel_job_config="env {}",
        status="active",
        created_by=admin_user.id,
        source_selector={"mode": "schema_all", "schema_name": "public"},
    )
    db_session.add(pipe)
    await db_session.commit()
    await db_session.refresh(pipe)

    mock = _MockDagster()
    svc = _mk_svc_for_retry(db_session, mock)
    with pytest.raises(ValidationException, match="explicit-mode"):
        await svc.trigger(pipe.id, admin_user.id, table_ordinals=[0])


# ─── Proposal 002: HTTP /retry-failed-tables endpoint ────────────────────
async def _seed_parent_with_table_outcomes(
    db_session: AsyncSession,
    pipe: Pipeline,
    tables,
    *,
    statuses: list[str],
    run_status: str = "partial_success",
):
    """Insert a parent PipelineRun + N PipelineTableRun rows with given
    per-table statuses (one per table). Used to seed the retry endpoint
    against a realistic mixed-outcome run."""
    from app.models.pipeline_table import PipelineTableRun
    assert len(statuses) == len(tables)
    parent = PipelineRun(
        pipeline_id=pipe.id,
        run_number=1,
        status=run_status,
        triggered_by="manual",
        total_tables=len(tables),
        tables_succeeded=sum(1 for s in statuses if s == "success"),
        tables_failed=sum(1 for s in statuses if s in ("failed", "canceled")),
    )
    db_session.add(parent)
    await db_session.commit()
    await db_session.refresh(parent)
    for t, s in zip(tables, statuses):
        tr = PipelineTableRun(
            run_id=parent.id,
            pipeline_table_id=t.id,
            source_schema=t.source_schema,
            source_table=t.source_table,
            sink_table=t.sink_table,
            ordinal=t.ordinal,
            status=s,
        )
        db_session.add(tr)
    await db_session.commit()
    return parent


@pytest.mark.asyncio
async def test_http_retry_failed_tables_success(
    client: AsyncClient, admin_user: User, db_session: AsyncSession,
    pipe_with_three_tables, monkeypatch,
):
    """Parent run = partial_success (1 ok, 2 failed) → new run triggers
    only the 2 failed ordinals."""
    pipe, tables = pipe_with_three_tables
    parent = await _seed_parent_with_table_outcomes(
        db_session, pipe, tables,
        statuses=["success", "failed", "failed"],
    )

    mock = _MockDagster(run_id="dg-retry-001")
    _patch_run_svc(monkeypatch, mock)

    token = await _admin_token(client)
    headers = {"Authorization": f"Bearer {token}"}
    res = await client.post(
        f"/api/v1/pipelines/{pipe.id}/runs/{parent.id}/retry-failed-tables",
        headers=headers,
    )
    assert res.status_code == 202, res.text
    body = res.json()
    assert body["dagster_run_id"] == "dg-retry-001"
    assert body["is_retry"] is True
    assert body["parent_run_id"] == str(parent.id)
    # Ordinal 0 ('customers') succeeded → not retried.
    # Ordinals 1 ('orders') + 2 ('products') failed → both retried.
    assert body["retry_of_table_ordinals"] == [1, 2]


@pytest.mark.asyncio
async def test_http_retry_canceled_run_only_retries_incomplete_table(
    client: AsyncClient, admin_user: User, db_session: AsyncSession,
    pipe_with_three_tables, monkeypatch,
):
    """A canceled parent may already have completed tables; retry only the
    interrupted child instead of rejecting the CTA as "nothing to retry"."""
    pipe, tables = pipe_with_three_tables
    parent = await _seed_parent_with_table_outcomes(
        db_session, pipe, tables,
        statuses=["canceled", "success", "success"],
        run_status="canceled",
    )
    mock = _MockDagster(run_id="dg-retry-canceled")
    _patch_run_svc(monkeypatch, mock)

    token = await _admin_token(client)
    res = await client.post(
        f"/api/v1/pipelines/{pipe.id}/runs/{parent.id}/retry-failed-tables",
        headers={"Authorization": f"Bearer {token}"},
    )

    assert res.status_code == 202, res.text
    assert res.json()["retry_of_table_ordinals"] == [0]


@pytest.mark.asyncio
async def test_http_retry_failed_tables_409_when_run_still_running(
    client: AsyncClient, admin_user: User, db_session: AsyncSession,
    pipe_with_three_tables, monkeypatch,
):
    pipe, tables = pipe_with_three_tables
    parent = await _seed_parent_with_table_outcomes(
        db_session, pipe, tables,
        statuses=["running", "running", "running"],
        run_status="running",
    )

    mock = _MockDagster()
    _patch_run_svc(monkeypatch, mock)

    token = await _admin_token(client)
    res = await client.post(
        f"/api/v1/pipelines/{pipe.id}/runs/{parent.id}/retry-failed-tables",
        headers={"Authorization": f"Bearer {token}"},
    )
    # ValidationException → 400/422 (depends on global handler). Either way
    # it must NOT be 202 and must mention the status.
    assert res.status_code in (400, 409, 422), res.text
    assert "trạng thái" in res.text or "status" in res.text.lower()
    # No new Dagster launch.
    assert mock.launch_calls == []


@pytest.mark.asyncio
async def test_http_retry_failed_tables_409_when_all_succeeded(
    client: AsyncClient, admin_user: User, db_session: AsyncSession,
    pipe_with_three_tables, monkeypatch,
):
    pipe, tables = pipe_with_three_tables
    parent = await _seed_parent_with_table_outcomes(
        db_session, pipe, tables,
        statuses=["success", "success", "success"],
        run_status="success",
    )

    mock = _MockDagster()
    _patch_run_svc(monkeypatch, mock)
    token = await _admin_token(client)
    res = await client.post(
        f"/api/v1/pipelines/{pipe.id}/runs/{parent.id}/retry-failed-tables",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert res.status_code in (400, 409, 422), res.text
    assert "failed" in res.text.lower() or "không có" in res.text


@pytest.mark.asyncio
async def test_http_retry_failed_tables_da_forbidden(
    client: AsyncClient, admin_user: User, da_user: User,
    db_session: AsyncSession, pipe_with_three_tables,
):
    pipe, tables = pipe_with_three_tables
    parent = await _seed_parent_with_table_outcomes(
        db_session, pipe, tables,
        statuses=["success", "failed", "failed"],
    )
    token = await _login(client, "da_user", "Dapass@123")
    res = await client.post(
        f"/api/v1/pipelines/{pipe.id}/runs/{parent.id}/retry-failed-tables",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert res.status_code == 403


@pytest.mark.asyncio
async def test_http_retry_failed_tables_404_unknown_run(
    client: AsyncClient, admin_user: User, pipe_with_three_tables,
):
    pipe, _ = pipe_with_three_tables
    token = await _admin_token(client)
    res = await client.post(
        f"/api/v1/pipelines/{pipe.id}/runs/{uuid4()}/retry-failed-tables",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert res.status_code == 404


# ─── tables-last-status: per-ordinal last terminal across runs ────────────
# [2026-06-23] Bug TEST_BATCH_2: re-run 1 bảng làm 3 bảng còn lại "mất" số
# dòng + về pending trên UI. Endpoint /tables-last-status là canonical source
# để FE giữ ✓ + rows của các bảng KHÔNG nằm trong run hiện tại.
async def _seed_run_with_rows(
    db_session: AsyncSession,
    pipe: Pipeline,
    tables,
    *,
    run_number: int,
    only_ordinals: list[int] | None,
    rows_by_ordinal: dict[int, int],
    status: str = "success",
    finished_at=None,
):
    """Insert một PipelineRun + PipelineTableRun cho subset bảng (only_ordinals
    = None → tất cả). rows_by_ordinal gán rows_written; finished_at để test
    DISTINCT ON ordering."""
    from datetime import datetime, timezone
    from app.models.pipeline_table import PipelineTableRun

    fin = finished_at or datetime.now(timezone.utc)
    sel = [t for t in tables if only_ordinals is None or t.ordinal in only_ordinals]
    run = PipelineRun(
        pipeline_id=pipe.id,
        run_number=run_number,
        status="success",
        triggered_by="manual",
        total_tables=len(sel),
        tables_succeeded=len(sel),
        finished_at=fin,
    )
    db_session.add(run)
    await db_session.commit()
    await db_session.refresh(run)
    for t in sel:
        db_session.add(
            PipelineTableRun(
                run_id=run.id,
                pipeline_table_id=t.id,
                source_schema=t.source_schema,
                source_table=t.source_table,
                sink_table=t.sink_table,
                ordinal=t.ordinal,
                status=status,
                rows_written=rows_by_ordinal.get(t.ordinal, 0),
                finished_at=fin,
            )
        )
    await db_session.commit()
    return run


@pytest.mark.asyncio
async def test_tables_last_status_keeps_rows_after_subset_rerun(
    db_session: AsyncSession, admin_user: User, pipe_with_three_tables,
):
    """Core bug: run #1 full (3 bảng có rows) → run #2 re-run riêng ordinal 1.
    Endpoint phải giữ rows của ordinal 0 & 2 từ run #1, cập nhật ordinal 1
    từ run #2 (KHÔNG về pending / mất số dòng)."""
    from datetime import datetime, timezone, timedelta
    from app.repositories.pipeline_table_repository import (
        PipelineTableRunRepository,
    )

    pipe, tables = pipe_with_three_tables
    t0 = datetime.now(timezone.utc) - timedelta(minutes=10)
    # Run #1: full load — customers=100, orders=200, products=300
    await _seed_run_with_rows(
        db_session, pipe, tables,
        run_number=1, only_ordinals=None,
        rows_by_ordinal={0: 100, 1: 200, 2: 300},
        finished_at=t0,
    )
    # Run #2: re-run CHỈ ordinal 1 (orders) — rows mới = 250, mới hơn
    await _seed_run_with_rows(
        db_session, pipe, tables,
        run_number=2, only_ordinals=[1],
        rows_by_ordinal={1: 250},
        finished_at=t0 + timedelta(minutes=5),
    )

    rows = await PipelineTableRunRepository(db_session).latest_terminal_per_ordinal(
        pipe.id
    )
    by_ord = {r["ordinal"]: r for r in rows}
    assert set(by_ord) == {0, 1, 2}
    # ordinal 0 & 2 GIỮ rows từ run #1 — không bị mất:
    assert by_ord[0]["rows_written"] == 100
    assert by_ord[0]["run_number"] == 1
    assert by_ord[2]["rows_written"] == 300
    assert by_ord[2]["run_number"] == 1
    # ordinal 1 lấy run mới nhất (#2):
    assert by_ord[1]["rows_written"] == 250
    assert by_ord[1]["run_number"] == 2
    assert by_ord[1]["sink_table"] == "orders"
    assert all(r["status"] == "success" for r in rows)


@pytest.mark.asyncio
async def test_tables_last_status_excludes_nonterminal(
    db_session: AsyncSession, admin_user: User, pipe_with_three_tables,
):
    """Sub-run đang 'running' KHÔNG ghi đè trạng thái terminal cũ — endpoint
    chỉ lấy terminal nên ordinal 1 vẫn giữ rows từ run thành công trước đó."""
    from datetime import datetime, timezone, timedelta
    from app.repositories.pipeline_table_repository import (
        PipelineTableRunRepository,
    )

    pipe, tables = pipe_with_three_tables
    t0 = datetime.now(timezone.utc) - timedelta(minutes=10)
    await _seed_run_with_rows(
        db_session, pipe, tables,
        run_number=1, only_ordinals=None,
        rows_by_ordinal={0: 10, 1: 20, 2: 30},
        finished_at=t0,
    )
    # Run #2: ordinal 1 đang running (non-terminal) — phải bị bỏ qua
    await _seed_run_with_rows(
        db_session, pipe, tables,
        run_number=2, only_ordinals=[1],
        rows_by_ordinal={1: 0},
        status="running",
        finished_at=t0 + timedelta(minutes=5),
    )
    rows = await PipelineTableRunRepository(db_session).latest_terminal_per_ordinal(
        pipe.id
    )
    by_ord = {r["ordinal"]: r for r in rows}
    # ordinal 1 vẫn = terminal cũ (run #1, rows 20), KHÔNG phải running
    assert by_ord[1]["rows_written"] == 20
    assert by_ord[1]["run_number"] == 1
    assert by_ord[1]["status"] == "success"


@pytest.mark.asyncio
async def test_tables_last_status_http_endpoint(
    client: AsyncClient, db_session: AsyncSession, admin_user: User,
    pipe_with_three_tables,
):
    """HTTP wiring + RBAC (admin) cho GET /{id}/tables-last-status."""
    from datetime import datetime, timezone, timedelta

    pipe, tables = pipe_with_three_tables
    t0 = datetime.now(timezone.utc) - timedelta(minutes=10)
    await _seed_run_with_rows(
        db_session, pipe, tables,
        run_number=1, only_ordinals=None,
        rows_by_ordinal={0: 5, 1: 6, 2: 7},
        finished_at=t0,
    )
    token = await _admin_token(client)
    res = await client.get(
        f"/api/v1/pipelines/{pipe.id}/tables-last-status",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert res.status_code == 200
    items = res.json()["items"]
    assert {i["ordinal"]: i["rows_written"] for i in items} == {0: 5, 1: 6, 2: 7}
    assert all(i["status"] == "success" for i in items)


@pytest.mark.asyncio
async def test_tables_last_status_follows_the_table_not_its_slot(
    client: AsyncClient, db_session: AsyncSession, admin_user: User,
    pipe_with_three_tables,
):
    """15/10 T0_BSS: a replaced table must not hand its result to the one
    that takes its slot, and a table that moves keeps its own. Rows carry the
    table id so the UI keys them by table rather than by ordinal."""
    from datetime import datetime, timezone, timedelta
    from app.models.pipeline_table import PipelineTable
    from app.repositories.pipeline_table_repository import PipelineTableRepository

    pipe, tables = pipe_with_three_tables
    await _seed_run_with_rows(
        db_session, pipe, tables,
        run_number=1, only_ordinals=None,
        rows_by_ordinal={0: 100, 1: 200, 2: 300},
        finished_at=datetime.now(timezone.utc) - timedelta(minutes=10),
    )
    kept = tables[2]
    # Remove customers + orders; products moves to slot 0, invoices is new.
    saved = await PipelineTableRepository(db_session).replace_for_pipeline(
        pipe.id,
        [
            PipelineTable(
                source_schema=kept.source_schema, source_table=kept.source_table,
                sink_table=kept.sink_table, field_mappings=[], ordinal=0,
            ),
            PipelineTable(
                source_schema="public", source_table="invoices",
                sink_table="invoices", field_mappings=[], ordinal=1,
            ),
        ],
    )
    await db_session.commit()
    assert saved[0].id == kept.id

    token = await _admin_token(client)
    res = await client.get(
        f"/api/v1/pipelines/{pipe.id}/tables-last-status",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert res.status_code == 200
    items = {i["pipeline_table_id"]: i for i in res.json()["items"]}
    assert set(items) == {str(kept.id), str(saved[1].id)}
    moved = items[str(kept.id)]
    assert (moved["ordinal"], moved["status"], moved["rows_written"]) == (0, "success", 300)
    added = items[str(saved[1].id)]
    assert (added["ordinal"], added["status"], added["rows_written"]) == (1, "pending", 0)
    assert added["last_success_at"] is None


@pytest.mark.asyncio
async def test_tables_last_status_failed_full_replace_reports_current_rows(
    db_session: AsyncSession, admin_user: User, pipe_with_three_tables,
):
    """A failed run after TRUNCATE must never advertise the old snapshot."""
    from datetime import datetime, timezone, timedelta
    from app.repositories.pipeline_table_repository import (
        PipelineTableRunRepository,
    )

    pipe, tables = pipe_with_three_tables
    t0 = datetime.now(timezone.utc) - timedelta(minutes=10)
    # Run #1: full success — 100/200/300 dòng
    await _seed_run_with_rows(
        db_session, pipe, tables,
        run_number=1, only_ordinals=None,
        rows_by_ordinal={0: 100, 1: 200, 2: 300},
        status="success", finished_at=t0,
    )
    # Run #2: full FAILED — 0 dòng, MỚI HƠN (giống #13 orphan bị finalize)
    await _seed_run_with_rows(
        db_session, pipe, tables,
        run_number=2, only_ordinals=None,
        rows_by_ordinal={0: 0, 1: 0, 2: 0},
        status="failed", finished_at=t0 + timedelta(minutes=5),
    )
    from app.models.pipeline_table import BatchTableRefreshState
    for table in tables:
        db_session.add(
            BatchTableRefreshState(
                target_table=table.sink_table,
                state="failed",
                last_ready_run_id=None,
                state_changed_at=t0 + timedelta(minutes=5),
                maintenance_started_at=t0 + timedelta(minutes=4),
                truncate_started_at=t0 + timedelta(minutes=4),
                truncated_at=t0 + timedelta(minutes=4),
                error_message="source disconnected after truncate",
            )
        )
    await db_session.commit()
    rows = await PipelineTableRunRepository(db_session).latest_terminal_per_ordinal(
        pipe.id
    )
    by_ord = {r["ordinal"]: r for r in rows}
    for ordn in (0, 1, 2):
        assert by_ord[ordn]["status"] == "failed", ordn
        assert by_ord[ordn]["rows_written"] == 0, ordn
        assert by_ord[ordn]["run_number"] == 2, ordn
        assert by_ord[ordn]["last_success_run_number"] == 1, ordn
        assert by_ord[ordn]["refresh_state"] == "failed", ordn
        assert by_ord[ordn]["refresh_error"] == "source disconnected after truncate"


@pytest.mark.asyncio
async def test_live_table_metrics_finalize_exact_committed_sink(
    db_session: AsyncSession,
    admin_user: User,
    pipe_with_three_tables,
    monkeypatch,
):
    """A sub-pipeline with an exact committed counter stops spinning even
    while another table in the same SeaTunnel job remains running."""
    from app.core.config import settings
    from app.repositories.pipeline_table_repository import PipelineTableRunRepository
    from orchestration.assets import _pipeline_run_db as run_db

    pipe, tables = pipe_with_three_tables
    run = await _seed_run_with_rows(
        db_session,
        pipe,
        tables,
        run_number=1,
        only_ordinals=[1],
        rows_by_ordinal={1: 0},
        status="running",
    )
    test_dsn = settings.TEST_DATABASE_URL.replace(
        "postgresql+asyncpg://", "postgresql://", 1
    )
    monkeypatch.setattr(run_db, "asyncpg_dsn", lambda: test_dsn)

    await run_db.update_table_runs_progress(
        str(run.id),
        {
            tables[1].sink_table.casefold(): {
                "sink_table": tables[1].sink_table,
                "rows_read": 10_918,
                "rows_written": 10_918,
                "rows_committed": 10_918,
                "bytes_written": 9_413_081,
            }
        },
    )
    await db_session.rollback()
    table_run = (await PipelineTableRunRepository(db_session).list_by_run(run.id))[0]
    assert table_run.status == "success"
    assert table_run.rows_read == 10_918
    assert table_run.rows_written == 10_918
    assert table_run.finished_at is not None


@pytest.mark.asyncio
async def test_live_progress_of_a_staged_range_counts_but_never_ticks(
    db_session: AsyncSession,
    admin_user: User,
    pipe_with_three_tables,
    monkeypatch,
):
    """24/09: a range reload lands in `<table>__rr_<run8>`; the table row sat
    at "0 · 0/s" for the whole load because the counter matched no table.
    It must count now — and must not turn green, since the serving table is
    only replaced by the publish transaction at the end of the run."""
    from app.core.config import settings
    from app.repositories.pipeline_table_repository import PipelineTableRunRepository
    from orchestration.assets import _pipeline_run_db as run_db

    pipe, tables = pipe_with_three_tables
    run = await _seed_run_with_rows(
        db_session, pipe, tables, run_number=1, only_ordinals=[1],
        rows_by_ordinal={1: 0}, status="running",
    )
    test_dsn = settings.TEST_DATABASE_URL.replace("postgresql+asyncpg://", "postgresql://", 1)
    monkeypatch.setattr(run_db, "asyncpg_dsn", lambda: test_dsn)
    run_id = run.id
    staged = f"{tables[1].sink_table}__rr_{str(run_id)[:8]}"
    seeded = (await PipelineTableRunRepository(db_session).list_by_run(run_id))[0]
    seeded_finished_at = seeded.finished_at
    await db_session.rollback()

    await run_db.update_table_runs_progress(
        str(run_id),
        {staged.casefold(): {
            "sink_table": staged, "rows_read": 315_213, "rows_written": 315_213,
            "rows_committed": 315_213, "bytes_written": 120_000_000,
        }},
    )
    await db_session.rollback()
    table_run = (await PipelineTableRunRepository(db_session).list_by_run(run_id))[0]
    assert table_run.rows_written == 315_213
    assert table_run.status == "running"
    assert table_run.finished_at == seeded_finished_at


@pytest.mark.asyncio
async def test_a_wave_leaves_its_transport_counters_for_the_promote_gate(
    db_session: AsyncSession,
    admin_user: User,
    pipe_with_three_tables,
    monkeypatch,
):
    """25/09: every busy TTS table failed to publish after its wave because the
    wave finalize wrote no transport counters; the gate fell back to a live
    source COUNT(*) that had moved on. The counters must be on the run when the
    wave's promote reads them, and a later wave must not erase them."""
    from sqlalchemy import text

    from app.core.config import settings
    from orchestration.assets import _pipeline_run_db as run_db
    from orchestration.assets._schema_rebuild import _transport_metric
    from orchestration.assets._singlestore_run_metrics import (
        finalize_singlestore_table_runs,
    )

    pipe, tables = pipe_with_three_tables
    run = await _seed_run_with_rows(
        db_session, pipe, tables, run_number=1, only_ordinals=[0, 1],
        rows_by_ordinal={0: 0, 1: 0}, status="running",
    )
    run_id = run.id
    await db_session.execute(
        text("UPDATE pipeline_runs SET metadata='{\"keep\": 1}'::jsonb WHERE id=:r"),
        {"r": run_id},
    )
    await db_session.commit()
    test_dsn = settings.TEST_DATABASE_URL.replace("postgresql+asyncpg://", "postgresql://", 1)
    monkeypatch.setattr(run_db, "asyncpg_dsn", lambda: test_dsn)
    monkeypatch.setattr(settings, "DATABASE_URL", settings.TEST_DATABASE_URL)

    def metric(n):
        return {"rows_read": n, "rows_written": n, "rows_committed": n,
                "source_attributed": False, "sink_attributed": True}

    first = {tables[0].sink_table.casefold(): metric(21_828_970)}
    await finalize_singlestore_table_runs(
        str(run_id), seatunnel_job_id="1", raw_terminal_status="success",
        error_message=None, table_metrics=first, started_ts=0.0, scope_metrics=first,
    )
    second = {tables[1].sink_table.casefold(): metric(8_044_807)}
    await finalize_singlestore_table_runs(
        str(run_id), seatunnel_job_id="2", raw_terminal_status="success",
        error_message=None, table_metrics={**first, **second}, started_ts=0.0,
        scope_metrics=second,
    )

    meta = (await db_session.execute(
        text("SELECT metadata FROM pipeline_runs WHERE id=:r"), {"r": run_id}
    )).scalar_one()
    assert meta["keep"] == 1
    for table, rows in ((tables[0], 21_828_970), (tables[1], 8_044_807)):
        got = _transport_metric({"run_metadata": meta, "sink_table": table.sink_table})
        assert got is not None and got["sink_attributed"] is True
        assert got["sink_count"] == rows


@pytest.mark.asyncio
async def test_full_load_target_lock_and_state_machine(
    db_session: AsyncSession,
    admin_user: User,
    pipe_with_three_tables,
    monkeypatch,
):
    """Two runs cannot own the same destructive full-load target.

    The lock exists for the destructive boundary a native full load has: the
    target is TRUNCATEd before it is refilled, so a second run arriving in
    that window empties a table the first one is still loading.

    An Iceberg full load has no such boundary — the new data is committed as a
    snapshot and the old one stays readable until it is — so the claim is not
    taken there, and `begin_full_load_maintenance` returns nothing. The
    dialect is forced below rather than assumed, so this covers the state
    machine on the deployment that actually uses it.
    """
    from sqlalchemy import text

    from app.core.config import settings
    from orchestration.assets import _pipeline_run_db as run_db

    assert settings.USE_ICEBERG_SINK, "Lake runtime expected"
    assert await run_db.begin_full_load_maintenance("unused", ["anything"]) == []
    monkeypatch.setattr(settings, "USE_ICEBERG_SINK", False)

    pipe, tables = pipe_with_three_tables
    run1 = await _seed_run_with_rows(
        db_session,
        pipe,
        tables,
        run_number=1,
        only_ordinals=[0],
        rows_by_ordinal={0: 0},
    )
    run2 = await _seed_run_with_rows(
        db_session,
        pipe,
        tables,
        run_number=2,
        only_ordinals=[0],
        rows_by_ordinal={0: 0},
    )
    test_dsn = settings.TEST_DATABASE_URL.replace(
        "postgresql+asyncpg://", "postgresql://", 1
    )
    monkeypatch.setattr(run_db, "asyncpg_dsn", lambda: test_dsn)

    target = tables[0].sink_table
    assert await run_db.begin_full_load_maintenance(str(run1.id), [target]) == [target]
    with pytest.raises(RuntimeError, match="run khác"):
        await run_db.begin_full_load_maintenance(str(run2.id), [target])

    await run_db.mark_full_load_refresh_state(
        str(run1.id), "maintenance", targets=[target]
    )
    await run_db.mark_full_load_refresh_state(
        str(run1.id), "loading", targets=[target]
    )
    row = (
        await db_session.execute(
            text(
                "SELECT state, active_run_id, truncate_started_at, truncated_at "
                "FROM batch_table_refresh_states WHERE target_table=:target"
            ),
            {"target": target},
        )
    ).one()
    assert row.state == "loading"
    assert row.active_run_id == run1.id
    assert row.truncate_started_at is not None
    assert row.truncated_at is not None

    await run_db.mark_full_load_refresh_state(
        str(run1.id), "failed", targets=[target], error_message="load failed"
    )
    await db_session.rollback()
    row = (
        await db_session.execute(
            text(
                "SELECT state, active_run_id, error_message "
                "FROM batch_table_refresh_states WHERE target_table=:target"
            ),
            {"target": target},
        )
    ).one()
    assert row.state == "failed"
    assert row.active_run_id is None
    assert row.error_message == "load failed"


# ─── Reconcile run mồ côi với Dagster (root-cause TEST_BATCH_2) ───────────
# [2026-06-23] Run kẹt 'canceling'/'pending' khi job Dagster đã chết mà
# asset-loop không flip → chặn trigger vĩnh viễn. Service đối soát Dagster ở
# trigger + cancel để finalize tại chỗ.
async def _seed_inflight_run(
    db_session: AsyncSession, pipe, tables, *, status: str,
    dagster_run_id: str = "dg-stuck-1",
):
    from app.models.pipeline_table import PipelineTableRun
    run = PipelineRun(
        pipeline_id=pipe.id,
        run_number=1,
        status=status,
        triggered_by="manual",
        dagster_run_id=dagster_run_id,
        total_tables=len(tables),
    )
    db_session.add(run)
    await db_session.commit()
    await db_session.refresh(run)
    for t in tables:
        db_session.add(
            PipelineTableRun(
                run_id=run.id, pipeline_table_id=t.id,
                source_schema=t.source_schema, source_table=t.source_table,
                sink_table=t.sink_table, ordinal=t.ordinal, status="running",
            )
        )
    await db_session.commit()
    return run


@pytest.mark.asyncio
async def test_trigger_reconciles_stale_canceling_run(
    db_session: AsyncSession, admin_user: User, pipe_with_three_tables,
):
    """Run #1 kẹt 'canceling' nhưng Dagster báo FAILURE → trigger phải finalize
    #1 về 'canceled' (KHÔNG chặn) rồi tạo run #2."""
    pipe, tables = pipe_with_three_tables
    stuck = await _seed_inflight_run(
        db_session, pipe, tables, status="canceling"
    )
    mock = _MockDagster(run_id="dg-new-2", run_status="FAILURE")
    svc = _mk_svc_for_retry(db_session, mock)

    new_run = await svc.trigger(pipe.id, admin_user.id)

    assert new_run.run_number == 2
    await db_session.refresh(stuck)
    # canceling + Dagster FAILURE → 'canceled' (tôn trọng ý định cancel)
    assert stuck.status == "canceled"
    assert stuck.finished_at is not None
    from app.repositories.pipeline_table_repository import (
        PipelineTableRunRepository,
    )
    old_trs = await PipelineTableRunRepository(db_session).list_by_run(stuck.id)
    assert all(tr.status in ("canceled",) for tr in old_trs)


@pytest.mark.asyncio
async def test_trigger_still_blocked_when_dagster_alive(
    db_session: AsyncSession, admin_user: User, pipe_with_three_tables,
):
    """Run #1 'running' và Dagster báo STARTED (sống thật) → trigger BỊ CHẶN."""
    from app.core.exceptions import ValidationException
    pipe, tables = pipe_with_three_tables
    await _seed_inflight_run(db_session, pipe, tables, status="running")
    mock = _MockDagster(run_status="STARTED")  # còn sống
    svc = _mk_svc_for_retry(db_session, mock)

    with pytest.raises(ValidationException, match="đang có run"):
        await svc.trigger(pipe.id, admin_user.id)


@pytest.mark.asyncio
async def test_trigger_blocked_when_dagster_query_fails(
    db_session: AsyncSession, admin_user: User, pipe_with_three_tables,
):
    """Dagster API lỗi → KHÔNG đoán, giữ chặn an toàn (sweeper theo tuổi lo)."""
    from app.core.exceptions import ValidationException
    from app.integrations.dagster_client import DagsterClientError
    pipe, tables = pipe_with_three_tables
    await _seed_inflight_run(db_session, pipe, tables, status="pending")
    mock = _MockDagster(raise_on_status=DagsterClientError("api down"))
    svc = _mk_svc_for_retry(db_session, mock)

    with pytest.raises(ValidationException, match="đang có run"):
        await svc.trigger(pipe.id, admin_user.id)


@pytest.mark.asyncio
async def test_cancel_finalizes_when_dagster_already_terminal(
    db_session: AsyncSession, admin_user: User, pipe_with_three_tables,
):
    """cancel_run khi job Dagster ĐÃ terminal → finalize 'canceled' ngay,
    KHÔNG kẹt 'canceling' (root-cause #13)."""
    pipe, tables = pipe_with_three_tables
    run = await _seed_inflight_run(db_session, pipe, tables, status="running")
    mock = _MockDagster(run_status="FAILURE")
    svc = _mk_svc_for_retry(db_session, mock)

    result = await svc.cancel_run(pipe.id, run.id)

    assert result.status == "canceled"
    assert mock.terminate_calls == [run.dagster_run_id]
    await db_session.refresh(run)
    assert run.status == "canceled"
    assert run.finished_at is not None


async def _two_pipes_on_source(db_session, admin_user, conn, parallelism):
    pipes = []
    for suffix in ("a", "b"):
        pipe = Pipeline(
            name=f"budget_source_{suffix}",
            source_connection_id=conn.id,
            source_table=f"orders_{suffix}",
            sink_database="datalake",
            sink_schema="raw",
            sink_table=f"orders_{suffix}",
            sync_mode="full_load",
            seatunnel_job_config="env {}",
            status="active",
            parallelism=parallelism,
            created_by=admin_user.id,
        )
        db_session.add(pipe)
        pipes.append(pipe)
    await db_session.commit()
    return pipes


@pytest.mark.asyncio
async def test_uncapped_source_shares_the_platform_budget(
    db_session: AsyncSession, admin_user: User, src_conn: Connection
):
    """No account cap: the platform ceiling (BATCH_SOURCE_MAX_READER_BUDGET)
    is the source's budget, and two 4-reader loads fit in it together."""
    src_conn.extra = {"source_sessions_per_user": "unlimited"}
    src_conn.max_pool_size = 20
    await db_session.commit()
    pipes = await _two_pipes_on_source(db_session, admin_user, src_conn, 4)

    mock = _MockDagster()
    svc = PipelineRunService(
        PipelineRunRepository(db_session),
        PipelineRepository(db_session),
        ConnectionRepository(db_session),
        dagster=mock,
    )
    first = await svc.trigger(pipes[0].id, admin_user.id)
    second = await svc.trigger(pipes[1].id, admin_user.id)
    assert len(mock.launch_calls) == 2
    held = first.run_metadata["source_readers"] + second.run_metadata["source_readers"]
    assert held <= first.run_metadata["source_reader_budget"]


@pytest.mark.asyncio
async def test_uncapped_source_still_blocks_once_readers_are_exhausted(
    db_session: AsyncSession, admin_user: User, src_conn: Connection
):
    """No profile cap is not a licence to open unbounded readers: once the
    source's readers are all held, the next load waits."""
    src_conn.extra = {"source_sessions_per_user": "unlimited"}
    src_conn.max_pool_size = 1
    await db_session.commit()
    pipes = await _two_pipes_on_source(db_session, admin_user, src_conn, 4)

    mock = _MockDagster()
    svc = PipelineRunService(
        PipelineRunRepository(db_session),
        PipelineRepository(db_session),
        ConnectionRepository(db_session),
        dagster=mock,
    )
    await svc.trigger(pipes[0].id, admin_user.id)

    from app.core.exceptions import ValidationException

    with pytest.raises(ValidationException, match="luồng đọc"):
        await svc.trigger(pipes[1].id, admin_user.id)
    assert len(mock.launch_calls) == 1


@pytest.mark.asyncio
async def test_capped_source_shares_within_its_session_cap(
    db_session: AsyncSession, admin_user: User, src_conn: Connection
):
    """A published SESSIONS_PER_USER cap (5) bounds every run on the source
    together (4, one spare) — two one-reader loads still fit side by side."""
    src_conn.extra = {"source_sessions_per_user": 5}
    src_conn.max_pool_size = 20
    await db_session.commit()
    pipes = await _two_pipes_on_source(db_session, admin_user, src_conn, 1)

    mock = _MockDagster()
    svc = PipelineRunService(
        PipelineRunRepository(db_session),
        PipelineRepository(db_session),
        ConnectionRepository(db_session),
        dagster=mock,
    )
    first = await svc.trigger(pipes[0].id, admin_user.id)
    await svc.trigger(pipes[1].id, admin_user.id)
    assert len(mock.launch_calls) == 2
    assert first.run_metadata["source_reader_budget"] == 4


@pytest.mark.asyncio
async def test_a_run_from_before_the_shared_budget_holds_the_whole_source(
    db_session: AsyncSession, admin_user: User, src_conn: Connection
):
    """A run in flight with no recorded count is taken to hold every reader."""
    pipes = await _two_pipes_on_source(db_session, admin_user, src_conn, 1)
    db_session.add(PipelineRun(
        pipeline_id=pipes[0].id, run_number=1, status="running",
        triggered_by="schedule", dagster_run_id="still-alive",
    ))
    await db_session.commit()

    mock = _MockDagster(run_status="STARTED")
    svc = PipelineRunService(
        PipelineRunRepository(db_session),
        PipelineRepository(db_session),
        ConnectionRepository(db_session),
        dagster=mock,
    )
    from app.services.pipeline_run_service import SourceConnectionBusyException

    with pytest.raises(SourceConnectionBusyException):
        await svc.trigger(pipes[1].id, admin_user.id)
    assert mock.launch_calls == []

@pytest.mark.asyncio
async def test_a_queued_run_holds_one_reader_until_its_launch(
    db_session: AsyncSession, admin_user: User, src_conn: Connection
):
    """20/10, first live try: a run just queued (not yet planned) was counted
    as holding the whole source, and the next pipeline of it was refused."""
    pipes = await _two_pipes_on_source(db_session, admin_user, src_conn, 1)
    mock = _MockDagster()
    svc = PipelineRunService(
        PipelineRunRepository(db_session),
        PipelineRepository(db_session),
        ConnectionRepository(db_session),
        dagster=mock,
    )
    first = await svc.enqueue(pipes[0].id, admin_user.id, reason="t")
    assert first.run_metadata["source_readers"] == 1
    second = await svc.enqueue(pipes[1].id, admin_user.id, reason="t")
    assert second.status == "queued"


@pytest.mark.asyncio
async def test_scheduled_subset_keeps_its_original_date_when_dispatch_is_delayed(
    db_session, admin_user, pipe_with_three_tables, monkeypatch,
):
    from datetime import date
    from app.services import watermark_template

    pipe, tables = pipe_with_three_tables
    table = tables[0]
    table.sync_mode = 'incremental'
    table.watermark_column = 'day_key'
    table.watermark_initial = '{{ to_yyyymmdd(run_date_offset(days=-1)) }}'
    await db_session.commit()
    svc = _mk_svc_for_retry(db_session, _MockDagster())
    envelope = await svc.enqueue(pipe.id, None, triggered_by='schedule', table_ordinals=[0])
    envelope.run_metadata = {
        **envelope.run_metadata,
        'scheduled_readiness': {
            'occurrence': '2026-10-20T16:30:00+00:00',
            'table_ids': [str(table.id)],
        },
    }
    await db_session.commit()
    monkeypatch.setattr(watermark_template, 'app_today', lambda: date(2026, 10, 21))
    prepared = await svc.trigger(
        pipe.id, None, triggered_by='schedule', table_ordinals=[0],
        _existing_run_id=envelope.id,
    )
    assert prepared.run_metadata['run_date'] == '2026-10-20'
    assert prepared.run_metadata['ingest_windows'][table.sink_table]['hi'] == '20261019'


@pytest.mark.asyncio
async def test_scheduled_run_started_after_midnight_keeps_its_occurrence_date(
    db_session, admin_user, pipe_with_three_tables, monkeypatch,
):
    # 26/10/2026: ACCS 17:30, held for its flag until 23:59, prepared at 00:00
    # and asked for 26/10's flag instead of loading 24-25/10.
    from datetime import date
    from app.services import watermark_template

    pipe, tables = pipe_with_three_tables
    table = tables[0]
    table.sync_mode = 'incremental'
    table.watermark_column = 'day_key'
    table.watermark_initial = '{{ to_yyyymmdd(run_date_offset(days=-1)) }}'
    await db_session.commit()
    svc = _mk_svc_for_retry(db_session, _MockDagster())
    envelope = await svc.enqueue(
        pipe.id, None, triggered_by='schedule', table_ordinals=[0],
        scheduled_occurrence='2026-10-26T10:30:00+00:00',
    )
    monkeypatch.setattr(watermark_template, 'app_today', lambda: date(2026, 10, 27))
    prepared = await svc.trigger(
        pipe.id, None, triggered_by='schedule', table_ordinals=[0],
        _existing_run_id=envelope.id,
    )
    assert prepared.run_metadata['run_date'] == '2026-10-26'
    assert prepared.run_metadata['ingest_windows'][table.sink_table]['hi'] == '20261025'


@pytest.mark.asyncio
async def test_scheduled_subset_loads_the_tables_whose_flags_were_ready(
    db_session, admin_user, pipe_with_three_tables,
):
    pipe, tables = pipe_with_three_tables
    mock = _MockDagster()
    svc = _mk_svc_for_retry(db_session, mock)
    envelope = await svc.enqueue(pipe.id, None, triggered_by='schedule', table_ordinals=[0])
    envelope.run_metadata = {
        **envelope.run_metadata,
        'scheduled_readiness': {
            'occurrence': '2026-10-20T16:30:00+00:00',
            'table_ids': [str(tables[1].id)],
        },
    }
    await db_session.commit()
    prepared = await svc.trigger(pipe.id, None, table_ordinals=[0], _existing_run_id=envelope.id)
    assert [t['id'] for t in prepared.run_metadata['config_snapshot']['tables']] == [str(tables[1].id)]
    assert prepared.retry_of_table_ordinals == [1]
    # The ingest job's config schema lives in the long-running code server;
    # an unknown key there refuses every launch (04/11 13:00, TTS_CU).
    readiness = mock.launch_calls[-1]['run_config']['ops']['source_readiness_check']['config']
    assert set(readiness) == {'pipeline_id', 'pipeline_run_id', 'table_ordinals'}


async def _remove_first_table(db_session, tables):
    """Delete slot 0 and close the gap, as saving the table list does."""
    await db_session.delete(tables[0])
    await db_session.flush()
    for ordinal, table in enumerate(tables[1:]):
        table.ordinal = ordinal
    await db_session.commit()


@pytest.mark.asyncio
async def test_queued_subset_loads_its_own_table_after_the_list_is_edited(
    db_session, admin_user, pipe_with_three_tables,
):
    # Queued for the table in slot 1; slot 0 is removed before it is
    # prepared, and slot 1 now holds the third table.
    pipe, tables = pipe_with_three_tables
    svc = _mk_svc_for_retry(db_session, _MockDagster())
    envelope = await svc.enqueue(pipe.id, admin_user.id, table_ordinals=[1])
    request = envelope.run_metadata['trigger_request']
    await _remove_first_table(db_session, tables)

    prepared = await svc.trigger(
        pipe.id, admin_user.id, table_ordinals=request['table_ordinals'],
        table_ids=request['table_ids'], _existing_run_id=envelope.id,
    )
    assert [t['id'] for t in prepared.run_metadata['config_snapshot']['tables']] == [str(tables[1].id)]
    assert prepared.retry_of_table_ordinals == [0]


@pytest.mark.asyncio
async def test_queued_subset_refuses_when_its_tables_were_removed(
    db_session, admin_user, pipe_with_three_tables,
):
    from app.core.exceptions import ValidationException

    pipe, tables = pipe_with_three_tables
    mock = _MockDagster()
    svc = _mk_svc_for_retry(db_session, mock)
    envelope = await svc.enqueue(pipe.id, admin_user.id, table_ordinals=[0])
    request = envelope.run_metadata['trigger_request']
    await _remove_first_table(db_session, tables)

    with pytest.raises(ValidationException, match='không còn trong pipeline'):
        await svc.trigger(
            pipe.id, admin_user.id, table_ordinals=request['table_ordinals'],
            table_ids=request['table_ids'], _existing_run_id=envelope.id,
        )
    assert len(mock.launch_calls) == 1  # enqueue only; no ingestion


@pytest.mark.asyncio
async def test_subset_envelope_names_its_tables_by_id(
    db_session, admin_user, pipe_with_three_tables,
):
    # A run refused before it is prepared has no snapshot; the table list
    # reads its tables from these ids once the slots move (04/11, run #109).
    from app.schemas.pipeline import PipelineRunResponse

    pipe, tables = pipe_with_three_tables
    svc = _mk_svc_for_retry(db_session, _MockDagster())
    envelope = await svc.enqueue(pipe.id, None, table_ordinals=[1])
    assert envelope.run_metadata['trigger_request']['table_ids'] == [str(tables[1].id)]
    assert PipelineRunResponse.model_validate(envelope).table_ids == [str(tables[1].id)]

