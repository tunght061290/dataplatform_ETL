"""HRM snapshot integration safety and registry tests."""
import pytest
from datetime import datetime, timedelta, timezone
from httpx import AsyncClient
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession
from uuid import UUID

from app.core.config import settings
from app.models.connection import Connection
from app.models.pipeline_run import PipelineRun
from app.models.user import User
from app.schemas.snapshot import SnapshotRunRequest


async def _admin_token(client: AsyncClient) -> str:
    response = await client.post(
        "/api/v1/auth/login",
        json={"username": "admin", "password": "Admin@123456"},
    )
    assert response.status_code == 200, response.text
    return response.json()["access_token"]


def _connection_payload() -> dict:
    return {
        "name": "HRM server 40 snapshot",
        "slug": "hrm_server_40",
        "db_type": "snapshot_folder",
        "host": "10.0.0.40",
        "port": 22,
        "database_name": "",
        "username": "tunght",
        "password": "ssh-test-secret",
        "roles": ["source"],
        "description": "Direct source on server 40",
        "extra": {
            "kind": "snapshot_folder",
            "remote_base_path": r"F:\FTP\HRM",
            "ssh_fingerprint": "SHA256:s5YIMp9p4xMk21dbyr53S115SRHQZyBmEZ81uh9qvMw",
        },
    }


def _pipeline_payload(connection_id: str) -> dict:
    return {
        "name": "HRM Snapshot Direct",
        "description": "Worker 97 reads server 40 directly",
        "source_connection_id": connection_id,
        "sink_database": settings.LAKEHOUSE_DATABASE,
        "sink_schema": settings.LAKEHOUSE_DATABASE,
        "sync_mode": "full_load",
        "schedule_type": "cron",
        "cron_expression": "10 12,23 * * *",
        "snapshot_config": {
            "kind": "snapshot_ssh",
            "operating_mode": "direct",
            "execution_owner": "dataplatform_worker_97",
            "loader": "direct_ssh",
            "target_database": settings.LAKEHOUSE_DATABASE,
            "source_code": "HRM",
            "expected_windows": ["1200", "2300"],
            "poll_interval_seconds": 300,
            "stable_seconds": 60,
            "max_wait_minutes": 120,
        },
    }


async def _create_direct(client: AsyncClient, headers: dict) -> dict:
    conn_response = await client.post(
        "/api/v1/connections", headers=headers, json=_connection_payload()
    )
    assert conn_response.status_code == 201, conn_response.text
    pipeline_response = await client.post(
        "/api/v1/pipelines",
        headers=headers,
        json=_pipeline_payload(conn_response.json()["id"]),
    )
    assert pipeline_response.status_code == 201, pipeline_response.text
    return pipeline_response.json()


def test_single_file_retry_request_requires_snapshot_and_deduplicates() -> None:
    with pytest.raises(ValueError, match="snapshot_key"):
        SnapshotRunRequest(source_tables=["EMPLOYEE"])

    request = SnapshotRunRequest(
        snapshot_key="20260817_120101",
        source_tables=[" employee ", "EMPLOYEE", "department"],
    )
    assert request.source_tables == ["employee", "department"]


@pytest.mark.asyncio
async def test_snapshot_connection_requires_encrypted_password(
    client: AsyncClient, admin_user: User
):
    token = await _admin_token(client)
    response = await client.post(
        "/api/v1/connections",
        headers={"Authorization": f"Bearer {token}"},
        json=_connection_payload(),
    )
    assert response.status_code == 201, response.text
    body = response.json()
    assert body["db_type"] == "snapshot_folder"
    assert body["extra"] == {
        "kind": "snapshot_folder",
        "remote_base_path": r"F:\FTP\HRM",
        "ssh_fingerprint": "SHA256:s5YIMp9p4xMk21dbyr53S115SRHQZyBmEZ81uh9qvMw",
    }
    assert body["secret_configured"] is True
    assert "password" not in body


@pytest.mark.asyncio
async def test_snapshot_connection_requires_ssh_fingerprint(
    client: AsyncClient, admin_user: User
):
    token = await _admin_token(client)
    payload = _connection_payload()
    payload["extra"] = {
        "kind": "snapshot_folder",
        "remote_base_path": r"F:\FTP\HRM",
    }
    response = await client.post(
        "/api/v1/connections",
        headers={"Authorization": f"Bearer {token}"},
        json=payload,
    )
    assert response.status_code == 422, response.text
    assert "ssh_fingerprint" in response.text


@pytest.mark.asyncio
async def test_direct_pipeline_uses_configured_target_and_has_no_seatunnel_artifacts(
    client: AsyncClient, admin_user: User
):
    token = await _admin_token(client)
    headers = {"Authorization": f"Bearer {token}"}
    body = await _create_direct(client, headers)

    assert body["sink_database"] == settings.LAKEHOUSE_DATABASE
    assert body["sink_schema"] == settings.LAKEHOUSE_DATABASE
    assert body["status"] == "active"
    assert body["schedule_type"] == "manual"
    assert body["cron_expression"] is None
    assert body["seatunnel_job_config"] is None
    assert body["dbt_model_name"] is None
    assert body["tables"] == []
    assert body["snapshot_config"]["loader"] == "direct_ssh"
    assert body["snapshot_config"]["execution_owner"] == "dataplatform_worker_97"
    assert body["snapshot_config"]["target_database"] == settings.LAKEHOUSE_DATABASE
    assert body["snapshot_config"]["source_code"] == "HRM"
    assert body["snapshot_config"]["kind"] == "snapshot_ssh"

    pause = await client.put(
        f"/api/v1/pipelines/{body['id']}",
        headers=headers,
        json={"status": "inactive"},
    )
    assert pause.status_code == 200, pause.text
    assert pause.json()["status"] == "inactive"

    trigger = await client.post(
        f"/api/v1/pipelines/{body['id']}/trigger",
        headers=headers,
        json={},
    )
    assert trigger.status_code == 422, trigger.text
    assert "snapshot ssh" in trigger.text.lower()


@pytest.mark.asyncio
async def test_snapshot_ssh_uses_managed_database_and_keeps_source_code(
    client: AsyncClient, admin_user: User
):
    token = await _admin_token(client)
    headers = {"Authorization": f"Bearer {token}"}
    connection_payload = _connection_payload()
    connection_payload.update(
        {
            "name": "ERP snapshot server 248",
            "slug": "erp_snapshot_248",
            "host": "10.0.0.31",
            "username": "erp_reader",
            "description": "Another Windows SSH source",
        }
    )
    connection_payload["extra"] = {
        **connection_payload["extra"],
        "remote_base_path": r"D:\Exports\ERP",
    }
    conn_response = await client.post(
        "/api/v1/connections", headers=headers, json=connection_payload
    )
    assert conn_response.status_code == 201, conn_response.text
    assert conn_response.json()["host"] == "10.0.0.31"

    pipeline_payload = _pipeline_payload(conn_response.json()["id"])
    pipeline_payload.update(
        {
            "name": "ERP Snapshot Direct",
            "sink_database": "erp_gold_zone",
            "sink_schema": "erp_gold_zone",
        }
    )
    pipeline_payload["snapshot_config"] = {
        **pipeline_payload["snapshot_config"],
        "target_database": "erp_gold_zone",
        "source_code": "ERP",
    }
    response = await client.post(
        "/api/v1/pipelines", headers=headers, json=pipeline_payload
    )
    assert response.status_code == 201, response.text
    body = response.json()
    # SingleStore forces its one managed database; the Iceberg lake keeps the
    # namespace the pipeline chose.
    expected = (
        settings.LAKEHOUSE_DATABASE
        if settings.DATALAKE_DIALECT.lower() == "singlestore"
        else "erp_gold_zone"
    )
    assert body["sink_database"] == expected
    assert body["sink_schema"] == expected
    assert body["snapshot_config"]["target_database"] == expected
    assert body["snapshot_config"]["source_code"] == "ERP"

    updated_config = {
        **body["snapshot_config"],
        "target_database": "erp_archive",
    }
    edited = await client.put(
        f"/api/v1/pipelines/{body['id']}",
        headers=headers,
        json={
            "sink_database": "erp_archive",
            "sink_schema": "erp_archive",
            "snapshot_config": updated_config,
        },
    )
    assert edited.status_code == 200, edited.text
    expected_edit = (
        settings.LAKEHOUSE_DATABASE
        if settings.DATALAKE_DIALECT.lower() == "singlestore"
        else "erp_archive"
    )
    assert edited.json()["sink_database"] == expected_edit
    assert edited.json()["sink_schema"] == expected_edit
    assert edited.json()["snapshot_config"]["target_database"] == expected_edit


@pytest.mark.asyncio
async def test_snapshot_pipeline_logging_quality_can_be_renamed(
    client: AsyncClient, admin_user: User, db_session: AsyncSession
):
    """`quality_connection_id` is a UUID; saving the config must not 500."""
    from app.core.security import encrypt_password

    token = await _admin_token(client)
    headers = {"Authorization": f"Bearer {token}"}
    body = await _create_direct(client, headers)
    ct, iv = encrypt_password("quality-secret")
    quality = Connection(
        name="Quality log Oracle",
        slug="quality_log_oracle",
        db_type="oracle",
        host="10.0.0.61",
        port=1521,
        database_name="DB61",
        username="c##datadmin",
        encrypted_password=ct,
        password_iv=iv,
        ssl_enabled=False,
        conn_timeout=10,
        max_pool_size=5,
        roles=["source"],
        created_by=admin_user.id,
        last_test_status="untested",
    )
    db_session.add(quality)
    await db_session.commit()

    config = {**body["snapshot_config"], "quality_connection_id": str(quality.id)}
    with_quality = await client.put(
        f"/api/v1/pipelines/{body['id']}", headers=headers,
        json={"snapshot_config": config},
    )
    assert with_quality.status_code == 200, with_quality.text
    renamed = await client.put(
        f"/api/v1/pipelines/{body['id']}", headers=headers,
        json={"name": "HRM_DAILY_SNAPSHOT_SSH"},
    )
    assert renamed.status_code == 200, renamed.text
    assert renamed.json()["name"] == "HRM_DAILY_SNAPSHOT_SSH"
    assert renamed.json()["snapshot_config"]["quality_connection_id"] == str(quality.id)


@pytest.mark.asyncio
async def test_json_null_snapshot_config_claims_no_namespace(
    client: AsyncClient, admin_user: User, db_session: AsyncSession
):
    """A batch row holding JSON `null` must not read as an HRM snapshot."""
    from sqlalchemy import text as sql_text

    token = await _admin_token(client)
    headers = {"Authorization": f"Bearer {token}"}
    first = await _create_direct(client, headers)
    await db_session.execute(
        sql_text("UPDATE pipelines SET snapshot_config = 'null'::jsonb WHERE id = :id"),
        {"id": first["id"]},
    )
    await db_session.commit()
    second = _pipeline_payload(first["source_connection_id"])
    second["name"] = "HRM writer after the batch row"
    response = await client.post("/api/v1/pipelines", headers=headers, json=second)
    assert response.status_code == 201, response.text


@pytest.mark.asyncio
async def test_snapshot_namespace_collision_is_rejected(
    client: AsyncClient, admin_user: User
):
    token = await _admin_token(client)
    headers = {"Authorization": f"Bearer {token}"}
    first = await _create_direct(client, headers)
    duplicate = _pipeline_payload(first["source_connection_id"])
    duplicate["name"] = "Another HRM writer"
    response = await client.post(
        "/api/v1/pipelines", headers=headers, json=duplicate
    )
    assert response.status_code == 409, response.text
    assert "mã nguồn" in response.text.lower()


@pytest.mark.asyncio
async def test_snapshot_observation_upsert_and_summary(
    client: AsyncClient, admin_user: User
):
    token = await _admin_token(client)
    headers = {"Authorization": f"Bearer {token}"}
    pipeline = await _create_direct(client, headers)
    pipeline_id = pipeline["id"]
    observation = {
        "snapshot_key": "20260814_120102",
        "window": "1200",
        "source_path": r"F:\FTP\HRM\20260814_120102",
        "state": "legacy_success",
        "manifest_hash": "manifest-v1",
        "schema_hash": "schema-v1",
        "table_count": 38,
        "column_count": 1477,
        "source_row_count": 1633798,
        "target_row_count": 1633798,
        "dq_error_count": 0,
        "files": [
            {
                "source_table": "EMPLOYEE",
                "file_name": "EMPLOYEE.csv",
                "size_bytes": 1024,
                "row_count": 10,
                "column_count": 12,
                "state": "validated",
            }
        ],
    }
    first = await client.post(
        f"/api/v1/pipelines/{pipeline_id}/snapshots/observations",
        headers=headers,
        json=observation,
    )
    assert first.status_code == 200, first.text
    first_body = first.json()
    assert first_body["diff_count"] == 0
    assert len(first_body["files"]) == 1

    second_payload = {**observation, "manifest_hash": "manifest-v2", "files": None}
    second = await client.post(
        f"/api/v1/pipelines/{pipeline_id}/snapshots/observations",
        headers=headers,
        json=second_payload,
    )
    assert second.status_code == 200, second.text
    assert second.json()["id"] == first_body["id"]
    assert second.json()["manifest_hash"] == "manifest-v2"
    assert len(second.json()["files"]) == 1

    listing = await client.get(
        f"/api/v1/pipelines/{pipeline_id}/snapshots", headers=headers
    )
    assert listing.status_code == 200, listing.text
    assert listing.json()["total"] == 1

    summary = await client.get(
        f"/api/v1/pipelines/{pipeline_id}/snapshot-summary", headers=headers
    )
    assert summary.status_code == 200, summary.text
    assert summary.json()["target_database"] == settings.LAKEHOUSE_DATABASE
    assert summary.json()["source_code"] == "HRM"
    assert summary.json()["execution_owner"] == "dataplatform_worker_97"
    assert summary.json()["by_state"]["legacy_success"] == 1


@pytest.mark.asyncio
async def test_snapshot_history_is_paged_newest_first(
    client: AsyncClient, admin_user: User
):
    token = await _admin_token(client)
    headers = {"Authorization": f"Bearer {token}"}
    pipeline_id = (await _create_direct(client, headers))["id"]
    keys = ["20260814_120102", "20260814_230102", "20260815_120102"]
    for key in keys:
        response = await client.post(
            f"/api/v1/pipelines/{pipeline_id}/snapshots/observations",
            headers=headers,
            json={
                "snapshot_key": key,
                "window": "1200" if key.endswith("120102") else "2300",
                "source_path": rf"F:\FTP\HRM\{key}",
                "state": "legacy_success",
            },
        )
        assert response.status_code == 200, response.text

    pages = []
    for offset in (0, 2):
        page = await client.get(
            f"/api/v1/pipelines/{pipeline_id}/snapshots",
            headers=headers,
            params={"limit": 2, "offset": offset},
        )
        assert page.status_code == 200, page.text
        assert page.json()["total"] == 3
        pages.append([item["snapshot_key"] for item in page.json()["items"]])
    assert pages == [list(reversed(keys))[:2], keys[:1]]

    negative = await client.get(
        f"/api/v1/pipelines/{pipeline_id}/snapshots",
        headers=headers,
        params={"offset": -1},
    )
    assert negative.status_code == 422


@pytest.mark.asyncio
async def test_direct_snapshot_run_is_queued(
    client: AsyncClient,
    admin_user: User,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
):
    token = await _admin_token(client)
    headers = {"Authorization": f"Bearer {token}"}
    pipeline = await _create_direct(client, headers)
    await db_session.execute(
        update(Connection)
        .where(Connection.id == UUID(pipeline["source_connection_id"]))
        .values(last_test_status="success")
    )
    await db_session.commit()
    calls = []

    class FakePool:
        async def enqueue_job(self, *args, **kwargs):
            calls.append((args, kwargs))
            return object()

    monkeypatch.setattr("app.queue.pool.get_pool", lambda: FakePool())

    async def telegram_ready(_db):
        return True

    monkeypatch.setattr(
        "app.services.hrm_notifications.hrm_telegram_ready", telegram_ready
    )
    response = await client.post(
        f"/api/v1/pipelines/{pipeline['id']}/snapshots/run",
        headers=headers,
        json={"snapshot_key": None, "force": False},
    )
    assert response.status_code == 202, response.text
    assert response.json()["queued"] is True
    assert calls[0][0][0] == "run_hrm_snapshot"
    assert calls[0][0][1] == pipeline["id"]
    assert calls[0][0][2]

    summary = await client.get(
        f"/api/v1/pipelines/{pipeline['id']}/snapshot-summary", headers=headers
    )
    assert summary.status_code == 200, summary.text
    latest_run = summary.json()["latest_run"]
    assert latest_run["run_number"] == 1
    assert latest_run["status"] == "pending"
    assert latest_run["details"]["stage"] == "queued"

    now = datetime.now(timezone.utc)
    await db_session.execute(
        update(PipelineRun)
        .where(PipelineRun.id == UUID(latest_run["id"]))
        .values(
            status="running",
            started_at=now - timedelta(seconds=20),
            heartbeat_at=now,
            rows_read=1_000,
            rows_written=800,
            rows_errored=2,
            total_tables=38,
            tables_succeeded=12,
            tables_failed=1,
            run_metadata={
                **latest_run["details"],
                "stage": "loading_raw",
                "progress": {
                    "stage": "loading_raw",
                    "current_table": "EMPLOYEE",
                    "completed": 12,
                    "total": 38,
                },
            },
        )
    )
    await db_session.commit()
    progress_summary = await client.get(
        f"/api/v1/pipelines/{pipeline['id']}/snapshot-summary", headers=headers
    )
    assert progress_summary.status_code == 200, progress_summary.text
    progress_run = progress_summary.json()["latest_run"]
    assert progress_run["rows_read"] == 1_000
    assert progress_run["rows_written"] == 800
    assert progress_run["total_tables"] == 38
    assert progress_run["tables_succeeded"] == 12
    assert progress_run["tables_failed"] == 1
    assert progress_run["heartbeat_at"] is not None
    assert progress_run["elapsed_seconds"] >= 20
    assert progress_run["records_per_second"] > 0


@pytest.mark.asyncio
async def test_direct_run_requires_verified_telegram(
    client: AsyncClient,
    admin_user: User,
    db_session: AsyncSession,
):
    token = await _admin_token(client)
    headers = {"Authorization": f"Bearer {token}"}
    pipeline = await _create_direct(client, headers)
    await db_session.execute(
        update(Connection)
        .where(Connection.id == UUID(pipeline["source_connection_id"]))
        .values(last_test_status="success")
    )
    await db_session.commit()

    response = await client.post(
        f"/api/v1/pipelines/{pipeline['id']}/snapshots/run",
        headers=headers,
        json={"snapshot_key": None, "force": False},
    )
    assert response.status_code == 422, response.text
    assert "telegram" in response.text.lower()


@pytest.mark.asyncio
async def test_connection_edit_invalidates_previous_successful_test(
    client: AsyncClient,
    admin_user: User,
    db_session: AsyncSession,
):
    token = await _admin_token(client)
    headers = {"Authorization": f"Bearer {token}"}
    created = await client.post(
        "/api/v1/connections", headers=headers, json=_connection_payload()
    )
    connection_id = UUID(created.json()["id"])
    await db_session.execute(
        update(Connection)
        .where(Connection.id == connection_id)
        .values(last_test_status="success")
    )
    await db_session.commit()

    edited = await client.put(
        f"/api/v1/connections/{connection_id}",
        headers=headers,
        json={"username": "hrm_operator_changed"},
    )
    assert edited.status_code == 200, edited.text
    assert edited.json()["secret_configured"] is True
    assert edited.json()["last_test_status"] == "untested"


@pytest.mark.asyncio
async def test_snapshot_observation_rejects_path_outside_hrm_root(
    client: AsyncClient, admin_user: User
):
    token = await _admin_token(client)
    headers = {"Authorization": f"Bearer {token}"}
    pipeline = await _create_direct(client, headers)
    response = await client.post(
        f"/api/v1/pipelines/{pipeline['id']}/snapshots/observations",
        headers=headers,
        json={
            "snapshot_key": "20260814_230100",
            "window": "2300",
            "source_path": r"C:\Temp\20260814_230100",
            "state": "discovered",
        },
    )
    assert response.status_code == 422, response.text
    assert "remote_base_path" in response.text


@pytest.mark.asyncio
async def test_gold_success_requires_gold_counts_and_is_not_downgraded_by_legacy_reporter(
    client: AsyncClient, admin_user: User
):
    token = await _admin_token(client)
    headers = {"Authorization": f"Bearer {token}"}
    pipeline = await _create_direct(client, headers)
    pipeline_id = pipeline["id"]
    gold = {
        "snapshot_key": "20260814_120102",
        "window": "1200",
        "source_path": r"F:\FTP\HRM\20260814_120102",
        "state": "gold_success",
        "schema_hash": "gold-schema-v1",
        "table_count": 38,
        "column_count": 1477,
        "source_row_count": 1633798,
        "target_row_count": 1633798,
        "diff_count": 0,
        "dq_error_count": 8,
        "details": {
            "reporter": "dataplatform_worker_direct_v1",
            "target_database": settings.LAKEHOUSE_DATABASE,
            "source_code": "HRM",
        },
    }
    response = await client.post(
        f"/api/v1/pipelines/{pipeline_id}/snapshots/observations",
        headers=headers,
        json=gold,
    )
    assert response.status_code == 200, response.text
    assert response.json()["state"] == "gold_success"
    assert response.json()["diff_count"] == 0

    # The legacy read-only reporter may replay after gold completed. It must
    # not replace gold counts/state with values from raw_daily.
    legacy = {
        **gold,
        "state": "legacy_success",
        "target_row_count": 1,
        "diff_count": 1633797,
        "details": {"reporter": "windows204_companion_v1"},
    }
    replay = await client.post(
        f"/api/v1/pipelines/{pipeline_id}/snapshots/observations",
        headers=headers,
        json=legacy,
    )
    assert replay.status_code == 200, replay.text
    replay_body = replay.json()
    assert replay_body["state"] == "gold_success"
    assert replay_body["target_row_count"] == 1633798
    assert replay_body["details"]["legacy_reported"] is True

    invalid = await client.post(
        f"/api/v1/pipelines/{pipeline_id}/snapshots/observations",
        headers=headers,
        json={**gold, "snapshot_key": "20260815_120102", "details": {}},
    )
    assert invalid.status_code == 422, invalid.text
    assert "details.target_database" in invalid.text


@pytest.mark.asyncio
async def test_single_file_retry_merges_manifest_and_global_reconciliation(
    client: AsyncClient, admin_user: User
):
    token = await _admin_token(client)
    headers = {"Authorization": f"Bearer {token}"}
    pipeline = await _create_direct(client, headers)
    pipeline_id = pipeline["id"]
    base = {
        "snapshot_key": "20260817_120101",
        "window": "1200",
        "source_path": r"F:\FTP\HRM\20260817_120101",
        "manifest_hash": "manifest-v1",
        "schema_hash": "schema-v1",
        "table_count": 2,
        "column_count": 2,
        "dq_error_count": 0,
        "details": {
            "reporter": "dataplatform_worker_direct_v1",
            "target_database": settings.LAKEHOUSE_DATABASE,
            "source_code": "HRM",
        },
    }
    failed = await client.post(
        f"/api/v1/pipelines/{pipeline_id}/snapshots/observations",
        headers=headers,
        json={
            **base,
            "state": "gold_failed",
            "source_row_count": 12,
            "target_row_count": 10,
            "diff_count": 2,
            "files": [
                {
                    "source_table": "employee",
                    "file_name": "employee.csv",
                    "row_count": 10,
                    "column_count": 1,
                    "state": "reconciled",
                    "details": {
                        "source_rows": 10,
                        "raw_rows": 10,
                        "current_rows": 10,
                        "history_rows": 10,
                        "dq_error_count": 0,
                        "matched": True,
                    },
                },
                {
                    "source_table": "department",
                    "file_name": "department.csv",
                    "row_count": 2,
                    "column_count": 1,
                    "state": "load_failed",
                    "error_message": "CSV thiếu cột",
                },
            ],
        },
    )
    assert failed.status_code == 200, failed.text
    assert failed.json()["state"] == "gold_failed"

    repaired = await client.post(
        f"/api/v1/pipelines/{pipeline_id}/snapshots/observations",
        headers=headers,
        json={
            **base,
            "state": "gold_success",
            "source_row_count": 2,
            "target_row_count": 2,
            "diff_count": 0,
            "file_update_mode": "merge",
            "files": [
                {
                    "source_table": "department",
                    "file_name": "department.csv",
                    "row_count": 2,
                    "column_count": 1,
                    "state": "reconciled",
                    "details": {
                        "source_rows": 2,
                        "raw_rows": 2,
                        "current_rows": 2,
                        "history_rows": 2,
                        "dq_error_count": 0,
                        "matched": True,
                    },
                }
            ],
        },
    )
    assert repaired.status_code == 200, repaired.text
    repaired_body = repaired.json()
    assert repaired_body["state"] == "gold_success"
    assert repaired_body["source_row_count"] == 12
    assert repaired_body["target_row_count"] == 12
    assert {item["state"] for item in repaired_body["files"]} == {"reconciled"}

    reconciliation = await client.get(
        "/api/v1/reconciliation/logs",
        headers=headers,
        params={"pipeline_type": "snapshot", "pipeline_id": pipeline_id},
    )
    assert reconciliation.status_code == 200, reconciliation.text
    body = reconciliation.json()
    assert body["summary"] == {"total": 2, "match": 2, "unmatch": 0, "error": 0}
    assert {item["sink_table"] for item in body["items"]} == {
        "HRM_PUBLIC_EMPLOYEE",
        "HRM_PUBLIC_DEPARTMENT",
    }
