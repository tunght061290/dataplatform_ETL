"""A batch run's job config carries no credential until the Dagster op submits it.

Dagster persists each run config in its run storage (and every backup of it),
and the generated job is stored on the pipeline row for display. Measured on
the StarRocks lake before this change: hundreds of run configs a day held the
source password, and every generated job held the object store secret key and
the catalog token in clear. Placeholders now travel instead; the op fills them
in memory right before the SeaTunnel submit.
"""
from __future__ import annotations

import asyncio
import base64
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app.core.security import encrypt_password
from app.services.pipeline_run_service import (
    PipelineRunService,
    _guard_conn_ref,
    _substitute_placeholders,
)
from app.services.pipeline_secrets import (
    needs_resolution,
    resolve_source_password,
    substitute_hocon_secrets,
)
from orchestration.assets import seatunnel as st


def _oracle_row(password: str) -> dict:
    ct, iv = encrypt_password(password)
    return {
        "id": "conn-1", "db_type": "oracle", "host": "10.0.0.2", "port": 1521,
        "database_name": "ORCL", "username": "etl",
        "encrypted_password": ct, "password_iv": iv, "extra": {},
    }


def test_trigger_keeps_credential_placeholders():
    hocon = (
        'password = "${SOURCE_PASSWORD}"\n'
        'sink_password = "${SINK_PASSWORD}"\n'
        "WHERE updated_at > '${LAST_WATERMARK}'"
    )
    out = _substitute_placeholders(
        hocon, source_password=None, sink_password=None, last_watermark="2026-11-12",
    )
    assert "${SOURCE_PASSWORD}" in out and "${SINK_PASSWORD}" in out
    assert "'2026-11-12'" in out and "${LAST_WATERMARK}" not in out


def test_generated_lake_sink_holds_placeholders_not_keys(monkeypatch):
    from app.services.codegen import seatunnel_generator as gen

    monkeypatch.setattr(gen.settings, "S3_ACCESS_KEY", "AKIA_MUST_NOT_LEAK")
    monkeypatch.setattr(gen.settings, "S3_SECRET_KEY", "SECRET_MUST_NOT_LEAK")
    monkeypatch.setattr(gen.settings, "ICEBERG_REST_TOKEN", "TOKEN_MUST_NOT_LEAK")
    cfg = gen._iceberg_rest_config()
    text = json.dumps(cfg)
    assert "MUST_NOT_LEAK" not in text
    assert cfg["s3_access_key"] == "${S3_ACCESS_KEY}"
    assert cfg["s3_secret_key"] == "${S3_SECRET_KEY}"
    assert cfg["rest_token"] == "${ICEBERG_REST_TOKEN}"
    monkeypatch.setattr(gen.settings, "ICEBERG_REST_TOKEN", "")
    # No token configured: the template's `{% if iceberg.rest_token %}` drops the key.
    assert gen._iceberg_rest_config()["rest_token"] == ""


def test_numeric_guard_plan_references_the_connection_without_password(monkeypatch):
    from app.services.codegen import numeric_profile as np_svc

    monkeypatch.setattr(
        np_svc, "conn_params_from_connection",
        lambda _conn: {"host": "10.0.0.1", "password": "MUST_NOT_LEAK_TO_DAGSTER"},
    )
    risky = SimpleNamespace(
        id=None, source_schema="APP", source_table="T_ORDER", sink_table="t_order",
        sink_version=1, ordinal=0, watermark_column=None, partition_column=None,
        field_mappings=[], sync_mode=None, where_filter=None,
        numeric_profile={"columns": {
            "AMOUNT": {"p": 38, "s": 4, "origin": "default", "needs_review": True}
        }},
    )
    pipe = SimpleNamespace(id="pipe-1", sink_database="raw", sync_mode="full_load")
    conn = SimpleNamespace(
        id="11111111-1111-1111-1111-111111111111", host="10.0.0.1", port=1521,
        database_name="ORCL", username="reader", db_type="oracle",
    )
    svc = object.__new__(PipelineRunService)
    _, plan_str = asyncio.new_event_loop().run_until_complete(svc._numeric_guard(
        pipe=pipe, source_conn=conn, run_tables=[risky], base_hocon="env {}",
        regen_hocon=lambda: "must-not-run", watermark="", per_table_wm={},
        per_table_initial={}, backfill_from=None, backfill_to=None,
    ))
    if plan_str:  # risk plan built: it must not carry the password
        assert "MUST_NOT_LEAK_TO_DAGSTER" not in plan_str
        assert "password" not in json.loads(plan_str)["conn"]
    assert _guard_conn_ref(conn) == {
        "connection_id": "11111111-1111-1111-1111-111111111111",
        "host": "10.0.0.1", "port": 1521, "service": "ORCL", "user": "reader",
    }


@pytest.mark.asyncio
async def test_op_fills_every_placeholder_in_memory_and_escapes(monkeypatch):
    monkeypatch.setattr(st.db, "load_source_connection_row",
                        AsyncMock(return_value=_oracle_row('P@ss"w\\ord')))
    monkeypatch.setattr("app.core.config.settings.S3_ACCESS_KEY", "AK")
    monkeypatch.setattr("app.core.config.settings.S3_SECRET_KEY", 's3"sec')
    monkeypatch.setattr("app.core.config.settings.ICEBERG_REST_TOKEN", "tok")
    cfg = st.IngestPipelineConfig(
        pipeline_id="pipe-1", pipeline_run_id="run-1",
        seatunnel_config=(
            '{"source": [{"password": "${SOURCE_PASSWORD}"}], "sink": [{"iceberg.catalog.config": '
            '{"token": "${ICEBERG_REST_TOKEN}", "s3.access-key-id": "${S3_ACCESS_KEY}", '
            '"s3.secret-access-key": "${S3_SECRET_KEY}"}}]}'
        ),
    )
    resolved = await st._resolve_submit_hocon(cfg, cfg.seatunnel_config)
    assert not needs_resolution(resolved)
    parsed = json.loads(resolved)
    assert parsed["source"][0]["password"] == 'P@ss"w\\ord'
    catalog = parsed["sink"][0]["iceberg.catalog.config"]
    assert catalog == {"token": "tok", "s3.access-key-id": "AK", "s3.secret-access-key": 's3"sec'}
    assert "${SOURCE_PASSWORD}" in cfg.seatunnel_config  # the stored config is untouched


@pytest.mark.asyncio
async def test_a_job_without_placeholders_is_submitted_as_is(monkeypatch):
    loader = AsyncMock()
    monkeypatch.setattr(st.db, "load_source_connection_row", loader)
    cfg = st.IngestPipelineConfig(pipeline_id="p", pipeline_run_id="r", seatunnel_config="env {}")
    assert await st._resolve_submit_hocon(cfg, "env {}") == "env {}"
    loader.assert_not_awaited()


@pytest.mark.asyncio
async def test_guard_connection_gets_its_password_in_memory(monkeypatch):
    monkeypatch.setattr(st.db, "load_source_connection_row",
                        AsyncMock(return_value=_oracle_row("secret_oracle_pw")))
    cfg = st.IngestPipelineConfig(pipeline_id="pipe-1", pipeline_run_id="run-1", seatunnel_config="env {}")
    resolved = await st._resolve_guard_conn_params(cfg, {
        "connection_id": "conn-1", "host": "10.0.0.2", "port": 1521, "service": "ORCL", "user": "etl",
    })
    assert resolved["password"] == "secret_oracle_pw" and resolved["host"] == "10.0.0.2"
    legacy = {"host": "h", "password": "legacy_pw"}  # plans written before the change
    assert await st._resolve_guard_conn_params(cfg, legacy) is legacy


@pytest.mark.asyncio
async def test_submit_is_sent_once_more_when_seatunnel_could_not_create_the_source(monkeypatch):
    from app.integrations.seatunnel_client import SeaTunnelClientError

    monkeypatch.setattr(st, "_SUBMIT_RETRY_PAUSE_SEC", 0)
    monkeypatch.setattr(st.db, "is_cancel_requested", AsyncMock(return_value=False))
    monkeypatch.setattr(st.db, "update_heartbeat", AsyncMock())
    client = SimpleNamespace(submit_job=AsyncMock(side_effect=[
        SeaTunnelClientError("Factory initialize failed"), "job-2",
    ]))
    ctx = SimpleNamespace(log=SimpleNamespace(warning=lambda *_: None))
    cfg = st.IngestPipelineConfig(pipeline_id="p", pipeline_run_id="r", seatunnel_config="env {}")
    assert await st._submit_job(ctx, cfg, client, "env {}", "job") == "job-2"
    assert client.submit_job.await_count == 2


@pytest.mark.asyncio
async def test_any_other_submit_error_is_not_retried(monkeypatch):
    from app.integrations.seatunnel_client import SeaTunnelClientError

    client = SimpleNamespace(submit_job=AsyncMock(side_effect=SeaTunnelClientError("HTTP 500")))
    ctx = SimpleNamespace(log=SimpleNamespace(warning=lambda *_: None))
    cfg = st.IngestPipelineConfig(pipeline_id="p", pipeline_run_id="r", seatunnel_config="env {}")
    with pytest.raises(SeaTunnelClientError):
        await st._submit_job(ctx, cfg, client, "env {}", "job")
    assert client.submit_job.await_count == 1


def test_source_password_kinds():
    ct, iv = encrypt_password("user:p@ss")
    assert resolve_source_password(
        db_type="rest_api", encrypted_password=ct, password_iv=iv, extra={"auth_kind": "basic"},
    ) == base64.b64encode(b"user:p@ss").decode("ascii")
    assert resolve_source_password(db_type="file", encrypted_password=None, password_iv=None,
                                   extra={"storage": "local"}) == ""
    assert substitute_hocon_secrets('h = "${SOURCE_PASSWORD}"', source_password='a"b') == 'h = "a\\"b"'
