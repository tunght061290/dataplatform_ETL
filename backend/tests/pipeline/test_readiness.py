"""Phase M1a Source Readiness — backend tests.

Covers:
1. `validate_readiness_sql` — SELECT/WITH OK; INSERT/UPDATE/DELETE/CREATE/
   DROP/ALTER/TRUNCATE/multi-stmt rejected. Pure-function tests.
2. `ReadinessService.create_check / update_check / list / delete` — DB-backed
   smoke với `db_session` fixture.
3. Poll flow: mock the driver helpers (`_probe_postgresql` / `_probe_mysql`)
   để không cần external DB. Verify (a) AND logic; (b) timeout return shape;
   (c) ready short-circuit.
"""
from __future__ import annotations

import json
import uuid

import pytest

from app.models.connection import Connection
from app.models.pipeline import Pipeline
from app.modules.pipeline.exceptions import InvalidReadinessSqlError
from app.modules.pipeline.readiness_service import ReadinessService
from app.modules.pipeline.readiness_sql_validator import validate_readiness_sql


# ── 1. SQL validator ────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT 1",
        "SELECT * FROM dwh.flag_eod",
        "SELECT 1 FROM flags WHERE day = current_date AND ready = true",
        "WITH cte AS (SELECT 1) SELECT * FROM cte",
        "  select 1  ",
    ],
)
def test_validate_readiness_sql_accepts_select(sql):
    # Must not raise.
    validate_readiness_sql(sql)


@pytest.mark.parametrize(
    "sql",
    [
        "INSERT INTO flags(day) VALUES (current_date)",
        "UPDATE flags SET ready = true",
        "DELETE FROM flags",
        "CREATE TABLE x (id int)",
        "DROP TABLE flags",
        "ALTER TABLE flags ADD COLUMN x int",
        "TRUNCATE TABLE flags",
        "GRANT SELECT ON flags TO public",
        "SELECT 1; DROP TABLE flags",
        "SELECT 1; SELECT 2",
        "",
        "   ",
        "this is not sql at all $$$",
    ],
)
def test_validate_readiness_sql_rejects(sql):
    with pytest.raises(InvalidReadinessSqlError):
        validate_readiness_sql(sql)


# ── 2. Service CRUD smoke ───────────────────────────────────────────────────


async def _mk_connection(session) -> Connection:
    conn = Connection(
        name=f"src_{uuid.uuid4().hex[:6]}",
        slug=f"src{uuid.uuid4().hex[:6]}",
        db_type="postgresql",
        host="localhost",
        port=5432,
        database_name="dwh",
        username="ro_user",
        encrypted_password=b"\x00" * 32,
        password_iv=b"\x00" * 12,
        ssl_enabled=False,
        roles=["source"],
    )
    session.add(conn)
    await session.flush()
    await session.refresh(conn)
    return conn


async def _mk_pipeline(session, source_connection_id) -> Pipeline:
    pipe = Pipeline(
        name=f"pipe_{uuid.uuid4().hex[:8]}",
        source_connection_id=source_connection_id,
        source_table="orders",
        sink_table="orders_raw",
        sink_database="raw",
        sink_schema="raw",
        field_mappings=[],
        pipeline_type="batch",
    )
    session.add(pipe)
    await session.flush()
    await session.refresh(pipe)
    return pipe


@pytest.mark.asyncio
async def test_create_and_list_check(db_session):
    svc = ReadinessService(db_session)
    conn = await _mk_connection(db_session)
    pipe = await _mk_pipeline(db_session, conn.id)

    created = await svc.create_check(
        pipeline_id=pipe.id,
        name="DWH cờ EOD",
        connection_id=conn.id,
        check_sql="SELECT 1 FROM flags WHERE day = current_date",
        poll_interval_seconds=30,
        timeout_seconds=600,
        enabled=True,
    )
    await db_session.commit()

    listed = await svc.list_checks_for_pipeline(pipe.id)
    assert len(listed) == 1
    assert listed[0].id == created.id
    assert listed[0].name == "DWH cờ EOD"
    assert listed[0].poll_interval_seconds == 30


@pytest.mark.asyncio
async def test_create_check_rejects_invalid_sql(db_session):
    svc = ReadinessService(db_session)
    conn = await _mk_connection(db_session)
    pipe = await _mk_pipeline(db_session, conn.id)

    with pytest.raises(InvalidReadinessSqlError):
        await svc.create_check(
            pipeline_id=pipe.id,
            name="bad",
            connection_id=conn.id,
            check_sql="DELETE FROM flags",
        )


@pytest.mark.asyncio
async def test_update_and_delete_check(db_session):
    svc = ReadinessService(db_session)
    conn = await _mk_connection(db_session)
    pipe = await _mk_pipeline(db_session, conn.id)

    check = await svc.create_check(
        pipeline_id=pipe.id,
        name="orig",
        connection_id=conn.id,
        check_sql="SELECT 1",
    )
    await db_session.commit()

    updated = await svc.update_check(check.id, name="renamed", enabled=False)
    await db_session.commit()
    assert updated.name == "renamed"
    assert updated.enabled is False

    await svc.delete_check(check.id)
    await db_session.commit()
    assert (await svc.list_checks_for_pipeline(pipe.id)) == []


# ── 3. Poll flow (driver mocked) ────────────────────────────────────────────


@pytest.mark.asyncio
async def test_poll_no_enabled_checks_returns_ready_immediately(db_session):
    svc = ReadinessService(db_session)
    conn = await _mk_connection(db_session)
    pipe = await _mk_pipeline(db_session, conn.id)
    # Insert a disabled check; should still be ready=True (no enabled).
    await svc.create_check(
        pipeline_id=pipe.id,
        name="off",
        connection_id=conn.id,
        check_sql="SELECT 1",
        enabled=False,
    )
    await db_session.commit()

    result = await svc.poll_until_ready_or_timeout(pipe.id, uuid.uuid4())
    assert result["ready"] is True
    assert result["attempts"] == []
    assert result["failed_check_id"] is None


@pytest.mark.asyncio
async def test_poll_ready_when_probe_returns_rows(db_session, monkeypatch):
    svc = ReadinessService(db_session)
    conn = await _mk_connection(db_session)
    pipe = await _mk_pipeline(db_session, conn.id)
    await svc.create_check(
        pipeline_id=pipe.id,
        name="eod",
        connection_id=conn.id,
        check_sql="SELECT 1",
        poll_interval_seconds=5,
        timeout_seconds=30,
    )
    await db_session.commit()

    async def fake_probe(connection, sql):
        return 1, None

    monkeypatch.setattr(
        "app.modules.pipeline.readiness_service._probe_check", fake_probe
    )

    result = await svc.poll_until_ready_or_timeout(pipe.id, uuid.uuid4())
    assert result["ready"] is True
    assert len(result["attempts"]) == 1
    assert result["failed_check_id"] is None


@pytest.mark.asyncio
async def test_poll_timeout_returns_failed_check_id(db_session, monkeypatch):
    svc = ReadinessService(db_session)
    conn = await _mk_connection(db_session)
    pipe = await _mk_pipeline(db_session, conn.id)
    check = await svc.create_check(
        pipeline_id=pipe.id,
        name="never_ready",
        connection_id=conn.id,
        check_sql="SELECT 1",
        # Tight timeout for the test — 2s total, tick 1s.
        poll_interval_seconds=5,
        timeout_seconds=30,
    )
    await db_session.commit()

    # Force a near-zero deadline by patching the timeout fields on the check.
    check.timeout_seconds = 1
    check.poll_interval_seconds = 5
    await db_session.commit()

    async def fake_probe(connection, sql):
        return 0, None  # never ready

    monkeypatch.setattr(
        "app.modules.pipeline.readiness_service._probe_check", fake_probe
    )

    result = await svc.poll_until_ready_or_timeout(pipe.id, uuid.uuid4())
    assert result["ready"] is False
    # failed_check_id is str()-ed so the result dict stays JSON-serializable
    # (the op persists it via json.dumps into pipeline_runs.metadata).
    assert result["failed_check_id"] == str(check.id)
    assert isinstance(result["failed_check_id"], str)
    assert len(result["attempts"]) >= 1
    # Regression: the whole result must be json.dumps-able — a raw UUID here
    # crashed the readiness op ("Object of type UUID is not JSON
    # serializable") and orphaned runs at status='waiting_source'.
    json.dumps({"readiness": result})


@pytest.mark.asyncio
async def test_poll_and_logic_one_check_fails_blocks(db_session, monkeypatch):
    svc = ReadinessService(db_session)
    conn = await _mk_connection(db_session)
    pipe = await _mk_pipeline(db_session, conn.id)
    ok_check = await svc.create_check(
        pipeline_id=pipe.id,
        name="ok",
        connection_id=conn.id,
        check_sql="SELECT 1",
        poll_interval_seconds=5,
        timeout_seconds=1,
    )
    fail_check = await svc.create_check(
        pipeline_id=pipe.id,
        name="fail",
        connection_id=conn.id,
        check_sql="SELECT 1",
        poll_interval_seconds=5,
        timeout_seconds=1,
    )
    await db_session.commit()

    async def fake_probe(connection, sql):
        # Probe is called per check, in the order list_checks_for_pipeline
        # returns (created_at ASC). The 2nd check ("fail") returns 0 rows so
        # AND logic fails, even when "ok" returns 1.
        # We distinguish by inspecting the SQL: same here, so use a counter.
        fake_probe.calls = getattr(fake_probe, "calls", 0) + 1
        # Alternate: odd calls → 1 row (ok), even → 0 rows (fail).
        return (1 if fake_probe.calls % 2 == 1 else 0), None

    monkeypatch.setattr(
        "app.modules.pipeline.readiness_service._probe_check", fake_probe
    )

    result = await svc.poll_until_ready_or_timeout(pipe.id, uuid.uuid4())
    assert result["ready"] is False
    # Failure attributed to whichever check returned 0 rows first.
    assert result["failed_check_id"] in {str(ok_check.id), str(fail_check.id)}
