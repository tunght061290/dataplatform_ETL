"""The source's own SESSIONS_PER_USER is the hard ceiling on readers.

`max_pool_size` is a number an operator typed; they cannot see the Oracle
profile behind the account. Raising it past the profile does not fail at save
time — it fails mid-run with ORA-02391, after the targets are already
truncated. These tests pin that the discovered limit wins and that the operator
is told which ceiling they actually hit.
"""
from __future__ import annotations

import json
from uuid import uuid4

import pytest

from app.core.exceptions import ValidationException
from app.models.connection import Connection
from app.models.pipeline import Pipeline
from app.models.pipeline_table import PipelineTable
from app.services.codegen import source_sessions as ss
from app.services.codegen.seatunnel_generator import (
    generate_seatunnel_hocon_for_tables,
)


def _conn(max_pool_size: int = 20, extra: dict | None = None) -> Connection:
    return Connection(
        name="tts_cu", slug="tts_cu", db_type="oracle", host="h", port=1521,
        database_name="ttsdb", username="TTS_COE_view",
        encrypted_password=b"x", password_iv=b"x", ssl_enabled=False,
        conn_timeout=10, max_pool_size=max_pool_size, roles=["source"],
        last_test_status="untested", extra=extra,
    )


def _pipe() -> Pipeline:
    return Pipeline(
        name="tts", description=None, source_connection_id=uuid4(),
        source_schema="QLSCDV", source_table="T", sink_database="raw_daily",
        sink_schema=None, sink_table="TTS_T", sync_mode="full_load",
        watermark_column=None, field_mappings=[], where_filter=None,
        batch_size=5000, partition_column=None, parallelism=1,
        error_handling="abort_job", schedule_type="manual", cron_expression=None,
        retry_count=0, retry_interval_minutes=5, status="draft", version=1,
    )


def _tables(n: int) -> list[PipelineTable]:
    return [
        PipelineTable(
            source_schema="QLSCDV", source_table=f"T{i}", sink_table=f"TTS_T{i}",
            field_mappings=[], where_filter=None, sync_mode="full_load",
            delete_handling="none", ordinal=i,
        )
        for i in range(n)
    ]


def _render(conn: Connection, n_tables: int) -> dict:
    return json.loads(
        generate_seatunnel_hocon_for_tables(
            _pipe(), conn, _tables(n_tables), use_iceberg=False,
        )
    )


# ─── Reading the cached limit ────────────────────────────────────────────
def test_unlimited_profile_reads_as_no_ceiling() -> None:
    assert ss.cached_session_limit(
        _conn(extra={ss.EXTRA_KEY: "unlimited"})
    ) is None


def test_numeric_profile_limit_is_read() -> None:
    assert ss.cached_session_limit(_conn(extra={ss.EXTRA_KEY: 5})) == 5


def test_undiscovered_connection_has_no_ceiling() -> None:
    assert ss.cached_session_limit(_conn(extra={})) is None
    assert ss.cached_session_limit(_conn(extra=None)) is None


@pytest.mark.parametrize("bad", ["", "abc", 0, -3, None])
def test_unusable_values_do_not_invent_a_ceiling(bad) -> None:
    assert ss.cached_session_limit(_conn(extra={ss.EXTRA_KEY: bad})) is None


# ─── The guard ───────────────────────────────────────────────────────────
def test_profile_limit_beats_a_larger_max_pool_size() -> None:
    """max_pool_size=20 must not authorise 8 readers when Oracle allows 5."""
    conn = _conn(max_pool_size=20, extra={ss.EXTRA_KEY: 5})

    with pytest.raises(ValidationException, match="SESSIONS_PER_USER=5"):
        _render(conn, 8)


def test_the_message_says_raising_max_pool_size_will_not_help() -> None:
    conn = _conn(max_pool_size=20, extra={ss.EXTRA_KEY: 5})

    with pytest.raises(ValidationException) as exc:
        _render(conn, 8)
    assert "ORA-02391" in str(exc.value)
    assert "TTS_COE_view" in str(exc.value)


def test_within_the_profile_limit_still_renders() -> None:
    conn = _conn(max_pool_size=20, extra={ss.EXTRA_KEY: 5})

    cfg = _render(conn, 5)
    assert len(cfg["source"]) == 5


def test_unlimited_profile_leaves_max_pool_size_in_charge() -> None:
    conn = _conn(max_pool_size=4, extra={ss.EXTRA_KEY: "unlimited"})

    cfg = _render(conn, 4)
    assert len(cfg["source"]) == 4
    with pytest.raises(ValidationException, match="max_pool_size"):
        _render(conn, 5)


def test_undiscovered_limit_preserves_previous_behaviour() -> None:
    conn = _conn(max_pool_size=6, extra=None)

    assert len(_render(conn, 6)["source"]) == 6
    with pytest.raises(ValidationException, match="max_pool_size"):
        _render(conn, 7)


# ─── Discovery ───────────────────────────────────────────────────────────
@pytest.mark.asyncio
async def test_every_supported_engine_is_probed_not_just_oracle(
    monkeypatch,
) -> None:
    """A ceiling exists on PostgreSQL and MySQL too, so ask them as well."""
    conn = _conn(extra={})
    conn.db_type = "postgresql"
    monkeypatch.setattr(
        "app.services.codegen.numeric_profile.conn_params_from_connection",
        lambda c: {},
    )

    async def _probe(_params):
        return 12

    monkeypatch.setattr(ss, "_probe_postgres", _probe)

    class _Session:
        async def commit(self):
            return None

    assert await ss.ensure_source_session_limit(_Session(), conn) == 12
    assert conn.extra[ss.EXTRA_KEY] == 12


@pytest.mark.asyncio
async def test_an_engine_we_cannot_ask_is_not_recorded_as_unlimited(
    monkeypatch,
) -> None:
    """"unlimited" licenses concurrent runs, so it must mean a real answer."""
    conn = _conn(extra={})
    conn.db_type = "db2"
    monkeypatch.setattr(
        "app.services.codegen.numeric_profile.conn_params_from_connection",
        lambda c: {},
    )

    assert await ss.ensure_source_session_limit(None, conn) is None
    assert ss.EXTRA_KEY not in conn.extra


@pytest.mark.asyncio
async def test_a_failed_probe_is_not_recorded_as_unlimited(monkeypatch) -> None:
    """Same for an engine that was asked but could not answer."""
    conn = _conn(extra={})

    def _boom(*_a, **_k):
        raise RuntimeError("ORA-12541 no listener")

    monkeypatch.setattr(ss, "_fetch_sync", _boom)
    monkeypatch.setattr(
        "app.services.codegen.numeric_profile.conn_params_from_connection",
        lambda c: {},
    )

    assert await ss.ensure_source_session_limit(None, conn) is None
    assert ss.EXTRA_KEY not in conn.extra


@pytest.mark.asyncio
async def test_a_failed_probe_does_not_block_the_run(monkeypatch) -> None:
    """The guard and max_pool_size still apply; a probe error must not raise."""
    def _boom(*_a, **_k):
        raise RuntimeError("ORA-12541 no listener")

    monkeypatch.setattr(ss, "_fetch_sync", _boom)
    monkeypatch.setattr(
        "app.services.codegen.numeric_profile.conn_params_from_connection",
        lambda c: {},
    )
    assert await ss.ensure_source_session_limit(None, _conn(extra={})) is None


@pytest.mark.asyncio
async def test_an_already_discovered_limit_is_not_probed_again(monkeypatch) -> None:
    def _boom(*_a, **_k):  # pragma: no cover - must not run
        raise AssertionError("re-probed a cached connection")

    monkeypatch.setattr(ss, "_fetch_sync", _boom)
    conn = _conn(extra={ss.EXTRA_KEY: 5})
    assert await ss.ensure_source_session_limit(None, conn) == 5


# ─── Probing by source type ──────────────────────────────────────────────
@pytest.mark.asyncio
async def test_an_unknown_source_type_reports_no_ceiling() -> None:
    """SQL Server and friends have no per-account limit to read."""
    assert await ss.probe_session_limit("sqlserver", {}) is None
    assert await ss.probe_session_limit("", {}) is None


@pytest.mark.asyncio
async def test_a_probe_error_reports_no_ceiling(monkeypatch) -> None:
    """A failed probe must never widen the budget, only leave it unchanged."""
    def _boom(*_a, **_k):
        raise RuntimeError("ORA-12541")

    monkeypatch.setattr(ss, "_fetch_sync", _boom)
    assert await ss.probe_session_limit("oracle", {}) is None


@pytest.mark.asyncio
async def test_oracle_limit_is_read(monkeypatch) -> None:
    monkeypatch.setattr(ss, "_fetch_sync", lambda params: 5)
    assert await ss.probe_session_limit("oracle", {}) == 5


@pytest.mark.asyncio
async def test_postgres_and_mysql_route_to_their_own_probe(monkeypatch) -> None:
    async def _pg(_p):
        return 12

    async def _my(_p):
        return 7

    monkeypatch.setattr(ss, "_probe_postgres", _pg)
    monkeypatch.setattr(ss, "_probe_mysql", _my)
    assert await ss.probe_session_limit("postgresql", {}) == 12
    assert await ss.probe_session_limit("mysql", {}) == 7
    assert await ss.probe_session_limit("singlestore", {}) == 7


@pytest.mark.parametrize(
    "raw,unlimited,expected",
    [("5", "UNLIMITED", 5), (5, "UNLIMITED", 5),
     ("UNLIMITED", "UNLIMITED", None), ("-1", "-1", None), (0, "0", None)],
)
def test_each_dialects_spelling_of_no_limit(raw, unlimited, expected) -> None:
    assert ss._parse_limit(raw, unlimited=unlimited) == expected
