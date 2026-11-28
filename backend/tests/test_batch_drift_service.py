"""Batch schema drift service tests — 2026-05-28.

Tests cover the full BatchDriftService matrix:
  - diff_columns: each change_type × severity combo.
  - detect_for_pipeline: first snapshot, additive auto-apply, additive block,
    breaking pause (raise), breaking version-bump, audit emission counts,
    snapshot preservation on block.

Strategy: mock `_fetch_source_columns` via monkeypatch so we don't need a
live MySQL/PG source DB. Use real DB session + real Pipeline/PipelineTable
ORM rows so policy reads + sink_version writes are exercised end-to-end.
"""
from __future__ import annotations

import asyncio
import sys
import types
import uuid
from datetime import datetime, timezone
from typing import Any

import pytest
import pytest_asyncio
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import ValidationException
from app.core.security import encrypt_password
from app.models.batch_schema_drift import BatchSchemaDrift
from app.models.catalog import SourceTableCache
from app.models.connection import Connection
from app.models.pipeline import Pipeline
from app.models.pipeline_table import PipelineTable
from app.modules.audit.service import AuditService
from app.services import batch_drift_service as drift_mod
from app.services.batch_drift_service import (
    BatchDriftService,
    ColumnChange,
    OracleObjectToken,
    diff_columns,
    raise_if_blocked,
)


# ─── Helpers ────────────────────────────────────────────────────────────


def _col(name: str, dtype: str, nullable: bool = True) -> dict[str, Any]:
    return {"name": name, "data_type": dtype, "is_nullable": nullable}


def _make_pipeline_table(
    source_table: str = "orders",
    sink_table: str = "orders",
    snapshot: list[dict[str, Any]] | None = None,
    sink_version: int = 1,
) -> PipelineTable:
    """In-memory PipelineTable (no DB) — for diff_columns unit tests."""
    return PipelineTable(
        id=uuid.uuid4(),
        pipeline_id=uuid.uuid4(),
        source_schema="public",
        source_table=source_table,
        sink_table=sink_table,
        field_mappings=[],
        ordinal=0,
        source_schema_snapshot=snapshot,
        sink_version=sink_version,
    )


@pytest.mark.asyncio
async def test_oracle_object_token_guard_accepts_views(monkeypatch) -> None:
    """A selectable Oracle VIEW must pass the same token guard as a TABLE."""
    captured_sql: list[str] = []
    ddl_at = datetime(2026, 9, 2)

    class _Cursor:
        def execute(self, sql, _binds):  # noqa: ANN001
            captured_sql.append(sql)

        @staticmethod
        def fetchall():
            return [("V_ORDERS", 42, ddl_at, "VALID", "VIEW")]

        @staticmethod
        def close() -> None:
            return None

    class _Db:
        call_timeout = 0
        client_identifier = ""
        module = ""
        action = ""

        @staticmethod
        def cursor():
            return _Cursor()

        @staticmethod
        def close() -> None:
            return None

    monkeypatch.setitem(
        sys.modules,
        "oracledb",
        types.SimpleNamespace(connect=lambda **_kwargs: _Db()),
    )
    monkeypatch.setattr(
        "app.core.oracle_client.ensure_thick_mode", lambda: None
    )
    monkeypatch.setattr(
        "app.core.security.decrypt_password", lambda *_args: "secret"
    )
    conn = Connection(
        id=uuid.uuid4(),
        name="oracle-source",
        slug="oracle_source",
        sink_table_prefix="oracle_source",
        db_type="oracle",
        host="127.0.0.1",
        port=1521,
        database_name="ORCL",
        username="reader",
        encrypted_password=b"ciphertext",
        password_iv=b"iv",
    )
    table = _make_pipeline_table(source_table="V_ORDERS")
    table.source_schema = "QLSC"

    tokens = await BatchDriftService(None)._fetch_oracle_ddl_tokens(  # type: ignore[arg-type]
        conn, [table]
    )

    assert tokens[("QLSC", "V_ORDERS")].object_id == 42
    # The cache row the guard writes must say VIEW, or the table picker would
    # list the view as a table and offer it to CDC.
    assert tokens[("QLSC", "V_ORDERS")].object_type == "VIEW"
    assert "object_type IN ('TABLE', 'VIEW')" in captured_sql[0]


# ─── diff_columns: pure unit tests ──────────────────────────────────────


def test_diff_columns_no_change() -> None:
    snap = [_col("id", "bigint", False), _col("name", "varchar", True)]
    curr = [_col("id", "bigint", False), _col("name", "varchar", True)]
    assert diff_columns("postgresql", snap, curr, _make_pipeline_table()) == []


def test_diff_columns_add_column_is_additive() -> None:
    snap = [_col("id", "bigint", False)]
    curr = [_col("id", "bigint", False), _col("email", "varchar", True)]
    changes = diff_columns("postgresql", snap, curr, _make_pipeline_table())
    assert len(changes) == 1
    assert changes[0].change_type == "add_column"
    assert changes[0].column_name == "email"
    assert changes[0].severity == "additive"


def test_diff_columns_drop_column_is_breaking() -> None:
    snap = [_col("id", "bigint", False), _col("legacy", "text", True)]
    curr = [_col("id", "bigint", False)]
    changes = diff_columns("postgresql", snap, curr, _make_pipeline_table())
    assert len(changes) == 1
    assert changes[0].change_type == "drop_column"
    assert changes[0].column_name == "legacy"
    assert changes[0].severity == "breaking"


def test_diff_columns_type_change_canonical_alias_ignored() -> None:
    """varchar ↔ character varying canonical-equal — không flag."""
    snap = [_col("name", "varchar", True)]
    curr = [_col("name", "character varying", True)]
    changes = diff_columns("postgresql", snap, curr, _make_pipeline_table())
    assert changes == []


def test_diff_columns_type_change_real_is_breaking() -> None:
    snap = [_col("amount", "integer", False)]
    curr = [_col("amount", "text", False)]
    changes = diff_columns("postgresql", snap, curr, _make_pipeline_table())
    assert len(changes) == 1
    assert changes[0].change_type == "type_change"
    assert changes[0].severity == "breaking"


def test_diff_columns_nullable_relax_is_additive() -> None:
    snap = [_col("note", "text", False)]
    curr = [_col("note", "text", True)]
    changes = diff_columns("postgresql", snap, curr, _make_pipeline_table())
    assert len(changes) == 1
    assert changes[0].change_type == "nullable_change"
    assert changes[0].severity == "additive"


def test_diff_columns_nullable_tighten_is_breaking() -> None:
    snap = [_col("note", "text", True)]
    curr = [_col("note", "text", False)]
    changes = diff_columns("postgresql", snap, curr, _make_pipeline_table())
    assert len(changes) == 1
    assert changes[0].change_type == "nullable_change"
    assert changes[0].severity == "breaking"


def test_raise_if_blocked_raises_validation_when_flagged() -> None:
    from app.core.exceptions import ValidationException
    from app.services.batch_drift_service import DriftReport

    rep = DriftReport(
        has_breaking_blocked=True, pause_message="breaking schema change"
    )
    with pytest.raises(ValidationException):
        raise_if_blocked(rep)


def test_raise_if_blocked_noop_when_clean() -> None:
    from app.services.batch_drift_service import DriftReport

    rep = DriftReport()
    raise_if_blocked(rep)  # không raise


# ─── Service-level fixtures (real DB) ───────────────────────────────────


@pytest_asyncio.fixture
async def _persisted(db_session: AsyncSession):
    """Tạo Connection + Pipeline + PipelineTable thật trong DB test.

    Trả về tuple (conn, pipe, table) để mỗi test áp policy/snapshot khác nhau.
    """
    enc, iv = encrypt_password("test")
    conn = Connection(
        slug=f"src-{uuid.uuid4().hex[:8]}",
        name="test src",
        db_type="postgresql",
        host="dummy",
        port=5432,
        database_name="dummy",
        username="dummy",
        encrypted_password=enc,
        password_iv=iv,
    )
    db_session.add(conn)
    await db_session.flush()

    pipe = Pipeline(
        name=f"pipe-{uuid.uuid4().hex[:8]}",
        source_connection_id=conn.id,
        source_schema="public",
        source_table="orders",
        sink_database="raw",
        sink_schema="raw",
        sink_table="orders",
        sync_mode="full_load",
        field_mappings=[],
        status="active",
        mapping_rules={
            "schema": {
                "auto_update_schema": False,
                "on_breaking_change": "pause",
            }
        },
    )
    db_session.add(pipe)
    await db_session.flush()

    t = PipelineTable(
        pipeline_id=pipe.id,
        source_schema="public",
        source_table="orders",
        sink_table="orders",
        field_mappings=[],
        ordinal=0,
        sink_version=1,
    )
    db_session.add(t)
    await db_session.commit()
    await db_session.refresh(pipe)
    await db_session.refresh(t)
    return conn, pipe, t


def _patch_fetch(monkeypatch, cols: list[dict[str, Any]]) -> None:
    async def _fake(_conn, _schema, _table):  # noqa: ANN001
        return cols

    monkeypatch.setattr(drift_mod, "_fetch_source_columns", _fake)


@pytest.mark.asyncio
async def test_source_metadata_for_multiple_tables_is_fetched_concurrently(
    db_session: AsyncSession, _persisted, monkeypatch
) -> None:
    conn, pipe, first = _persisted
    cols = [_col("id", "bigint", False)]
    first.source_schema_snapshot = cols
    second = _make_pipeline_table(
        source_table="orders_2", sink_table="orders_2", snapshot=cols
    )
    started = 0
    both_started = asyncio.Event()

    async def _fetch(_conn, _schema, _table):  # noqa: ANN001
        nonlocal started
        started += 1
        if started == 2:
            both_started.set()
        await asyncio.wait_for(both_started.wait(), timeout=0.5)
        return cols

    monkeypatch.setattr(drift_mod, "_fetch_source_columns", _fetch)
    svc = BatchDriftService(db_session)

    report = await svc.detect_for_pipeline(pipe, conn, [first, second])

    assert started == 2
    assert report.decisions == []


@pytest.mark.asyncio
async def test_oracle_unchanged_token_uses_cache_without_dictionary_probe(
    db_session: AsyncSession, _persisted, monkeypatch
) -> None:
    conn, pipe, table = _persisted
    conn.db_type = "oracle"
    pipe.parallelism = 1
    columns = [_col("DAY_KEY", "NUMBER", False)]
    table.source_schema_snapshot = columns
    ddl_at = datetime(2026, 8, 1, tzinfo=timezone.utc)
    cache = SourceTableCache(
        connection_id=conn.id,
        schema_name="PUBLIC",
        table_name="ORDERS",
        columns=[
            {
                "name": "DAY_KEY",
                "data_type": "NUMBER(8,0)",
                "nullable": False,
                "is_partition_key": False,
            }
        ],
        last_ddl_at=ddl_at,
        source_object_id=42,
        source_object_status="VALID",
        oracle_partition_metadata_loaded=False,
    )
    db_session.add(cache)
    await db_session.commit()

    async def _tokens(_conn, _tables):  # noqa: ANN001
        return {
            ("PUBLIC", "ORDERS"): OracleObjectToken(
                object_id=42,
                last_ddl_at=ddl_at,
                status="VALID",
            )
        }

    async def _unexpected_bulk(*_args, **_kwargs):  # noqa: ANN002, ANN003
        raise AssertionError("unchanged DDL token must not query ALL_TAB_COLUMNS")

    svc = BatchDriftService(db_session)
    monkeypatch.setattr(svc, "_fetch_oracle_ddl_tokens", _tokens)
    monkeypatch.setattr(svc, "_fetch_oracle_columns_bulk", _unexpected_bulk)

    report = await svc.detect_for_pipeline(pipe, conn, [table])

    assert report.decisions == []
    assert report.current_columns[table.id][0]["name"] == "DAY_KEY"


@pytest.mark.asyncio
async def test_oracle_reader_increase_refreshes_partition_metadata_once(
    db_session: AsyncSession, _persisted, monkeypatch
) -> None:
    conn, pipe, table = _persisted
    conn.db_type = "oracle"
    pipe.parallelism = 2
    columns = [_col("DAY_KEY", "NUMBER", False)]
    table.source_schema_snapshot = columns
    ddl_at = datetime(2026, 8, 1, tzinfo=timezone.utc)
    cache = SourceTableCache(
        connection_id=conn.id,
        schema_name="PUBLIC",
        table_name="ORDERS",
        columns=[{"name": "DAY_KEY", "data_type": "NUMBER(8,0)", "nullable": False}],
        last_ddl_at=ddl_at,
        source_object_id=42,
        source_object_status="VALID",
        oracle_partition_metadata_loaded=False,
    )
    db_session.add(cache)
    await db_session.commit()
    observed: list[bool] = []

    async def _tokens(_conn, _tables):  # noqa: ANN001
        return {
            ("PUBLIC", "ORDERS"): OracleObjectToken(42, ddl_at, "VALID")
        }

    async def _bulk(_conn, _tables, *, include_partition_keys):  # noqa: ANN001
        observed.append(include_partition_keys)
        return [([
            {
                **columns[0],
                "catalog_data_type": "NUMBER(8,0)",
                "is_partition_key": True,
            }
        ], None)]

    svc = BatchDriftService(db_session)
    monkeypatch.setattr(svc, "_fetch_oracle_ddl_tokens", _tokens)
    monkeypatch.setattr(svc, "_fetch_oracle_columns_bulk", _bulk)

    report = await svc.detect_for_pipeline(pipe, conn, [table])
    await db_session.commit()

    assert observed == [True]
    assert report.current_columns[table.id][0]["is_partition_key"] is True
    loaded = await db_session.scalar(
        select(SourceTableCache).where(SourceTableCache.id == cache.id)
    )
    await db_session.refresh(loaded)
    assert loaded.oracle_partition_metadata_loaded is True


# ─── First snapshot capture ─────────────────────────────────────────────


@pytest.mark.asyncio
async def test_first_run_captures_snapshot_no_drift(
    db_session: AsyncSession, _persisted, monkeypatch
) -> None:
    conn, pipe, t = _persisted
    cols = [_col("id", "bigint", False), _col("name", "varchar", True)]
    _patch_fetch(monkeypatch, cols)

    svc = BatchDriftService(db_session, AuditService(db_session))
    report = await svc.detect_for_pipeline(pipe, conn, [t])
    await db_session.commit()
    await db_session.refresh(t)

    assert report.decisions == []
    assert t.id in report.fresh_snapshots
    assert t.source_schema_snapshot == cols


# ─── Additive: auto-apply vs pause ──────────────────────────────────────


@pytest.mark.asyncio
async def test_additive_auto_apply_when_flag_on(
    db_session: AsyncSession, _persisted, monkeypatch
) -> None:
    conn, pipe, t = _persisted
    # Set auto_update_schema=True
    pipe.mapping_rules = {
        "schema": {"auto_update_schema": True, "on_breaking_change": "pause"}
    }
    t.source_schema_snapshot = [_col("id", "bigint", False)]
    t.field_mappings = [
        {"source": "id", "sink": "id", "transform": "NONE"}
    ]
    await db_session.commit()

    cols = [_col("id", "bigint", False), _col("email", "varchar", True)]
    _patch_fetch(monkeypatch, cols)

    svc = BatchDriftService(db_session, AuditService(db_session))
    report = await svc.detect_for_pipeline(pipe, conn, [t])
    await db_session.commit()
    await db_session.refresh(t)

    assert len(report.decisions) == 1
    assert report.decisions[0].resolution == "auto_applied"
    assert not report.has_breaking_blocked
    assert any(mapping["source"] == "email" for mapping in t.field_mappings)


@pytest.mark.asyncio
async def test_additive_pauses_when_flag_off(
    db_session: AsyncSession, _persisted, monkeypatch
) -> None:
    conn, pipe, t = _persisted
    t.source_schema_snapshot = [_col("id", "bigint", False)]
    await db_session.commit()

    cols = [_col("id", "bigint", False), _col("email", "varchar", True)]
    _patch_fetch(monkeypatch, cols)

    svc = BatchDriftService(db_session, AuditService(db_session))
    report = await svc.detect_for_pipeline(pipe, conn, [t])
    await db_session.commit()
    await db_session.refresh(pipe)
    await db_session.refresh(t)

    assert report.decisions[0].resolution == "blocked"
    assert report.has_breaking_blocked
    assert pipe.status == "active"
    assert "email" in report.blocked_tables[t.id]
    assert t.source_schema_snapshot == [_col("id", "bigint", False)]


# ─── Breaking: pause vs version ─────────────────────────────────────────


@pytest.mark.asyncio
async def test_breaking_pause_marks_blocked(
    db_session: AsyncSession, _persisted, monkeypatch
) -> None:
    conn, pipe, t = _persisted
    t.source_schema_snapshot = [
        _col("id", "bigint", False),
        _col("legacy", "text", True),
    ]
    await db_session.commit()

    cols = [_col("id", "bigint", False)]  # drop legacy
    _patch_fetch(monkeypatch, cols)

    svc = BatchDriftService(db_session, AuditService(db_session))
    report = await svc.detect_for_pipeline(pipe, conn, [t])
    await db_session.commit()
    await db_session.refresh(pipe)
    await db_session.refresh(t)

    assert report.has_breaking_blocked
    assert any(d.resolution == "blocked" for d in report.decisions)
    assert pipe.status == "active"
    assert t.id in report.blocked_tables
    # Snapshot KHÔNG được cập nhật khi blocked.
    assert any(c["name"] == "legacy" for c in t.source_schema_snapshot)


@pytest.mark.asyncio
async def test_breaking_version_bumps_sink_version(
    db_session: AsyncSession, _persisted, monkeypatch
) -> None:
    conn, pipe, t = _persisted
    pipe.mapping_rules = {
        "schema": {
            "auto_update_schema": False,
            "on_breaking_change": "version",
        }
    }
    t.source_schema_snapshot = [
        _col("id", "bigint", False),
        _col("legacy", "text", True),
    ]
    await db_session.commit()

    cols = [_col("id", "bigint", False)]
    _patch_fetch(monkeypatch, cols)

    svc = BatchDriftService(db_session, AuditService(db_session))
    report = await svc.detect_for_pipeline(pipe, conn, [t])
    await db_session.commit()
    await db_session.refresh(t)

    assert not report.has_breaking_blocked
    assert report.bumped_tables.get(t.id) == 2
    assert t.sink_version == 2
    # Snapshot cập nhật vì không blocked.
    assert all(c["name"] != "legacy" for c in t.source_schema_snapshot)


@pytest.mark.asyncio
async def test_breaking_version_is_blocked_for_incremental_table(
    db_session: AsyncSession, _persisted, monkeypatch
) -> None:
    conn, pipe, t = _persisted
    pipe.sync_mode = "incremental"
    t.sync_mode = "incremental"
    pipe.mapping_rules = {
        "schema": {
            "auto_update_schema": True,
            "on_breaking_change": "version",
        }
    }
    original = [
        _col("id", "bigint", False),
        _col("legacy", "text", True),
    ]
    t.source_schema_snapshot = original
    await db_session.commit()

    _patch_fetch(monkeypatch, [_col("id", "bigint", False)])
    svc = BatchDriftService(db_session, AuditService(db_session))
    report = await svc.detect_for_pipeline(pipe, conn, [t])
    await db_session.commit()
    await db_session.refresh(pipe)
    await db_session.refresh(t)

    assert report.has_breaking_blocked
    assert report.decisions[0].resolution == "blocked"
    assert report.bumped_tables == {}
    assert t.sink_version == 1
    assert t.source_schema_snapshot == original
    assert pipe.status == "active"
    assert t.id in report.blocked_tables


@pytest.mark.asyncio
async def test_multiple_breaking_same_table_bumps_version_once(
    db_session: AsyncSession, _persisted, monkeypatch
) -> None:
    conn, pipe, t = _persisted
    pipe.mapping_rules = {
        "schema": {
            "auto_update_schema": False,
            "on_breaking_change": "version",
        }
    }
    t.source_schema_snapshot = [
        _col("id", "bigint", False),
        _col("a", "text", True),
        _col("b", "text", True),
    ]
    await db_session.commit()

    cols = [_col("id", "bigint", False)]  # drop a + b
    _patch_fetch(monkeypatch, cols)

    svc = BatchDriftService(db_session, AuditService(db_session))
    report = await svc.detect_for_pipeline(pipe, conn, [t])
    await db_session.commit()
    await db_session.refresh(t)

    # 2 breaking decisions nhưng version chỉ bump 1.
    breaking = [d for d in report.decisions if d.change.severity == "breaking"]
    assert len(breaking) == 2
    assert t.sink_version == 2


# ─── Persistence ────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_drift_rows_persisted(
    db_session: AsyncSession, _persisted, monkeypatch
) -> None:
    conn, pipe, t = _persisted
    t.source_schema_snapshot = [_col("id", "bigint", False)]
    await db_session.commit()

    cols = [_col("id", "bigint", False), _col("email", "varchar", True)]
    _patch_fetch(monkeypatch, cols)

    svc = BatchDriftService(db_session, AuditService(db_session))
    await svc.detect_for_pipeline(pipe, conn, [t])
    await db_session.commit()

    rows = (
        await db_session.execute(
            select(BatchSchemaDrift).where(BatchSchemaDrift.pipeline_id == pipe.id)
        )
    ).scalars().all()
    assert len(rows) == 1
    assert rows[0].column_name == "email"
    assert rows[0].change_type == "add_column"
    assert rows[0].resolution == "blocked"

    # Cleanup
    await db_session.execute(text("DELETE FROM batch_schema_drifts"))
    await db_session.execute(text("DELETE FROM pipeline_tables"))
    await db_session.execute(text("DELETE FROM pipelines"))
    await db_session.execute(text("DELETE FROM connections"))
    await db_session.commit()


# ─── Operator review / resolution ─────────────────────────────────────


@pytest.mark.asyncio
async def test_recheck_resumes_when_source_schema_was_reverted(
    db_session: AsyncSession, _persisted, monkeypatch
) -> None:
    conn, pipe, table = _persisted
    original = [_col("id", "bigint", False)]
    table.source_schema_snapshot = original
    await db_session.commit()

    _patch_fetch(
        monkeypatch,
        [*original, _col("unexpected", "varchar", True)],
    )
    svc = BatchDriftService(db_session)
    blocked = await svc.detect_for_pipeline(pipe, conn, [table])
    assert blocked.has_breaking_blocked
    assert table.id in blocked.blocked_tables

    _patch_fetch(monkeypatch, original)
    review = await svc.recheck_pending(pipe, conn, [table])
    await db_session.flush()

    assert not review.has_pending
    assert pipe.status == "active"
    rows = await svc._pending_rows(pipe.id)
    assert rows == []


@pytest.mark.asyncio
async def test_accept_add_column_updates_snapshot_without_deleting_sink_history(
    db_session: AsyncSession, _persisted, monkeypatch
) -> None:
    conn, pipe, table = _persisted
    original = [_col("id", "bigint", False)]
    current = [*original, _col("email", "varchar", True)]
    table.source_schema_snapshot = original
    await db_session.commit()

    _patch_fetch(monkeypatch, current)
    svc = BatchDriftService(db_session)
    await svc.detect_for_pipeline(pipe, conn, [table])
    review = await svc.inspect_pending(pipe, conn, [table])
    assert review.can_accept
    assert review.fingerprint

    accepted = await svc.accept_pending(
        pipe,
        conn,
        [table],
        expected_fingerprint=review.fingerprint,
    )
    await db_session.flush()

    assert not accepted.has_pending
    assert pipe.status == "active"
    assert table.sink_version == 1
    assert table.source_schema_snapshot == current
    resolved = (
        await db_session.execute(
            select(BatchSchemaDrift).where(
                BatchSchemaDrift.pipeline_id == pipe.id,
                BatchSchemaDrift.column_name == "email",
            )
        )
    ).scalars().all()
    assert resolved
    assert all(row.status == "resolved" for row in resolved)
    assert all(row.resolution == "accepted" for row in resolved)


@pytest.mark.asyncio
async def test_accept_full_load_type_change_versions_target_once(
    db_session: AsyncSession, _persisted, monkeypatch
) -> None:
    conn, pipe, table = _persisted
    table.source_schema_snapshot = [_col("amount", "integer", True)]
    current = [_col("amount", "text", True)]
    await db_session.commit()

    _patch_fetch(monkeypatch, current)
    svc = BatchDriftService(db_session)
    await svc.detect_for_pipeline(pipe, conn, [table])
    review = await svc.inspect_pending(pipe, conn, [table])

    assert review.can_accept
    assert review.versioned_targets == ["orders_v2"]
    accepted = await svc.accept_pending(
        pipe,
        conn,
        [table],
        expected_fingerprint=review.fingerprint or "",
    )

    assert not accepted.has_pending
    assert table.sink_version == 2
    assert table.source_schema_snapshot == current


@pytest.mark.asyncio
async def test_accept_full_load_drop_column_also_builds_isolated_revision(
    db_session: AsyncSession, _persisted, monkeypatch
) -> None:
    conn, pipe, table = _persisted
    table.source_schema_snapshot = [
        _col("id", "bigint", False),
        _col("legacy", "text", True),
    ]
    current = [_col("id", "bigint", False)]
    await db_session.commit()

    _patch_fetch(monkeypatch, current)
    svc = BatchDriftService(db_session)
    await svc.detect_for_pipeline(pipe, conn, [table])
    review = await svc.inspect_pending(pipe, conn, [table])

    assert review.can_accept
    assert review.versioned_targets == ["orders_v2"]
    assert review.rebuild_table_ids == [table.id]
    await svc.accept_pending(
        pipe, conn, [table], expected_fingerprint=review.fingerprint or ""
    )
    assert table.sink_version == 2


@pytest.mark.asyncio
async def test_incremental_drop_keeps_history_without_full_rebuild(
    db_session: AsyncSession, _persisted, monkeypatch
) -> None:
    conn, pipe, table = _persisted
    pipe.sync_mode = "incremental"
    table.sync_mode = "incremental"
    table.watermark_column = "id"
    table.source_schema_snapshot = [
        _col("id", "bigint", False),
        _col("legacy", "text", True),
    ]
    current = [_col("id", "bigint", False)]
    await db_session.commit()

    _patch_fetch(monkeypatch, current)
    svc = BatchDriftService(db_session)
    await svc.detect_for_pipeline(pipe, conn, [table])
    review = await svc.inspect_pending(pipe, conn, [table])

    assert review.can_accept
    assert review.versioned_targets == []
    assert review.rebuild_table_ids == []
    await svc.accept_pending(
        pipe, conn, [table], expected_fingerprint=review.fingerprint or ""
    )
    assert table.sink_version == 1


@pytest.mark.asyncio
async def test_incremental_not_null_tightening_is_fail_closed(
    db_session: AsyncSession, _persisted, monkeypatch
) -> None:
    conn, pipe, table = _persisted
    pipe.sync_mode = "incremental"
    table.sync_mode = "incremental"
    table.watermark_column = "id"
    table.source_schema_snapshot = [
        _col("id", "bigint", False), _col("note", "text", True)
    ]
    current = [_col("id", "bigint", False), _col("note", "text", False)]
    await db_session.commit()

    _patch_fetch(monkeypatch, current)
    svc = BatchDriftService(db_session)
    await svc.detect_for_pipeline(pipe, conn, [table])
    review = await svc.inspect_pending(pipe, conn, [table])

    assert not review.can_accept
    assert any("NOT NULL" in blocker for blocker in review.blockers)
    assert table.sink_version == 1


@pytest.mark.asyncio
async def test_incremental_type_change_requires_explicit_rebuild(
    db_session: AsyncSession, _persisted, monkeypatch
) -> None:
    conn, pipe, table = _persisted
    pipe.sync_mode = "incremental"
    table.sync_mode = "incremental"
    table.watermark_column = "id"
    table.source_schema_snapshot = [
        _col("id", "bigint", False),
        _col("amount", "integer", True),
    ]
    current = [
        _col("id", "bigint", False),
        _col("amount", "text", True),
    ]
    await db_session.commit()

    _patch_fetch(monkeypatch, current)
    svc = BatchDriftService(db_session)
    await svc.detect_for_pipeline(pipe, conn, [table])
    review = await svc.inspect_pending(pipe, conn, [table])

    assert review.has_pending
    assert not review.can_accept
    assert any("nạp bù" in blocker for blocker in review.blockers)
    assert table.sink_version == 1


@pytest.mark.asyncio
async def test_accept_rejects_schema_changed_after_review(
    db_session: AsyncSession, _persisted, monkeypatch
) -> None:
    conn, pipe, table = _persisted
    original = [_col("id", "bigint", False)]
    first = [*original, _col("email", "varchar", True)]
    table.source_schema_snapshot = original
    await db_session.commit()

    _patch_fetch(monkeypatch, first)
    svc = BatchDriftService(db_session)
    await svc.detect_for_pipeline(pipe, conn, [table])
    review = await svc.inspect_pending(pipe, conn, [table])
    assert review.fingerprint

    _patch_fetch(monkeypatch, [*first, _col("phone", "varchar", True)])
    with pytest.raises(ValidationException, match="thay đổi sau"):
        await svc.accept_pending(
            pipe,
            conn,
            [table],
            expected_fingerprint=review.fingerprint,
        )


@pytest.mark.asyncio
async def test_oracle_review_reuses_bounded_bulk_guard(
    db_session: AsyncSession, _persisted, monkeypatch
) -> None:
    """Review must not fan out into one Oracle metadata connection per table."""
    conn, pipe, table = _persisted
    conn.db_type = "oracle"
    original = [_col("ID", "NUMBER", False)]
    current = [*original, _col("EMAIL", "VARCHAR2", True)]
    table.source_schema_snapshot = original
    db_session.add(
        BatchSchemaDrift(
            pipeline_id=pipe.id,
            source_schema=table.source_schema,
            source_table=table.source_table,
            sink_table=table.sink_table,
            change_type="add_column",
            column_name="EMAIL",
            to_type="VARCHAR2",
            severity="additive",
            resolution="blocked",
            status="detected",
        )
    )
    await db_session.commit()

    svc = BatchDriftService(db_session)
    calls = 0

    async def _bulk(_pipe, _conn, received_tables):  # noqa: ANN001
        nonlocal calls
        calls += 1
        assert received_tables == [table]
        return [(current, None)], {}, {}, {table.id}

    async def _must_not_fan_out(*_args, **_kwargs):
        raise AssertionError("Oracle review must use _prepare_oracle_fetch")

    monkeypatch.setattr(svc, "_prepare_oracle_fetch", _bulk)
    monkeypatch.setattr(svc, "_fetch_current_columns", _must_not_fan_out)

    review = await svc.inspect_pending(pipe, conn, [table])

    assert calls == 1
    assert review.has_pending
    assert review.changes[0].column_name == "EMAIL"


@pytest.mark.asyncio
async def test_stale_invalid_view_that_still_parses_is_not_blocked(
    db_session: AsyncSession, _persisted, monkeypatch
) -> None:
    """Oracle flags a view INVALID on any dependency DDL; it heals on first use."""
    conn, pipe, table = _persisted
    conn.db_type = "oracle"
    pipe.parallelism = 1
    columns = [_col("DAY_KEY", "NUMBER", False)]
    table.source_schema_snapshot = columns
    ddl_at = datetime(2026, 8, 1, tzinfo=timezone.utc)

    async def _tokens(_conn, _tables):  # noqa: ANN001
        return {
            ("PUBLIC", "ORDERS"): OracleObjectToken(
                42, ddl_at, "INVALID", probe_error=None
            )
        }

    async def _bulk(_conn, _tables, *, include_partition_keys):  # noqa: ANN001
        return [([{**columns[0], "catalog_data_type": "NUMBER(8,0)"}], None)]

    svc = BatchDriftService(db_session)
    monkeypatch.setattr(svc, "_fetch_oracle_ddl_tokens", _tokens)
    monkeypatch.setattr(svc, "_fetch_oracle_columns_bulk", _bulk)

    report = await svc.detect_for_pipeline(pipe, conn, [table])

    assert report.decisions == []


@pytest.mark.asyncio
async def test_unreadable_view_blocks_before_the_sink_is_touched(
    db_session: AsyncSession, _persisted, monkeypatch
) -> None:
    """A view that cannot revalidate raises the same error the load would."""
    conn, pipe, table = _persisted
    conn.db_type = "oracle"
    pipe.parallelism = 1
    table.source_schema_snapshot = [_col("DAY_KEY", "NUMBER", False)]
    ddl_at = datetime(2026, 8, 1, tzinfo=timezone.utc)

    async def _tokens(_conn, _tables):  # noqa: ANN001
        return {
            ("PUBLIC", "ORDERS"): OracleObjectToken(
                42, ddl_at, "INVALID",
                probe_error="ORA-04045 | ORA-16000: open for read-only access",
            )
        }

    svc = BatchDriftService(db_session)
    monkeypatch.setattr(svc, "_fetch_oracle_ddl_tokens", _tokens)

    with pytest.raises(ValidationException) as excinfo:
        await svc.detect_for_pipeline(pipe, conn, [table])

    assert "ORA-16000" in str(excinfo.value.detail["unreadable"])
    # The run stores only the message: it must name the object and the error,
    # or the operator cannot tell the DBA which view to fix (24/09).
    assert "PUBLIC.ORDERS (INVALID)" in excinfo.value.message
    assert "ORA-16000" in excinfo.value.message


@pytest.mark.asyncio
async def test_many_unreadable_objects_are_summarised_within_the_run_limit(
    db_session: AsyncSession, _persisted, monkeypatch
) -> None:
    """The dispatch keeps 1000 characters of the message; the names come first."""
    conn, pipe, _table = _persisted
    conn.db_type = "oracle"
    pipe.parallelism = 1
    tables = [
        types.SimpleNamespace(source_schema="PUBLIC", source_table=f"V_{i}")
        for i in range(8)
    ]
    ddl_at = datetime(2026, 8, 1, tzinfo=timezone.utc)
    long_error = "ORA-04045: errors during recompilation | " + "x" * 400

    async def _tokens(_conn, _tables):  # noqa: ANN001
        return {
            ("PUBLIC", f"V_{i}"): OracleObjectToken(
                50 + i, ddl_at, "INVALID", probe_error=long_error
            )
            for i in range(8)
        }

    svc = BatchDriftService(db_session)
    monkeypatch.setattr(svc, "_fetch_oracle_ddl_tokens", _tokens)
    monkeypatch.setattr(svc, "_load_oracle_cache", lambda *_a: asyncio.sleep(0, {}))

    with pytest.raises(ValidationException) as excinfo:
        await svc._prepare_oracle_fetch(pipe, conn, tables)

    message = excinfo.value.message
    assert len(message) <= 1000
    assert message.count("ORA-04045") == 5
    assert "PUBLIC.V_0 (INVALID)" in message
    assert "PUBLIC.V_5" not in message
    assert "và 3 đối tượng khác" in message


@pytest.mark.asyncio
async def test_a_missing_object_is_named_too(
    db_session: AsyncSession, _persisted, monkeypatch
) -> None:
    conn, pipe, _table = _persisted
    conn.db_type = "oracle"
    tables = [types.SimpleNamespace(source_schema="PUBLIC", source_table="GONE")]

    svc = BatchDriftService(db_session)
    monkeypatch.setattr(svc, "_fetch_oracle_ddl_tokens", lambda *_a: asyncio.sleep(0, {}))
    monkeypatch.setattr(svc, "_load_oracle_cache", lambda *_a: asyncio.sleep(0, {}))

    with pytest.raises(ValidationException) as excinfo:
        await svc._prepare_oracle_fetch(pipe, conn, tables)

    assert "không thấy PUBLIC.GONE" in excinfo.value.message


# ─── 03/11: hidden DDL, per-table hold, full-load auto-apply ─────────────


@pytest.mark.asyncio
async def test_oracle_token_matching_a_crawled_cache_still_finds_the_change(
    db_session: AsyncSession, _persisted, monkeypatch
) -> None:
    """The nightly crawl wrote the new DDL token and columns into the cache
    before the run (CSDH TBL_HT003_DETAIL, 02/11): the token matched, the run
    compared the old snapshot with itself and found nothing."""
    conn, pipe, table = _persisted
    conn.db_type = "oracle"
    pipe.parallelism = 1
    table.source_schema_snapshot = [_col("ID_TTS", "NUMBER", False)]
    ddl_at = datetime(2026, 11, 2, 11, 35, tzinfo=timezone.utc)
    db_session.add(SourceTableCache(
        connection_id=conn.id, schema_name="PUBLIC", table_name="ORDERS",
        columns=[
            {"name": "ID_TTS", "data_type": "NVARCHAR2(2700)", "nullable": False},
            {"name": "TRANGTHAIXULY_NAME", "data_type": "NVARCHAR2(2700)", "nullable": True},
        ],
        last_ddl_at=ddl_at, source_object_id=42, source_object_status="VALID",
        oracle_partition_metadata_loaded=False,
    ))
    await db_session.commit()

    async def _tokens(_conn, _tables):  # noqa: ANN001
        return {("PUBLIC", "ORDERS"): OracleObjectToken(42, ddl_at, "VALID")}

    live = [
        {"name": "ID_TTS", "data_type": "NVARCHAR2", "is_nullable": False,
         "catalog_data_type": "NVARCHAR2(2700)"},
        {"name": "TRANGTHAIXULY_NAME", "data_type": "NVARCHAR2", "is_nullable": True,
         "catalog_data_type": "NVARCHAR2(2700)"},
    ]
    read: list[str] = []

    async def _bulk(_conn, tables, *, include_partition_keys):  # noqa: ANN001
        read.extend(t.source_table for t in tables)
        return [(live, None)]

    svc = BatchDriftService(db_session)
    monkeypatch.setattr(svc, "_fetch_oracle_ddl_tokens", _tokens)
    monkeypatch.setattr(svc, "_fetch_oracle_columns_bulk", _bulk)

    report = await svc.detect_for_pipeline(pipe, conn, [table])

    assert read == ["orders"]
    assert {d.change.change_type for d in report.decisions} == {"type_change", "add_column"}


@pytest.mark.asyncio
async def test_a_full_load_follows_a_breaking_change_on_its_own(
    db_session: AsyncSession, _persisted, monkeypatch
) -> None:
    conn, pipe, t = _persisted
    pipe.mapping_rules = {"schema": {"auto_update_schema": True, "on_breaking_change": "pause"}}
    t.source_schema_snapshot = [_col("id", "bigint", False), _col("code", "bigint", True)]
    await db_session.commit()
    _patch_fetch(monkeypatch, [_col("id", "bigint", False), _col("code", "varchar", True)])

    report = await BatchDriftService(db_session, AuditService(db_session)).detect_for_pipeline(
        pipe, conn, [t]
    )

    assert [d.resolution for d in report.decisions] == ["auto_applied"]
    assert not report.has_breaking_blocked and report.blocked_tables == {}
    assert t.sink_version == 1
    assert t.source_schema_snapshot[1]["data_type"] == "varchar"


@pytest.mark.asyncio
async def test_a_held_change_is_recorded_and_announced_once(
    db_session: AsyncSession, _persisted, monkeypatch
) -> None:
    conn, pipe, t = _persisted
    t.sync_mode = "incremental"
    t.source_schema_snapshot = [_col("id", "bigint", False), _col("legacy", "text", True)]
    await db_session.commit()
    _patch_fetch(monkeypatch, [_col("id", "bigint", False)])
    sent: list = []

    async def _notify(_self, _pipe, blocked):  # noqa: ANN001
        sent.append(len(blocked))

    monkeypatch.setattr(BatchDriftService, "_emit_blocked_notification", _notify)
    svc = BatchDriftService(db_session, AuditService(db_session))

    first = await svc.detect_for_pipeline(pipe, conn, [t])
    await db_session.commit()
    again = await svc.detect_for_pipeline(pipe, conn, [t])
    await db_session.commit()

    assert t.id in first.blocked_tables and t.id in again.blocked_tables
    rows = (await db_session.execute(
        select(BatchSchemaDrift).where(BatchSchemaDrift.pipeline_id == pipe.id)
    )).scalars().all()
    assert len(rows) == 1 and sent == [1]
    assert pipe.status == "active"
