"""New source columns are added by default; the owner is told (15/10).

The wizard no longer offers "pause on new column". A pipeline saved without a
policy must behave like one made in the wizard, and every column added on its
own is announced once — with the backfill hint for incremental tables.
"""
from __future__ import annotations

import uuid
from typing import Any

import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import encrypt_password
from app.models.connection import Connection
from app.models.pipeline import Pipeline
from app.models.pipeline_table import PipelineTable
from app.modules.audit.service import AuditService
from app.modules.notifications import emit as emit_mod
from app.services import batch_drift_service as drift_mod
from app.services.batch_drift_service import BatchDriftService
from app.services.batch_schema_policy import read_schema_policy


def _col(name: str, dtype: str, nullable: bool = True) -> dict[str, Any]:
    return {"name": name, "data_type": dtype, "is_nullable": nullable}


@pytest.mark.parametrize(
    ("rules", "expected"),
    [
        (None, (True, "pause")),
        ({}, (True, "pause")),
        ({"schema": None}, (True, "pause")),
        ({"schema": {"on_breaking_change": "pause"}}, (True, "pause")),
        ({"schema": {"auto_update_schema": False}}, (False, "pause")),
        ({"schema": {"auto_update_schema": True, "on_breaking_change": "version"}}, (True, "version")),
        ({"schema": {"on_breaking_change": "drop_everything"}}, (True, "pause")),
        ("not-a-dict", (True, "pause")),
    ],
)
def test_policy_defaults_to_adding_new_columns(rules, expected) -> None:
    assert read_schema_policy(rules) == expected


@pytest_asyncio.fixture
async def _unset_policy(db_session: AsyncSession):
    """A pipeline saved without any schema policy, like the API-made ones."""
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
        mapping_rules=None,
    )
    db_session.add(pipe)
    await db_session.flush()
    tables = [
        PipelineTable(
            pipeline_id=pipe.id,
            source_schema="public",
            source_table=name,
            sink_table=name,
            field_mappings=[{"source": "id", "sink": "id", "transform": "NONE"}],
            ordinal=ordinal,
            sink_version=1,
            sync_mode=mode,
            source_schema_snapshot=[_col("id", "bigint", False)],
        )
        for ordinal, (name, mode) in enumerate(
            [("orders", "incremental"), ("customers", "full_load")]
        )
    ]
    db_session.add_all(tables)
    await db_session.commit()
    await db_session.refresh(pipe)
    for table in tables:
        await db_session.refresh(table)
    return conn, pipe, tables


@pytest.fixture
def _sent(monkeypatch) -> list[Any]:
    sent: list[Any] = []

    async def _capture(_db, event):  # noqa: ANN001
        sent.append(event)

    monkeypatch.setattr(emit_mod, "emit_event", _capture)
    return sent


def _source_has(monkeypatch, by_table: dict[str, list[dict[str, Any]]]) -> None:
    async def _fake(_conn, _schema, table):  # noqa: ANN001
        return by_table[table]

    monkeypatch.setattr(drift_mod, "_fetch_source_columns", _fake)


@pytest.mark.asyncio
async def test_unset_policy_adds_the_column_and_announces_it(
    db_session: AsyncSession, _unset_policy, _sent, monkeypatch
) -> None:
    conn, pipe, tables = _unset_policy
    grown = [_col("id", "bigint", False), _col("email", "varchar", True)]
    _source_has(monkeypatch, {"orders": grown, "customers": grown})

    report = await BatchDriftService(
        db_session, AuditService(db_session)
    ).detect_for_pipeline(pipe, conn, tables)
    await db_session.commit()
    await db_session.refresh(pipe)

    assert [d.resolution for d in report.decisions] == ["auto_applied"] * 2
    assert not report.has_breaking_blocked
    assert pipe.status == "active"

    assert len(_sent) == 1
    event = _sent[0]
    assert event.event_type == "SCHEMA_CHANGE"
    assert event.severity == "info"
    assert "orders.email" in event.body and "customers.email" in event.body
    # Only the incremental table needs a reload for its older rows.
    assert "Nạp lại dữ liệu" in event.body
    assert event.event_metadata["incremental_tables"] == ["orders"]
    assert event.action_url == f"/pipelines/{pipe.id}?tab=operations"


@pytest.mark.asyncio
async def test_full_load_only_gets_no_backfill_hint(
    db_session: AsyncSession, _unset_policy, _sent, monkeypatch
) -> None:
    conn, pipe, tables = _unset_policy
    grown = [_col("id", "bigint", False), _col("email", "varchar", True)]
    _source_has(monkeypatch, {"customers": grown})

    await BatchDriftService(
        db_session, AuditService(db_session)
    ).detect_for_pipeline(pipe, conn, [tables[1]])

    assert len(_sent) == 1
    assert "Nạp lại dữ liệu" not in _sent[0].body
    assert _sent[0].action_url == f"/pipelines/{pipe.id}"


@pytest.mark.asyncio
async def test_a_held_table_does_not_hold_back_the_others(
    db_session: AsyncSession, _unset_policy, _sent, monkeypatch
) -> None:
    conn, pipe, tables = _unset_policy
    _source_has(
        monkeypatch,
        {
            # customers gains a column, orders changes a type → only orders waits
            "customers": [_col("id", "bigint", False), _col("email", "varchar")],
            "orders": [_col("id", "varchar", False)],
        },
    )

    report = await BatchDriftService(
        db_session, AuditService(db_session)
    ).detect_for_pipeline(pipe, conn, tables)

    assert report.has_breaking_blocked
    held = {t.source_table for t in tables if t.id in report.blocked_tables}
    assert held == {"orders"}
    # customers' snapshot moved on, so its "added" notice is sent once and not repeated.
    assert sorted(e.event_metadata["kind"] for e in _sent) == [
        "batch_schema_columns_added", "batch_schema_drift_blocked",
    ]


@pytest.mark.asyncio
async def test_nullable_relax_alone_sends_nothing(
    db_session: AsyncSession, _unset_policy, _sent, monkeypatch
) -> None:
    conn, pipe, tables = _unset_policy
    tables[1].source_schema_snapshot = [
        _col("id", "bigint", False),
        _col("name", "varchar", False),
    ]
    await db_session.commit()
    _source_has(
        monkeypatch,
        {"customers": [_col("id", "bigint", False), _col("name", "varchar", True)]},
    )

    report = await BatchDriftService(
        db_session, AuditService(db_session)
    ).detect_for_pipeline(pipe, conn, [tables[1]])

    assert [d.resolution for d in report.decisions] == ["auto_applied"]
    assert _sent == []
