"""T1.6 — UNDROP table restore via PyIceberg register_table().

Smoke tests around `time_travel_service.undrop_table()`. Hits the catalog
through a monkey-patched `get_iceberg_catalog` so the test doesn't need a
live MinIO/Iceberg cluster — we only care that:

1. `register_table` is called with (namespace, table_name) + metadata_location
2. row.restored_at / restored_by set only AFTER register succeeds
3. Missing metadata_location raises before touching the catalog
4. register_table failure leaves the row un-restored (no partial state)
"""
from __future__ import annotations

import uuid

import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.iceberg_dropped import IcebergDroppedTable
from app.services import time_travel_service


class _RecordingCatalog:
    """Captures register_table calls; can be configured to fail."""

    def __init__(self, raise_on_register: bool = False) -> None:
        self.calls: list[dict] = []
        self.raise_on_register = raise_on_register

    def register_table(self, *, identifier, metadata_location):  # noqa: D401
        if self.raise_on_register:
            raise FileNotFoundError("metadata file missing")
        self.calls.append({"identifier": identifier, "metadata_location": metadata_location})
        return object()  # PyIceberg returns a Table


@pytest_asyncio.fixture
async def _drop_row(db_session: AsyncSession) -> IcebergDroppedTable:
    row = IcebergDroppedTable(
        namespace="bronze",
        table_name="customers",
        fqn="bronze.customers",
        snapshot_id=42,
        metadata_location="s3://lakehouse/bronze/customers/metadata/v3.metadata.json",
        schema_snapshot={"columns": [{"name": "id", "type": "long"}]},
        dropped_by=None,
    )
    db_session.add(row)
    await db_session.commit()
    return row


@pytest.mark.asyncio
async def test_undrop_calls_register_table_then_marks_restored(
    db_session: AsyncSession, _drop_row, admin_user, monkeypatch
):
    fake = _RecordingCatalog()
    monkeypatch.setattr(
        "app.integrations.iceberg_client.get_iceberg_catalog",
        lambda: fake,
    )

    out = await time_travel_service.undrop_table(
        db_session, drop_id=_drop_row.id, restored_by=admin_user.id
    )
    await db_session.commit()

    assert len(fake.calls) == 1
    assert fake.calls[0]["identifier"] == ("bronze", "customers")
    assert fake.calls[0]["metadata_location"] == _drop_row.metadata_location
    assert out.restored_at is not None
    assert out.restored_by == admin_user.id


@pytest.mark.asyncio
async def test_undrop_fails_when_metadata_location_missing(
    db_session: AsyncSession, monkeypatch
):
    fake = _RecordingCatalog()
    monkeypatch.setattr(
        "app.integrations.iceberg_client.get_iceberg_catalog",
        lambda: fake,
    )
    row = IcebergDroppedTable(
        namespace="bronze",
        table_name="orphan",
        fqn="bronze.orphan",
        snapshot_id=None,
        metadata_location=None,
        schema_snapshot=None,
        dropped_by=None,
    )
    db_session.add(row)
    await db_session.commit()

    with pytest.raises(time_travel_service.UndropException):
        await time_travel_service.undrop_table(
            db_session, drop_id=row.id, restored_by=uuid.uuid4()
        )
    assert fake.calls == []


@pytest.mark.asyncio
async def test_undrop_leaves_row_unchanged_when_register_fails(
    db_session: AsyncSession, _drop_row, admin_user, monkeypatch
):
    fake = _RecordingCatalog(raise_on_register=True)
    monkeypatch.setattr(
        "app.integrations.iceberg_client.get_iceberg_catalog",
        lambda: fake,
    )

    drop_id = _drop_row.id
    with pytest.raises(time_travel_service.UndropException):
        await time_travel_service.undrop_table(
            db_session, drop_id=drop_id, restored_by=admin_user.id
        )
    # Service raises BEFORE mutating the row, so no rollback needed — just
    # re-fetch and assert the original (un-restored) state is intact.
    await db_session.refresh(_drop_row)
    assert _drop_row.restored_at is None
    assert _drop_row.restored_by is None
