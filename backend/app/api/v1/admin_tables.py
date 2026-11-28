"""Admin endpoints for Iceberg dropped-table trash + UNDROP.

T1.6 (2026-05-16). Snowflake-parity:
- GET    /admin/dropped-tables           → list active trash rows (admin only)
- POST   /admin/dropped-tables/{id}/restore → UNDROP, marks restored_at

Public API surface intentionally minimal. The drop-recording side
(`record_table_drop`) is invoked by future internal DROP TABLE handlers, not
directly via REST — so no POST endpoint to create rows from outside.
"""
from __future__ import annotations

import uuid
from datetime import datetime
from typing import Optional

import structlog
from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.permissions import require_roles
from app.models.user import User
from app.services import time_travel_service

logger = structlog.get_logger(__name__)

router = APIRouter(prefix="/admin/dropped-tables", tags=["admin", "time-travel"])


# ─── Response schemas ──────────────────────────────────────────────────────


class DroppedTableOut(BaseModel):
    id: uuid.UUID
    namespace: str
    table_name: str
    fqn: str
    snapshot_id: Optional[int]
    dropped_at: datetime
    dropped_by: Optional[uuid.UUID]
    restored_at: Optional[datetime]
    restored_by: Optional[uuid.UUID]

    class Config:
        from_attributes = True


# ─── Endpoints ─────────────────────────────────────────────────────────────


@router.get("", response_model=list[DroppedTableOut])
async def list_dropped(
    include_restored: bool = False,
    limit: int = 100,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin")),
) -> list[DroppedTableOut]:
    """List dropped tables, newest first. Defaults to active (un-restored) only."""
    rows = await time_travel_service.list_dropped_tables(
        db, include_restored=include_restored, limit=min(limit, 500)
    )
    return [DroppedTableOut.model_validate(r) for r in rows]


@router.post("/{drop_id}/restore", response_model=DroppedTableOut)
async def restore_dropped(
    drop_id: uuid.UUID,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(require_roles("admin")),
) -> DroppedTableOut:
    """UNDROP — restore a previously dropped table within the retention window.

    Calls PyIceberg `catalog.register_table()` to reattach the metadata.json,
    then marks the trash row as restored. Fails with 400 if the metadata file
    is missing on MinIO (retention sweep already ran).
    """
    try:
        row = await time_travel_service.undrop_table(
            db, drop_id=drop_id, restored_by=user.id
        )
        await db.commit()
    except time_travel_service.UndropException as exc:
        await db.rollback()
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    logger.info("undrop_endpoint", fqn=row.fqn, by=str(user.id))
    return DroppedTableOut.model_validate(row)
