"""T1.1 — Query Profile REST endpoints.

GET  /api/v1/queries/{query_id}/profile — fetch existing profile (admin/de).
POST /api/v1/queries/profile/capture     — capture profile for an arbitrary SQL
                                            (does NOT join query_history; for
                                            ad-hoc analysis). admin/de only.

The "capture-on-execute" automatic flow is not wired here — that requires a
follow-up touch to query_service.execute that opt-in stores a profile when
`payload.capture_profile=True`. We deliberately keep capture explicit so users
don't pay the EXPLAIN ANALYZE cost on every query.
"""
from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any, Optional

import structlog
from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.permissions import require_roles
from app.models.user import User
from app.services import query_profile_service

logger = structlog.get_logger(__name__)

router = APIRouter(prefix="/queries", tags=["queries", "profile"])


# ─── Schemas ──────────────────────────────────────────────────────────────


class ProfileOut(BaseModel):
    query_id: uuid.UUID
    plan_text: Optional[str]
    profile_json: Optional[dict[str, Any]]
    bytes_scanned: Optional[int]
    rows_in: Optional[int]
    rows_out: Optional[int]
    created_at: datetime

    class Config:
        from_attributes = True


class CaptureProfileRequest(BaseModel):
    sql: str


# ─── Endpoints ────────────────────────────────────────────────────────────


@router.get("/{query_id}/profile", response_model=ProfileOut)
async def get_profile(
    query_id: uuid.UUID,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
) -> ProfileOut:
    row = await query_profile_service.get_profile(db, query_id)
    if row is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="No profile captured for this query",
        )
    return ProfileOut.model_validate(row)


@router.post("/profile/capture", response_model=ProfileOut)
async def capture_profile(
    payload: CaptureProfileRequest,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(require_roles("admin", "de")),
) -> ProfileOut:
    """Run EXPLAIN ANALYZE on the given SQL and persist + return the profile.

    [M11 P0-A deep re-audit 2026-05-19] EXPLAIN ANALYZE *executes* the query
    on StarRocks, so the same gates that protect /queries/execute must apply:
      1. `sql_validator.validate_for_role` — block multi-statement + non-SELECT
      2. `enforce_outer_limit` — hard cap so a hostile inner LIMIT can't OOM
      3. Emit `QUERY_EXECUTE` audit event linked to the QueryHistory row
    The role gate (admin/de) above is preserved so non-privileged users
    can't even reach this code path.
    """
    from app.core.config import settings
    from app.models.query import QueryHistory
    from app.modules.audit.schemas import CreateAuditLog
    from app.modules.audit.service import AuditService
    from app.services import sql_validator
    from app.services.lake_identifier_case import resolve_identifier_case
    from app.services.lake_sql_refs import expand_short_iceberg_refs
    from app.services.query_executor import extract_tables
    from app.services.time_travel_service import rewrite_time_travel

    roles = list(user.roles or [])

    # Same rewrites as /query/execute, in the same order: identifier case →
    # short iceberg refs → time-travel → validator. Without them `raw.x` is
    # not expanded to `iceberg_catalog.raw.x` and StarRocks answers
    # "Unknown database 'raw'".
    rewritten = await resolve_identifier_case(payload.sql)
    rewritten = expand_short_iceberg_refs(rewritten)
    rewritten = rewrite_time_travel(rewritten)

    # Gate 1: role-aware validator (multi-statement / DDL block).
    sql_validator.validate_for_role(rewritten, roles)

    # Gate 2: outer-LIMIT hard cap (same defence-in-depth as execute).
    rewritten = sql_validator.enforce_outer_limit(
        rewritten, settings.QUERY_MAX_ROWS_RETURNED,
    )

    try:
        raw_text, parsed = await query_profile_service.capture_profile(rewritten)
    except query_profile_service.ProfileCaptureError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc

    qh = QueryHistory(
        user_id=user.id,
        sql_text=payload.sql,
        status="success",
        database_name="datalake",
    )
    db.add(qh)
    await db.flush()  # populates qh.id

    row = await query_profile_service.save_profile(
        db, query_id=qh.id, plan_text=raw_text, profile_json=parsed
    )

    # Gate 6: audit emit — same shape as query_service so auditor join works.
    try:
        await AuditService(db).log(
            CreateAuditLog(
                event_type="QUERY_EXECUTE",
                status="success",
                user_id=user.id,
                user_roles=roles,
                resource_type="query_history",
                resource_id=str(qh.id),
                message="EXPLAIN ANALYZE via /queries/profile/capture",
                metadata={
                    "via": "profile_capture",
                    "tables_accessed": extract_tables(rewritten),
                },
            )
        )
    except Exception:  # noqa: BLE001 — audit emit fail-soft
        logger.warning(
            "profile_capture_audit_emit_failed",
            user_id=str(user.id),
            query_id=str(qh.id),
        )

    await db.commit()
    return ProfileOut.model_validate(row)
