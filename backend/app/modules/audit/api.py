"""Audit API — Sprint G1.

Endpoints (all require admin):
  GET    /audit/logs                — list + filters + pagination
  GET    /audit/logs/{id}           — detail
  GET    /audit/logs/export.csv     — CSV export
  GET    /audit/stats               — aggregated stats
  GET    /audit/events              — event catalog
  GET    /audit/reports/failed-logins
  GET    /audit/reports/data-exports
  GET    /audit/reports/permission-changes
  GET    /audit/reports/admin-activity
"""
from __future__ import annotations

import csv
import io
from datetime import datetime, timedelta, timezone
from typing import Optional
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Response
from fastapi.responses import StreamingResponse
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.permissions import require_roles
from app.models.user import User

from .event_catalog import ALL_EVENTS
from .schemas import (
    AuditLogListResponse,
    AuditLogOut,
    AuditStatsOut,
    ComplianceReportOut,
)
from .service import AuditService

router = APIRouter(prefix="/audit", tags=["audit"])


def _parse_period(
    from_ts: Optional[datetime],
    to_ts: Optional[datetime],
    default_days: int = 30,
) -> tuple[datetime, datetime]:
    now = datetime.now(timezone.utc)
    return (
        from_ts or (now - timedelta(days=default_days)),
        to_ts or now,
    )


@router.get("/logs", response_model=AuditLogListResponse)
async def list_logs(
    page: int = Query(1, ge=1),
    size: int = Query(50, ge=1, le=500),
    event_type: Optional[str] = None,
    event_category: Optional[str] = None,
    severity: Optional[str] = None,
    status: Optional[str] = None,
    user_id: Optional[UUID] = None,
    resource_type: Optional[str] = None,
    resource_id: Optional[str] = None,
    from_ts: Optional[datetime] = Query(None, alias="from"),
    to_ts: Optional[datetime] = Query(None, alias="to"),
    search: Optional[str] = None,
    _: User = Depends(require_roles("admin")),
    db: AsyncSession = Depends(get_db),
):
    svc = AuditService(db)
    total, data = await svc.list_logs(
        page=page,
        size=size,
        event_type=event_type,
        event_category=event_category,
        severity=severity,
        status=status,
        user_id=user_id,
        resource_type=resource_type,
        resource_id=resource_id,
        from_ts=from_ts,
        to_ts=to_ts,
        search=search,
    )
    return AuditLogListResponse(total=total, page=page, size=size, data=data)


@router.get("/logs/export.csv")
async def export_logs_csv(
    event_type: Optional[str] = None,
    event_category: Optional[str] = None,
    severity: Optional[str] = None,
    status: Optional[str] = None,
    user_id: Optional[UUID] = None,
    resource_type: Optional[str] = None,
    resource_id: Optional[str] = None,
    from_ts: Optional[datetime] = Query(None, alias="from"),
    to_ts: Optional[datetime] = Query(None, alias="to"),
    search: Optional[str] = None,
    limit: int = Query(10_000, ge=1, le=50_000),
    _: User = Depends(require_roles("admin")),
    db: AsyncSession = Depends(get_db),
) -> StreamingResponse:
    svc = AuditService(db)
    _, rows = await svc.list_logs(
        page=1,
        size=limit,
        event_type=event_type,
        event_category=event_category,
        severity=severity,
        status=status,
        user_id=user_id,
        resource_type=resource_type,
        resource_id=resource_id,
        from_ts=from_ts,
        to_ts=to_ts,
        search=search,
    )

    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow([
        "created_at", "event_type", "event_category", "severity", "status",
        "username", "user_roles", "client_ip",
        "resource_type", "resource_id", "resource_name",
        "http_method", "http_path", "http_status",
        "duration_ms", "message", "error_code",
    ])
    for r in rows:
        writer.writerow([
            r.created_at.isoformat() if r.created_at else "",
            r.event_type,
            r.event_category,
            r.severity,
            r.status,
            r.username or "",
            "|".join(r.user_roles or []),
            r.client_ip or "",
            r.resource_type or "",
            r.resource_id or "",
            r.resource_name or "",
            r.http_method or "",
            r.http_path or "",
            r.http_status if r.http_status is not None else "",
            r.duration_ms if r.duration_ms is not None else "",
            (r.message or "").replace("\n", " "),
            r.error_code or "",
        ])

    buf.seek(0)
    filename = f"audit_logs_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}.csv"
    return StreamingResponse(
        iter([buf.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@router.get("/logs/{log_id}", response_model=AuditLogOut)
async def get_log(
    log_id: UUID,
    _: User = Depends(require_roles("admin")),
    db: AsyncSession = Depends(get_db),
):
    svc = AuditService(db)
    return await svc.get_log(log_id)


@router.get("/stats", response_model=AuditStatsOut)
async def stats(
    from_ts: Optional[datetime] = Query(None, alias="from"),
    to_ts: Optional[datetime] = Query(None, alias="to"),
    _: User = Depends(require_roles("admin")),
    db: AsyncSession = Depends(get_db),
):
    svc = AuditService(db)
    return await svc.get_stats(from_ts=from_ts, to_ts=to_ts)


@router.get("/events")
async def list_event_catalog(_: User = Depends(require_roles("admin"))):
    return {
        "events": [
            {
                "event_type": e.event_type,
                "category": e.category,
                "default_severity": e.default_severity,
                "label_vi": e.label_vi,
            }
            for e in ALL_EVENTS
        ]
    }


@router.get("/reports/failed-logins", response_model=ComplianceReportOut)
async def report_failed_logins(
    from_ts: Optional[datetime] = Query(None, alias="from"),
    to_ts: Optional[datetime] = Query(None, alias="to"),
    _: User = Depends(require_roles("admin")),
    db: AsyncSession = Depends(get_db),
):
    f, t = _parse_period(from_ts, to_ts)
    return await AuditService(db).report_failed_logins(f, t)


@router.get("/reports/data-exports", response_model=ComplianceReportOut)
async def report_data_exports(
    from_ts: Optional[datetime] = Query(None, alias="from"),
    to_ts: Optional[datetime] = Query(None, alias="to"),
    _: User = Depends(require_roles("admin")),
    db: AsyncSession = Depends(get_db),
):
    f, t = _parse_period(from_ts, to_ts)
    return await AuditService(db).report_data_exports(f, t)


@router.get("/reports/permission-changes", response_model=ComplianceReportOut)
async def report_permission_changes(
    from_ts: Optional[datetime] = Query(None, alias="from"),
    to_ts: Optional[datetime] = Query(None, alias="to"),
    _: User = Depends(require_roles("admin")),
    db: AsyncSession = Depends(get_db),
):
    f, t = _parse_period(from_ts, to_ts)
    return await AuditService(db).report_permission_changes(f, t)


@router.get("/reports/admin-activity", response_model=ComplianceReportOut)
async def report_admin_activity(
    from_ts: Optional[datetime] = Query(None, alias="from"),
    to_ts: Optional[datetime] = Query(None, alias="to"),
    _: User = Depends(require_roles("admin")),
    db: AsyncSession = Depends(get_db),
):
    f, t = _parse_period(from_ts, to_ts)
    return await AuditService(db).report_admin_activity(f, t)
