"""AuditService — Sprint G1."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Optional
from uuid import UUID

import structlog
from sqlalchemy import and_, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import AsyncSessionLocal

from .event_catalog import EVENT_LOOKUP
from .exceptions import AuditLogNotFound, UnknownEventType
from .models import AuditLog
from .schemas import (
    AuditLogOut,
    AuditStatsBucket,
    AuditStatsOut,
    ComplianceReportOut,
    ComplianceReportRow,
    CreateAuditLog,
)

logger = structlog.get_logger(__name__)


class AuditService:
    def __init__(self, db: AsyncSession):
        self.db = db

    async def log(self, payload: CreateAuditLog) -> UUID:
        """Persist a single audit event. Never raises to caller — failures only logged."""
        event_def = EVENT_LOOKUP.get(payload.event_type)
        if event_def is None:
            logger.warning("audit_unknown_event_type", event_type=payload.event_type)
            raise UnknownEventType(
                f"Unknown audit event_type: {payload.event_type}",
                detail={"event_type": payload.event_type},
            )

        row = AuditLog(
            user_id=payload.user_id,
            username=payload.username,
            user_roles=payload.user_roles,
            client_ip=payload.client_ip,
            user_agent=payload.user_agent,
            session_id=payload.session_id,
            event_type=payload.event_type,
            event_category=event_def.category,
            severity=payload.severity or event_def.default_severity,
            status=payload.status,
            resource_type=payload.resource_type,
            resource_id=payload.resource_id,
            resource_name=payload.resource_name,
            action=payload.action,
            http_method=payload.http_method,
            http_path=payload.http_path,
            http_status=payload.http_status,
            duration_ms=payload.duration_ms,
            message=payload.message,
            error_code=payload.error_code,
            event_metadata=payload.metadata,
            changes=payload.changes,
        )
        self.db.add(row)
        await self.db.flush()
        return row.id

    async def list_logs(
        self,
        *,
        page: int = 1,
        size: int = 50,
        event_type: Optional[str] = None,
        event_category: Optional[str] = None,
        severity: Optional[str] = None,
        status: Optional[str] = None,
        user_id: Optional[UUID] = None,
        resource_type: Optional[str] = None,
        resource_id: Optional[str] = None,
        from_ts: Optional[datetime] = None,
        to_ts: Optional[datetime] = None,
        search: Optional[str] = None,
    ) -> tuple[int, list[AuditLogOut]]:
        filters = []
        if event_type:
            filters.append(AuditLog.event_type == event_type)
        if event_category:
            filters.append(AuditLog.event_category == event_category)
        if severity:
            filters.append(AuditLog.severity == severity)
        if status:
            filters.append(AuditLog.status == status)
        if user_id:
            filters.append(AuditLog.user_id == user_id)
        if resource_type:
            filters.append(AuditLog.resource_type == resource_type)
        if resource_id:
            filters.append(AuditLog.resource_id == resource_id)
        if from_ts:
            filters.append(AuditLog.created_at >= from_ts)
        if to_ts:
            filters.append(AuditLog.created_at <= to_ts)
        if search:
            like = f"%{search}%"
            filters.append(
                (AuditLog.message.ilike(like))
                | (AuditLog.username.ilike(like))
                | (AuditLog.resource_name.ilike(like))
                | (AuditLog.http_path.ilike(like))
            )

        where = and_(*filters) if filters else None
        count_stmt = select(func.count()).select_from(AuditLog)
        if where is not None:
            count_stmt = count_stmt.where(where)
        total = await self.db.scalar(count_stmt) or 0

        stmt = select(AuditLog).order_by(AuditLog.created_at.desc())
        if where is not None:
            stmt = stmt.where(where)
        stmt = stmt.offset((page - 1) * size).limit(size)

        rows = (await self.db.execute(stmt)).scalars().all()
        return total, [AuditLogOut.model_validate(r) for r in rows]

    async def get_log(self, log_id: UUID) -> AuditLogOut:
        row = await self.db.get(AuditLog, log_id)
        if row is None:
            raise AuditLogNotFound("Audit log not found", detail={"id": str(log_id)})
        return AuditLogOut.model_validate(row)

    async def get_stats(
        self,
        *,
        from_ts: Optional[datetime] = None,
        to_ts: Optional[datetime] = None,
    ) -> AuditStatsOut:
        now = datetime.now(timezone.utc)
        from_ts = from_ts or (now - timedelta(days=7))
        to_ts = to_ts or now

        base_where = and_(
            AuditLog.created_at >= from_ts,
            AuditLog.created_at <= to_ts,
        )

        total = await self.db.scalar(
            select(func.count()).select_from(AuditLog).where(base_where)
        ) or 0

        async def _bucket(col) -> list[AuditStatsBucket]:
            stmt = (
                select(col, func.count())
                .where(base_where)
                .group_by(col)
                .order_by(func.count().desc())
            )
            rows = (await self.db.execute(stmt)).all()
            return [AuditStatsBucket(key=str(k or ""), count=c) for k, c in rows]

        by_category = await _bucket(AuditLog.event_category)
        by_severity = await _bucket(AuditLog.severity)
        by_status = await _bucket(AuditLog.status)
        by_event_type = await _bucket(AuditLog.event_type)

        # daily timeline
        bucket = func.date_trunc("day", AuditLog.created_at)
        timeline_stmt = (
            select(bucket, func.count())
            .where(base_where)
            .group_by(bucket)
            .order_by(bucket.asc())
        )
        timeline = [
            {"bucket": b.isoformat() if b else None, "count": c}
            for b, c in (await self.db.execute(timeline_stmt)).all()
        ]

        return AuditStatsOut(
            total=total,
            by_category=by_category,
            by_severity=by_severity,
            by_status=by_status,
            by_event_type=by_event_type[:20],
            timeline=timeline,
        )

    # ── compliance reports ─────────────────────────────────────────────────

    async def report_failed_logins(
        self, from_ts: datetime, to_ts: datetime
    ) -> ComplianceReportOut:
        stmt = (
            select(AuditLog.username, func.count())
            .where(
                AuditLog.event_type.in_(["AUTH_LOGIN_FAILED", "AUTH_LDAP_LOGIN_FAILED"]),
                AuditLog.created_at >= from_ts,
                AuditLog.created_at <= to_ts,
            )
            .group_by(AuditLog.username)
            .order_by(func.count().desc())
            .limit(50)
        )
        rows = (await self.db.execute(stmt)).all()
        return ComplianceReportOut(
            report_type="failed_logins",
            period_from=from_ts,
            period_to=to_ts,
            rows=[
                ComplianceReportRow(label=u or "(unknown)", value=c)
                for u, c in rows
            ],
            generated_at=datetime.now(timezone.utc),
        )

    async def report_data_exports(
        self, from_ts: datetime, to_ts: datetime
    ) -> ComplianceReportOut:
        stmt = (
            select(
                AuditLog.username,
                AuditLog.resource_type,
                AuditLog.resource_name,
                AuditLog.created_at,
            )
            .where(
                AuditLog.event_type.in_(["DATA_EXPORT", "QUERY_EXPORT_RESULT"]),
                AuditLog.created_at >= from_ts,
                AuditLog.created_at <= to_ts,
            )
            .order_by(AuditLog.created_at.desc())
            .limit(500)
        )
        rows = (await self.db.execute(stmt)).all()
        return ComplianceReportOut(
            report_type="data_exports",
            period_from=from_ts,
            period_to=to_ts,
            rows=[
                ComplianceReportRow(
                    label=f"{u or '(unknown)'} → {rt or ''}:{rn or ''}",
                    value=ts.isoformat() if ts else None,
                )
                for u, rt, rn, ts in rows
            ],
            generated_at=datetime.now(timezone.utc),
        )

    async def report_permission_changes(
        self, from_ts: datetime, to_ts: datetime
    ) -> ComplianceReportOut:
        stmt = (
            select(AuditLog)
            .where(
                AuditLog.event_type.in_(
                    [
                        "ADMIN_PERMISSION_GRANT",
                        "ADMIN_PERMISSION_REVOKE",
                        "ADMIN_USER_ROLE_CHANGE",
                    ]
                ),
                AuditLog.created_at >= from_ts,
                AuditLog.created_at <= to_ts,
            )
            .order_by(AuditLog.created_at.desc())
            .limit(500)
        )
        rows = (await self.db.execute(stmt)).scalars().all()
        return ComplianceReportOut(
            report_type="permission_changes",
            period_from=from_ts,
            period_to=to_ts,
            rows=[
                ComplianceReportRow(
                    label=f"{r.username or '(unknown)'} → {r.event_type}",
                    value=r.created_at.isoformat() if r.created_at else None,
                    detail=r.message,
                )
                for r in rows
            ],
            generated_at=datetime.now(timezone.utc),
        )

    async def report_admin_activity(
        self, from_ts: datetime, to_ts: datetime
    ) -> ComplianceReportOut:
        stmt = (
            select(AuditLog.username, AuditLog.event_type, func.count())
            .where(
                AuditLog.event_category == "admin",
                AuditLog.created_at >= from_ts,
                AuditLog.created_at <= to_ts,
            )
            .group_by(AuditLog.username, AuditLog.event_type)
            .order_by(func.count().desc())
            .limit(200)
        )
        rows = (await self.db.execute(stmt)).all()
        return ComplianceReportOut(
            report_type="admin_activity",
            period_from=from_ts,
            period_to=to_ts,
            rows=[
                ComplianceReportRow(
                    label=f"{u or '(unknown)'} :: {et}",
                    value=c,
                )
                for u, et, c in rows
            ],
            generated_at=datetime.now(timezone.utc),
        )


# ── Module-level helper for non-request contexts (workers, lifespan) ────────

async def log_event_standalone(payload: CreateAuditLog) -> None:
    """Best-effort log; opens its own session. Safe to call from background tasks."""
    try:
        async with AsyncSessionLocal() as db:
            svc = AuditService(db)
            await svc.log(payload)
            await db.commit()
    except Exception:  # noqa: BLE001
        logger.exception("audit_log_standalone_failed", event_type=payload.event_type)
