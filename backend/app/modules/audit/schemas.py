"""Pydantic schemas — Sprint G1 audit."""
from __future__ import annotations

from datetime import datetime
from typing import Any, Literal, Optional
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


Severity = Literal["info", "warning", "error", "critical"]
Status = Literal["success", "failure", "denied"]
Category = Literal["auth", "data", "query", "admin", "system", "security"]


class AuditLogOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    user_id: Optional[UUID] = None
    username: Optional[str] = None
    user_roles: Optional[list[str]] = None
    client_ip: Optional[str] = None
    user_agent: Optional[str] = None
    session_id: Optional[str] = None
    event_type: str
    event_category: Category
    severity: Severity
    status: Status
    resource_type: Optional[str] = None
    resource_id: Optional[str] = None
    resource_name: Optional[str] = None
    action: Optional[str] = None
    http_method: Optional[str] = None
    http_path: Optional[str] = None
    http_status: Optional[int] = None
    duration_ms: Optional[float] = None
    message: Optional[str] = None
    error_code: Optional[str] = None
    # Field name is `metadata` so JSON stays {"metadata": ...} for the FE,
    # but read from `event_metadata` attr — SQLAlchemy's `.metadata` resolves
    # to the MetaData registry, not the column value (caused 500 on /audit/logs).
    metadata: Optional[dict[str, Any]] = Field(
        default=None, validation_alias="event_metadata"
    )
    changes: Optional[dict[str, Any]] = None
    created_at: datetime


class AuditLogListResponse(BaseModel):
    total: int
    page: int
    size: int
    data: list[AuditLogOut]


class AuditStatsBucket(BaseModel):
    key: str
    count: int


class AuditStatsOut(BaseModel):
    total: int
    by_category: list[AuditStatsBucket]
    by_severity: list[AuditStatsBucket]
    by_status: list[AuditStatsBucket]
    by_event_type: list[AuditStatsBucket]
    timeline: list[dict[str, Any]]  # [{bucket: "2026-05-15", count: N}]


class ComplianceReportRow(BaseModel):
    label: str
    value: Any
    detail: Optional[str] = None


class ComplianceReportOut(BaseModel):
    report_type: str
    period_from: datetime
    period_to: datetime
    rows: list[ComplianceReportRow]
    generated_at: datetime


class CreateAuditLog(BaseModel):
    """Internal — used by AuditService.log()."""
    event_type: str
    severity: Optional[Severity] = None
    status: Status = "success"
    user_id: Optional[UUID] = None
    username: Optional[str] = None
    user_roles: Optional[list[str]] = None
    client_ip: Optional[str] = None
    user_agent: Optional[str] = None
    session_id: Optional[str] = None
    resource_type: Optional[str] = None
    resource_id: Optional[str] = None
    resource_name: Optional[str] = None
    action: Optional[str] = None
    http_method: Optional[str] = None
    http_path: Optional[str] = None
    http_status: Optional[int] = None
    duration_ms: Optional[float] = None
    message: Optional[str] = None
    error_code: Optional[str] = None
    metadata: Optional[dict[str, Any]] = None
    changes: Optional[dict[str, Any]] = None
