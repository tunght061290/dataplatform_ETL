"""Readiness check API — M1a.

Endpoints (RBAC: admin + de):
- GET    /pipelines/{pipeline_id}/readiness-checks                 → list
- POST   /pipelines/{pipeline_id}/readiness-checks                 → create
- PATCH  /pipelines/{pipeline_id}/readiness-checks/{check_id}      → update
- DELETE /pipelines/{pipeline_id}/readiness-checks/{check_id}      → delete
- POST   /pipelines/{pipeline_id}/readiness-checks/validate-sql    → probe SQL

Audit emission: middleware (`app/middleware/audit.py`) auto-maps route
prefix → event_type. Đăng ký regex ở đây không khả thi (file API),
nên emission được wire ở middleware.audit module — xem PR diff.
"""
from __future__ import annotations

from typing import Optional
from uuid import UUID

from fastapi import APIRouter, Depends, Response, status
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.permissions import require_roles
from app.models.user import User  # noqa: F401 — type-only via dependency
from app.modules.pipeline.readiness_service import ReadinessService
from app.modules.pipeline.readiness_template import is_templated

router = APIRouter(prefix="/pipelines", tags=["pipelines-readiness"])


# ── Schemas ───────────────────────────────────────────────────────────────


class ReadinessCheckResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    pipeline_id: UUID
    pipeline_table_id: Optional[UUID] = None
    name: str
    connection_id: UUID
    check_sql: str
    poll_interval_seconds: int
    timeout_seconds: int
    enabled: bool


class ReadinessCheckListResponse(BaseModel):
    items: list[ReadinessCheckResponse]


class ReadinessCheckCreate(BaseModel):
    name: str = Field(..., min_length=1, max_length=128)
    pipeline_table_id: Optional[UUID] = None
    connection_id: UUID
    check_sql: str = Field(..., min_length=1)
    poll_interval_seconds: int = Field(60, ge=5, le=3600)
    timeout_seconds: int = Field(7200, ge=30, le=86400)
    enabled: bool = True


class ReadinessCheckUpdate(BaseModel):
    name: Optional[str] = Field(None, min_length=1, max_length=128)
    pipeline_table_id: Optional[UUID] = None
    connection_id: Optional[UUID] = None
    check_sql: Optional[str] = Field(None, min_length=1)
    poll_interval_seconds: Optional[int] = Field(None, ge=5, le=3600)
    timeout_seconds: Optional[int] = Field(None, ge=30, le=86400)
    enabled: Optional[bool] = None


class ValidateSqlRequest(BaseModel):
    sql: str
    # The table the check is bound to: `{{ slice_to }}` previews its slice.
    pipeline_table_id: Optional[UUID] = None


class ValidateSqlResponse(BaseModel):
    ok: bool
    error: Optional[str] = None
    # SQL with its variables resolved for a run started now (templated only).
    rendered: Optional[str] = None


# ── Routes ────────────────────────────────────────────────────────────────


@router.get(
    "/{pipeline_id}/readiness-checks",
    response_model=ReadinessCheckListResponse,
)
async def list_readiness_checks(
    pipeline_id: UUID,
    db: AsyncSession = Depends(get_db),
    _user=Depends(require_roles("admin", "de")),
) -> ReadinessCheckListResponse:
    svc = ReadinessService(db)
    items = await svc.list_checks_for_pipeline(pipeline_id)
    return ReadinessCheckListResponse(
        items=[ReadinessCheckResponse.model_validate(c) for c in items]
    )


@router.post(
    "/{pipeline_id}/readiness-checks",
    response_model=ReadinessCheckResponse,
    status_code=status.HTTP_201_CREATED,
)
async def create_readiness_check(
    pipeline_id: UUID,
    payload: ReadinessCheckCreate,
    db: AsyncSession = Depends(get_db),
    _user=Depends(require_roles("admin", "de")),
) -> ReadinessCheckResponse:
    svc = ReadinessService(db)
    check = await svc.create_check(
        pipeline_id=pipeline_id,
        pipeline_table_id=payload.pipeline_table_id,
        name=payload.name,
        connection_id=payload.connection_id,
        check_sql=payload.check_sql,
        poll_interval_seconds=payload.poll_interval_seconds,
        timeout_seconds=payload.timeout_seconds,
        enabled=payload.enabled,
    )
    await db.commit()
    return ReadinessCheckResponse.model_validate(check)


@router.patch(
    "/{pipeline_id}/readiness-checks/{check_id}",
    response_model=ReadinessCheckResponse,
)
async def update_readiness_check(
    pipeline_id: UUID,
    check_id: UUID,
    payload: ReadinessCheckUpdate,
    db: AsyncSession = Depends(get_db),
    _user=Depends(require_roles("admin", "de")),
) -> ReadinessCheckResponse:
    svc = ReadinessService(db)
    check = await svc.update_check(
        check_id,
        pipeline_id=pipeline_id,
        pipeline_table_id=payload.pipeline_table_id,
        pipeline_table_id_provided="pipeline_table_id" in payload.model_fields_set,
        name=payload.name,
        connection_id=payload.connection_id,
        check_sql=payload.check_sql,
        poll_interval_seconds=payload.poll_interval_seconds,
        timeout_seconds=payload.timeout_seconds,
        enabled=payload.enabled,
    )
    await db.commit()
    return ReadinessCheckResponse.model_validate(check)


@router.delete(
    "/{pipeline_id}/readiness-checks/{check_id}",
    status_code=status.HTTP_204_NO_CONTENT,
)
async def delete_readiness_check(
    pipeline_id: UUID,
    check_id: UUID,
    db: AsyncSession = Depends(get_db),
    _user=Depends(require_roles("admin", "de")),
) -> Response:
    svc = ReadinessService(db)
    await svc.delete_check(check_id, pipeline_id=pipeline_id)
    await db.commit()
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.post(
    "/{pipeline_id}/readiness-checks/validate-sql",
    response_model=ValidateSqlResponse,
)
async def validate_readiness_check_sql(
    pipeline_id: UUID,
    payload: ValidateSqlRequest,
    db: AsyncSession = Depends(get_db),
    _user=Depends(require_roles("admin", "de")),
) -> ValidateSqlResponse:
    """Probe-only — không persist, không execute. Trả 200 cho cả ok và error
    để FE inline-validate (UX không spam toast với 400)."""
    try:
        rendered = await ReadinessService(db).preview_sql(
            pipeline_id, payload.sql, payload.pipeline_table_id
        )
    except Exception as e:  # noqa: BLE001
        return ValidateSqlResponse(ok=False, error=str(e))
    return ValidateSqlResponse(
        ok=True, rendered=rendered if is_templated(payload.sql) else None
    )
