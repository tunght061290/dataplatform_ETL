"""Query (M4) Pydantic schemas — execute / export / history / saved."""
from datetime import datetime
from typing import Any, Literal, Optional
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


# ─── /query/execute ─────────────────────────────────────────────────────
class QueryExecuteRequest(BaseModel):
    sql: str = Field(..., min_length=1, max_length=20_000)
    database: str = Field(default="datalake", max_length=255)
    # 2026-06-11 — "Xem với vai" (admin-only simulation). Khi set, validator +
    # auto-limit + tag masking + PII mask chạy theo role này thay vì role thật.
    # Non-admin gửi as_role → 403 tại endpoint. Dùng cho Preview tab catalog
    # để steward kiểm chứng masking trước demo/audit.
    as_role: Optional[str] = Field(default=None, max_length=50)


class QueryColumn(BaseModel):
    name: str
    type: str
    is_pii: bool = False


class QueryExecuteResponse(BaseModel):
    columns: list[QueryColumn]
    rows: list[list[Any]]
    row_count: int
    duration_ms: int
    auto_limit_applied: bool
    pii_masked: bool
    tables_accessed: list[str] = Field(default_factory=list)
    pii_columns_accessed: list[str] = Field(default_factory=list)
    # Simulation echo — FE hiển thị badge "đang xem với vai X" + danh sách
    # policy che đã áp (tên policy, từ tag_masking_service).
    simulated_role: Optional[str] = None
    masking_policies_applied: list[str] = Field(default_factory=list)


# ─── /query/export ──────────────────────────────────────────────────────
class QueryExportRequest(BaseModel):
    sql: str = Field(..., min_length=1, max_length=20_000)
    database: str = Field(default="datalake", max_length=255)
    format: Literal["csv", "xlsx", "json"] = "csv"


# ─── /query/history ─────────────────────────────────────────────────────
class QueryHistoryItem(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    user_id: UUID
    sql_text: str
    database_name: Optional[str] = None
    status: str
    error_message: Optional[str] = None
    row_count: Optional[int] = None
    duration_ms: Optional[int] = None
    tables_accessed: Optional[list[str]] = None
    pii_columns_accessed: Optional[list[str]] = None
    created_at: datetime


class QueryHistoryListResponse(BaseModel):
    items: list[QueryHistoryItem]
    total: int
    page: int
    pages: int


# ─── /query/saved ───────────────────────────────────────────────────────
class SavedQueryCreate(BaseModel):
    name: str = Field(..., min_length=1, max_length=200)
    description: Optional[str] = Field(None, max_length=1000)
    sql_text: str = Field(..., min_length=1, max_length=20_000)
    folder: str = Field(default="default", max_length=100)
    visibility: Literal["private", "shared"] = "private"


class SavedQueryUpdate(BaseModel):
    name: Optional[str] = Field(None, min_length=1, max_length=200)
    description: Optional[str] = Field(None, max_length=1000)
    sql_text: Optional[str] = Field(None, min_length=1, max_length=20_000)
    folder: Optional[str] = Field(None, max_length=100)
    visibility: Optional[Literal["private", "shared"]] = None


class SavedQueryResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    user_id: UUID
    name: str
    description: Optional[str] = None
    sql_text: str
    folder: str
    visibility: str
    version: int
    previous_versions: list[dict[str, Any]] = Field(default_factory=list)
    created_at: datetime
    updated_at: datetime


class SavedQueryListResponse(BaseModel):
    items: list[SavedQueryResponse]
    total: int
    page: int
    pages: int
