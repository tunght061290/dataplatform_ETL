"""Catalog Pydantic schemas — Phase 3.6 (D-032, D-035).

`SourceTableCacheResponse`: 1 row metadata bảng nguồn (cho picker UI).
`CatalogCrawlRunResponse`: tracking 1 lần crawl (status + counts).
"""
from datetime import datetime
from typing import Any, Literal, Optional
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


class CatalogColumnInfo(BaseModel):
    """1 cột trong source table (lưu trong `columns` JSONB)."""

    name: str
    data_type: str
    nullable: bool = True
    is_pii: bool = False


class SourceTableCacheResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    connection_id: UUID
    schema_name: str
    table_name: str
    row_count_est: Optional[int] = None
    size_bytes_est: Optional[int] = None
    columns: list[dict[str, Any]] = Field(default_factory=list)
    last_crawled_at: datetime
    object_type: Literal["TABLE", "VIEW"] = "TABLE"
    source_object_status: Optional[str] = None


class SourceTableCacheListResponse(BaseModel):
    items: list[SourceTableCacheResponse]
    total: int
    page: int
    pages: int


class CatalogSchemasResponse(BaseModel):
    """Distinct schemas đã được crawl cho 1 connection."""

    connection_id: UUID
    schemas: list[str]
    cache_total: int


class CatalogCrawlRunResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    connection_id: UUID
    status: Literal[
        "pending", "running", "success", "failed", "canceled"
    ]
    # [2026-05-28] Widened: 'auto_lazy' = wizard open lazy refresh,
    # 'test_success' = auto-crawl sau Test Connection success.
    # Note: 'schedule' (legacy) là giá trị mà Dagster schedule emit từ Phase 3.6.
    # 'schedule_nightly' = catalog_nightly_schedule (20:00) cho nguồn
    # auto_crawl_disabled — Phase 3.6 incremental 2026-06-11.
    # 'mirror_ss' = copied from the SingleStore stack's crawl (catalog_mirror_job).
    trigger_source: Literal[
        "manual", "schedule", "schedule_nightly", "auto_lazy", "test_success", "mirror_ss"
    ]
    tables_crawled: int
    tables_skipped: int
    started_at: Optional[datetime] = None
    finished_at: Optional[datetime] = None
    error_message: Optional[str] = None
    dagster_run_id: Optional[str] = None
    created_at: datetime


class CatalogCrawlRunListResponse(BaseModel):
    items: list[CatalogCrawlRunResponse]
    total: int
    page: int
    pages: int


class CatalogRefreshResponse(BaseModel):
    """Trả ngay khi user click Refresh (D-035 worker isolation).

    `status` = run.status THỰC TẾ: "pending" nếu Dagster đã nhận job, hoặc
    "failed" nếu launch lỗi (vd. Dagster down, repo không load được).
    Trước đây hardcode "pending" → FE hiển thị toast xanh giả khi backend
    đã ghi failed → user thấy mâu thuẫn.
    """

    run_id: UUID
    status: Literal["pending", "failed"]
    dagster_run_id: Optional[str] = None
    error_message: Optional[str] = None


class CatalogPatternPreview(BaseModel):
    """Preview matches của pattern (lazy expand D-033)."""

    schema_name: str
    pattern: str
    exclude: list[str] = Field(default_factory=list)
    matched_count: int
    matched_samples: list[str] = Field(default_factory=list, max_length=20)


class CatalogFreshnessResponse(BaseModel):
    """[2026-05-28 lazy refresh] Snapshot độ tươi cache cho 1 connection.

    FE dùng để hiện badge "Cập nhật N phút trước" + tự động trigger refresh
    khi user mở wizard nếu cache cũ. `auto_refresh_triggered=True` khi server
    đã tự fire 1 crawl run mới trong request hiện tại (Layer 1 hành vi).
    """

    connection_id: UUID
    last_crawled_at: Optional[datetime] = None
    age_seconds: Optional[int] = None
    is_stale: bool
    is_refreshing: bool
    total_tables: int
    refreshing_run_id: Optional[UUID] = None
    ttl_seconds: int
    auto_refresh_triggered: bool = False


class CatalogLookupRequest(BaseModel):
    """One object to read from the source by name (Oracle)."""

    schema_name: str = Field(..., min_length=1, max_length=130)
    object_name: str = Field(..., min_length=1, max_length=130)


class CatalogLookupResponse(BaseModel):
    item: SourceTableCacheResponse
    # True when the nightly crawl will neither refresh nor drop this row.
    outside_crawl_scope: bool
