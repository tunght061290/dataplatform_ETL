"""Contracts for direct Snapshot SSH synchronization into the lake."""
from datetime import datetime
import re
from typing import Any, Literal, Optional
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from app.core.lakehouse_dsn import managed_lakehouse_database

DEFAULT_SNAPSHOT_SOURCE_CODE = "HRM"


def default_snapshot_target() -> str:
    """SingleStore has one managed database; the Iceberg lake lands batch data,
    snapshots included, in the ingest namespace (`raw_daily` since
    2026-09-27, see LAKE_INGEST_NAMESPACE)."""
    from app.core.config import settings
    from app.core.lake_namespaces import ingest_namespace

    if settings.DATALAKE_DIALECT.lower() == "singlestore":
        return managed_lakehouse_database()
    return ingest_namespace()
SINGLESTORE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*$")
SOURCE_CODE_RE = re.compile(r"^[A-Z][A-Z0-9_]{1,15}$")
SNAPSHOT_KEY_RE = re.compile(r"^\d{8}_\d{6}$")
SNAPSHOT_STATES = {
    "discovered",
    "waiting_files",
    "ready",
    "validated",
    "legacy_success",
    "gold_running",
    "gold_success",
    "gold_failed",
    "validation_failed",
    "missing",
}
SNAPSHOT_FILE_STATES = {
    "observed",
    "stable",
    "validated",
    "loading",
    "reconciled",
    "load_failed",
    "mismatch",
    "invalid",
    "missing",
}


class SnapshotPipelineConfig(BaseModel):
    """Small contract for a direct timestamp-folder SSH pipeline.

    Table selection is intentionally absent: every public table in the
    snapshot metadata is synchronized automatically.
    """

    kind: Literal["snapshot_ssh", "hrm_snapshot"] = "snapshot_ssh"
    operating_mode: Literal["direct"] = "direct"
    execution_owner: Literal["dataplatform_worker_97"] = "dataplatform_worker_97"
    loader: Literal["direct_ssh"] = "direct_ssh"
    target_database: str = Field(
        default_factory=default_snapshot_target, min_length=1, max_length=64
    )
    raw_database: Optional[str] = Field(
        default=None,
        min_length=1,
        max_length=64,
        description=(
            "Database chứa Raw và staging. Bỏ trống để dùng target_database."
        ),
    )
    raw_table_name_mode: Literal["isolated", "legacy"] = "isolated"
    source_code: str = Field(
        default=DEFAULT_SNAPSHOT_SOURCE_CODE, min_length=2, max_length=16
    )
    quality_connection_id: Optional[UUID] = Field(
        default=None,
        description=(
            "Connection Oracle nhận TBL_QUALITY_CHECK/TBL_QUALITY_CHECK_LOG. "
            "Bỏ trống nếu nguồn này không dùng kho quality bên ngoài."
        ),
    )
    source_schema: str = Field(
        default="public",
        min_length=1,
        max_length=128,
        description=(
            "Schema/owner của bảng trong file metadata. Postgres thường là "
            "'public', SQL Server 'dbo', Oracle là tên owner."
        ),
    )
    source_db_type: Optional[Literal["postgres", "mysql", "sqlserver", "oracle"]] = Field(
        default=None,
        description=(
            "Loại DB của nguồn. Không ảnh hưởng cách nạp — chỉ để giao diện "
            "sinh câu lệnh lấy metadata đúng cho phía nguồn."
        ),
    )
    expected_windows: list[str] = Field(
        default_factory=lambda: ["1200", "2300"],
        min_length=1,
        max_length=24,
        description=(
            "Các giờ trong ngày nguồn giao lô dữ liệu, dạng HHMM. "
            "Mỗi giờ chỉ được khai một lần."
        ),
    )
    notify_telegram: bool = Field(
        default=True,
        description=(
            "Gửi kết quả mỗi kỳ vào Telegram vận hành và coi gửi lỗi là "
            "partial_success. Tắt ở hệ thống chạy song song để nhóm vận hành "
            "không nhận tin trùng."
        ),
    )
    schedule_delay_minutes: int = Field(
        default=0,
        ge=0,
        le=55,
        description=(
            "Chạy trễ bao nhiêu phút sau giờ giao lô (cùng ngày). Dùng khi hai "
            "hệ thống cùng đọc một nguồn SSH để không chạy chồng nhau."
        ),
    )
    poll_interval_seconds: int = Field(default=300, ge=30, le=1800)
    stable_seconds: int = Field(default=60, ge=10, le=600)
    max_wait_minutes: int = Field(default=120, ge=5, le=360)

    @field_validator("kind")
    @classmethod
    def _normalize_legacy_kind(cls, value: str) -> str:
        # Rolling-deploy/backward compatibility for rows created by migration 107.
        return "snapshot_ssh" if value == "hrm_snapshot" else value

    @field_validator("target_database", "raw_database")
    @classmethod
    def _validate_database(cls, value: Optional[str]) -> Optional[str]:
        if value is None:
            return None
        value = value.strip()
        if not SINGLESTORE_IDENT_RE.fullmatch(value):
            raise ValueError(
                "database chỉ gồm chữ, số, _, $ và phải bắt đầu bằng chữ/_"
            )
        return value

    @model_validator(mode="after")
    def _validate_raw_layout(self) -> "SnapshotPipelineConfig":
        # SingleStore fork has one globally managed physical database.  Keep
        # the fields for API/row compatibility but never allow per-pipeline
        # values to override the environment authority.
        from app.core.config import settings

        if settings.DATALAKE_DIALECT.lower() == "singlestore":
            database = managed_lakehouse_database()
            self.target_database = database
            self.raw_database = database
            # Historical Snapshot SSH rows used a separate Raw database and
            # `legacy` names that intentionally matched Current table names.
            # Once one managed database owns both layers, retain the source
            # code but project Raw to its collision-free *_RAW_PUBLIC_* names.
            if self.raw_table_name_mode == "legacy":
                self.raw_table_name_mode = "isolated"
        raw_database = self.raw_database or self.target_database
        if (
            self.raw_table_name_mode == "legacy"
            and raw_database.casefold() == self.target_database.casefold()
        ):
            raise ValueError(
                "Raw kiểu legacy phải ở database khác database Current/History "
                "để không trùng tên bảng"
            )
        return self

    @field_validator("source_code")
    @classmethod
    def _validate_source_code(cls, value: str) -> str:
        value = value.strip().upper()
        if not SOURCE_CODE_RE.fullmatch(value):
            raise ValueError(
                "source_code dài 2-16 ký tự, bắt đầu bằng chữ và chỉ gồm A-Z, 0-9, _"
            )
        return value

    @field_validator("source_schema")
    @classmethod
    def _validate_source_schema(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("source_schema không được để trống")
        return value

    @field_validator("expected_windows")
    @classmethod
    def _validate_windows(cls, value: list[str]) -> list[str]:
        cleaned: list[str] = []
        for raw in value:
            item = str(raw).strip().replace(":", "")
            if len(item) == 2:            # chấp nhận "09" nghĩa là 09:00
                item = f"{item}00"
            if not re.fullmatch(r"([01][0-9]|2[0-3])[0-5][0-9]", item):
                raise ValueError(
                    f"Giờ giao dữ liệu không hợp lệ: {raw!r}. Dùng dạng HH:MM, ví dụ 12:00"
                )
            if item[:2] in {existing[:2] for existing in cleaned}:
                raise ValueError(
                    f"Trùng giờ giao dữ liệu: {item[:2]}h. "
                    "Mỗi giờ trong ngày chỉ được khai một lần"
                )
            cleaned.append(item)
        if not cleaned:
            raise ValueError("Phải khai ít nhất một giờ nguồn giao dữ liệu")
        return sorted(cleaned)


class SnapshotFileObservation(BaseModel):
    source_table: str = Field(..., min_length=1, max_length=255)
    file_name: str = Field(..., min_length=1, max_length=512)
    size_bytes: Optional[int] = Field(None, ge=0)
    modified_at: Optional[datetime] = None
    row_count: Optional[int] = Field(None, ge=0)
    column_count: Optional[int] = Field(None, ge=0)
    state: str = Field(default="observed", max_length=32)
    error_message: Optional[str] = Field(None, max_length=4000)
    details: dict[str, Any] = Field(default_factory=dict)

    @field_validator("state")
    @classmethod
    def _check_state(cls, value: str) -> str:
        if value not in SNAPSHOT_FILE_STATES:
            raise ValueError(f"state phải thuộc {sorted(SNAPSHOT_FILE_STATES)}")
        return value


class SnapshotObservationCreate(BaseModel):
    snapshot_key: str = Field(..., min_length=15, max_length=15)
    window: Literal["1200", "2300"]
    source_path: str = Field(..., min_length=1, max_length=2048)
    state: str = Field(default="discovered", max_length=32)
    manifest_hash: Optional[str] = Field(None, max_length=128)
    schema_hash: Optional[str] = Field(None, max_length=128)
    table_count: Optional[int] = Field(None, ge=0)
    column_count: Optional[int] = Field(None, ge=0)
    source_row_count: Optional[int] = Field(None, ge=0)
    target_row_count: Optional[int] = Field(None, ge=0)
    diff_count: Optional[int] = None
    dq_error_count: Optional[int] = Field(None, ge=0)
    observed_at: Optional[datetime] = None
    ready_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    details: dict[str, Any] = Field(default_factory=dict)
    # None = giữ nguyên manifest file khi upsert; [] = chủ động xóa manifest.
    files: Optional[list[SnapshotFileObservation]] = Field(None, max_length=500)
    # Full discovery replaces the manifest. A one-file retry only updates the
    # selected rows so successful files from the same snapshot stay intact.
    file_update_mode: Literal["replace", "merge"] = "replace"

    @field_validator("snapshot_key")
    @classmethod
    def _check_key(cls, value: str) -> str:
        if not SNAPSHOT_KEY_RE.fullmatch(value):
            raise ValueError("snapshot_key phải có dạng YYYYMMDD_HHMMSS")
        return value

    @field_validator("state")
    @classmethod
    def _check_state(cls, value: str) -> str:
        if value not in SNAPSHOT_STATES:
            raise ValueError(f"state phải thuộc {sorted(SNAPSHOT_STATES)}")
        return value

    @model_validator(mode="after")
    def _check_window_matches_key(self) -> "SnapshotObservationCreate":
        expected_hour = "12" if self.window == "1200" else "23"
        if self.snapshot_key[9:11] != expected_hour:
            raise ValueError(
                "window phải khớp giờ snapshot_key (12xx→1200, 23xx→2300)"
            )
        if (
            self.source_row_count is not None
            and self.target_row_count is not None
            and self.diff_count is not None
            and self.diff_count != self.source_row_count - self.target_row_count
        ):
            raise ValueError("diff_count phải bằng source_row_count - target_row_count")
        if self.state == "gold_success":
            if self.source_row_count is None or self.target_row_count is None:
                raise ValueError("gold_success yêu cầu đủ source/target row count")
            if self.source_row_count != self.target_row_count or self.diff_count not in (None, 0):
                raise ValueError("gold_success chỉ hợp lệ khi source và target khớp")
            if not self.table_count or not self.column_count:
                raise ValueError("gold_success yêu cầu table_count và column_count")
            if not self.details.get("target_database"):
                raise ValueError("gold_success yêu cầu details.target_database")
            if not self.details.get("source_code"):
                raise ValueError("gold_success yêu cầu details.source_code")
        return self


class SnapshotFileResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    snapshot_id: UUID
    source_table: str
    file_name: str
    size_bytes: Optional[int] = None
    modified_at: Optional[datetime] = None
    row_count: Optional[int] = None
    column_count: Optional[int] = None
    state: str
    error_message: Optional[str] = None
    details: dict[str, Any] = Field(default_factory=dict, validation_alias="file_metadata")
    created_at: datetime
    updated_at: datetime


class SnapshotResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    pipeline_id: UUID
    snapshot_key: str
    window: str
    source_path: str
    state: str
    manifest_hash: Optional[str] = None
    schema_hash: Optional[str] = None
    table_count: Optional[int] = None
    column_count: Optional[int] = None
    source_row_count: Optional[int] = None
    target_row_count: Optional[int] = None
    diff_count: Optional[int] = None
    dq_error_count: Optional[int] = None
    observed_at: datetime
    ready_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    details: dict[str, Any] = Field(default_factory=dict, validation_alias="snapshot_metadata")
    files: list[SnapshotFileResponse] = Field(default_factory=list)
    created_at: datetime
    updated_at: datetime


class SnapshotListResponse(BaseModel):
    items: list[SnapshotResponse]
    total: int


class SnapshotSummaryResponse(BaseModel):
    pipeline_id: UUID
    operating_mode: Literal["direct"] = "direct"
    execution_owner: Literal["dataplatform_worker_97"] = "dataplatform_worker_97"
    loader: Literal["direct_ssh"] = "direct_ssh"
    target_database: str
    raw_database: Optional[str] = None
    raw_table_name_mode: Literal["isolated", "legacy"] = "isolated"
    source_code: str
    total: int
    by_state: dict[str, int]
    connection_ready: bool
    connection_status: str
    telegram_ready: bool
    latest_run: Optional["SnapshotLatestRunResponse"] = None
    latest: Optional[SnapshotResponse] = None


class SnapshotLatestRunResponse(BaseModel):
    id: UUID
    run_number: int
    status: str
    triggered_by: str
    started_at: Optional[datetime] = None
    finished_at: Optional[datetime] = None
    heartbeat_at: Optional[datetime] = None
    elapsed_seconds: int = 0
    records_per_second: float = 0
    rows_read: int = 0
    rows_written: int = 0
    rows_errored: int = 0
    total_tables: int = 0
    tables_succeeded: int = 0
    tables_failed: int = 0
    error_message: Optional[str] = None
    details: dict[str, Any] = Field(default_factory=dict)


class SnapshotRunRequest(BaseModel):
    """Manual run. Empty snapshot_key means latest folder on the SSH source."""

    snapshot_key: Optional[str] = Field(None, min_length=15, max_length=15)
    force: bool = False
    source_tables: list[str] = Field(default_factory=list, max_length=100)

    @field_validator("snapshot_key")
    @classmethod
    def _check_optional_key(cls, value: Optional[str]) -> Optional[str]:
        if value is not None and not SNAPSHOT_KEY_RE.fullmatch(value):
            raise ValueError("snapshot_key phải có dạng YYYYMMDD_HHMMSS")
        return value

    @field_validator("source_tables")
    @classmethod
    def _check_source_tables(cls, value: list[str]) -> list[str]:
        cleaned: list[str] = []
        seen: set[str] = set()
        for raw in value:
            table = raw.strip()
            if not SINGLESTORE_IDENT_RE.fullmatch(table) or len(table) > 64:
                raise ValueError(f"Tên bảng nguồn không hợp lệ: {raw!r}")
            folded = table.casefold()
            if folded not in seen:
                seen.add(folded)
                cleaned.append(table)
        return cleaned

    @model_validator(mode="after")
    def _partial_retry_requires_snapshot(self) -> "SnapshotRunRequest":
        if self.source_tables and not self.snapshot_key:
            raise ValueError("Chạy lại từng file yêu cầu snapshot_key cụ thể")
        return self


class SnapshotRunResponse(BaseModel):
    queued: Literal[True] = True
    job_id: str
    message: str
