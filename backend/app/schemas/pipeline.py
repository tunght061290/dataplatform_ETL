"""Pipeline Pydantic schemas — M2 Ingestion (Phase 3.1b).

Khớp model `app.models.pipeline.Pipeline` + endpoint contract `docs/03_RBAC_VA_API_CONTRACT.md`
M2 Pipelines.

QUY TẮC:
- M2-B chỉ làm CRUD record. Side-effect Generate SeaTunnel/dbt sẽ thêm ở M2-C.
- D-022: `sync_mode='cdc'` → API 400 (defer v2.0).
"""
from datetime import datetime
from decimal import Decimal
from typing import Any, Optional
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator, field_serializer

from app.core.config import settings
from app.schemas.snapshot import SnapshotPipelineConfig
from app.services.batch_schedule import validate_cron

# ─── Enums (raw set — Pydantic v2 Literal cũng dùng được, dùng set để dễ extend) ──
SYNC_MODES_SUPPORTED = {"full_load", "incremental"}  # 'cdc' defer v2.0 (D-022)
SYNC_MODES_ALL = {"full_load", "incremental", "cdc"}
# [D-056 Phase 2 / 2026-05-14] Delete handling enum.
# - none: bỏ qua signal delete.
# - soft: propagate cột is_deleted/deleted_at sang sink (giữ row, flag).
# - hard: DELETE statement ở sink (CHƯA implement codegen — defer Phase 3;
#   validator dưới hiện chấp nhận giá trị nhưng codegen sẽ raise).
DELETE_HANDLINGS = {"none", "soft", "hard"}
DELETE_HANDLINGS_IMPLEMENTED = {"none", "soft"}
# Batch JDBC is fail-fast. ``skip_row`` would create silent data loss and
# sink-level retries can replay an unknown commit. Recovery is an explicit,
# auditable table rerun (TRUNCATE+reload or incremental tail cleanup).
ERROR_HANDLINGS = {"abort_job"}
SCHEDULE_TYPES = {"manual", "cron", "event"}
STATUSES = {"draft", "active", "inactive"}
TRIGGERED_BYS = {"schedule", "manual", "event"}
RUN_STATUSES = {
    "queued",
    "pending",
    "running",
    "success",
    "failed",
    "canceling",
    "canceled",
    "partial_success",  # D-028 multi-table: 1+ table failed, 1+ table success
    # [M1a Source Readiness] Pipeline đang block ở readiness op chờ source
    # publish flag. Transient state — sau khi pass → "running"; nếu timeout
    # → "failed" (RC-3: không auto-retry). UI render icon đồng hồ cát.
    "waiting_source",
}

def _ingest_namespace() -> str:
    from app.core.lake_namespaces import ingest_namespace

    return ingest_namespace()


# Tên SQL identifier hợp lệ cho sink_table / sink_schema (an toàn khi nhúng template)
_SAFE_IDENT_MAX = 63

# [P2-2 / 2026-05-28] SQL reserved keyword blocklist cho sink_schema /
# sink_table / FieldMapping.sink. SeaTunnel + StarRocks + Iceberg đều
# có engine quoting riêng — dùng reserved word làm identifier có thể work
# trên StarRocks nhưng break ở DuckDB executor hoặc ngược lại. Reject sớm
# tại schema để dropdown UI không bao giờ accept. Lowercase compare.
_SQL_RESERVED = frozenset({
    "select", "from", "where", "join", "inner", "outer", "left", "right",
    "on", "group", "by", "order", "having", "limit", "offset", "union",
    "all", "distinct", "as", "and", "or", "not", "in", "exists", "is",
    "null", "true", "false", "case", "when", "then", "else", "end",
    "insert", "into", "values", "update", "set", "delete", "create",
    "table", "view", "drop", "alter", "rename", "add", "column", "index",
    "primary", "key", "foreign", "references", "default", "check",
    "constraint", "unique", "database", "schema", "grant", "revoke",
    "begin", "commit", "rollback", "transaction", "user", "role",
})


def _validate_ident(v: str, *, field_name: str) -> str:
    """Postgres identifier hợp lệ: bắt đầu chữ/_, chứa chữ/số/_, max 63 ký tự."""
    import re

    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v):
        raise ValueError(
            f"{field_name} phải là identifier hợp lệ (chữ/số/_ không space, không bắt đầu bằng số)"
        )
    if len(v) > _SAFE_IDENT_MAX:
        raise ValueError(f"{field_name} tối đa {_SAFE_IDENT_MAX} ký tự")
    # [P2-2 / 2026-05-28] Reject SQL reserved keywords (case-insensitive).
    if v.lower() in _SQL_RESERVED:
        raise ValueError(
            f"{field_name}='{v}' là SQL reserved keyword — đổi sang tên khác "
            f"(ví dụ thêm prefix/suffix). Reserved word có thể break truy vấn "
            f"trên một số engine."
        )
    return v


def _validate_reader_budget(v: Optional[int], *, field_name: str) -> Optional[int]:
    """Apply the deploy-time source reader ceiling to create and update APIs."""
    if v is not None and v > settings.BATCH_SOURCE_MAX_READER_BUDGET:
        raise ValueError(
            f"{field_name} vượt trần hệ thống "
            f"{settings.BATCH_SOURCE_MAX_READER_BUDGET}"
        )
    return v


# ─── Field mapping ───────────────────────────────────────────────────────
class FieldMapping(BaseModel):
    """1 dòng map từ source column → sink column với optional transform.

    transform: NONE | CAST | HASH | UPPER | LOWER | TRIM | CUSTOM
    transform_config: tham số phụ (vd CAST={"type":"NUMERIC(12,2)"}).
    """

    source: str = Field(..., min_length=1, max_length=255)
    sink: str = Field(..., min_length=1, max_length=255)
    transform: str = Field(default="NONE", max_length=20)
    transform_config: Optional[dict[str, Any]] = None
    # [081 / 2026-06-10] SeaTunnel column type — BẮT BUỘC với file/rest_api source
    # (CSV/JSON/Http KHÔNG có type info, user phải khai báo schema ở wizard).
    # JDBC source bỏ trống (schema lấy từ source DB metadata). Giá trị hợp lệ:
    # string/boolean/tinyint/smallint/int/bigint/float/double/decimal(p,s)/
    # date/time/timestamp/bytes (SeaTunnel SeaTunnelDataType names).
    col_type: Optional[str] = Field(default=None, max_length=64)

    @field_validator("sink")
    @classmethod
    def _check_sink(cls, v: str) -> str:
        return _validate_ident(v, field_name="field_mappings[].sink")


# ─── PipelineTable (D-028 multi-table) ────────────────────────────────────
class NumericProfileOverride(BaseModel):
    """Explicit DECIMAL contract for one Oracle bare NUMBER/FLOAT column."""

    p: int = Field(..., ge=1, le=38)
    s: int = Field(..., ge=0, le=38)
    rounding_accepted: bool = False

    @model_validator(mode="after")
    def _scale_fits_precision(self) -> "NumericProfileOverride":
        if self.s > self.p:
            raise ValueError("numeric override yêu cầu scale <= precision")
        return self


class PipelineTableCreate(BaseModel):
    """1 bảng trong multi-table pipeline.

    Pipeline-level fields (source_connection_id, sink_database, schedule, ...)
    KHÔNG có ở đây — chỉ thuộc về parent Pipeline. Validation share connection
    + sink_database làm ở service layer (Phase 3.5b).
    """

    source_schema: Optional[str] = Field(None, max_length=255)
    source_table: str = Field(..., min_length=1, max_length=255)
    sink_table: str = Field(..., min_length=1, max_length=255)
    field_mappings: list[FieldMapping] = Field(default_factory=list)
    where_filter: Optional[str] = Field(None, max_length=5000)
    # Optional per-table reader policy.  NULL inherits the parent pipeline;
    # setting both fields enables a fixed JDBC range split for this table only.
    partition_column: Optional[str] = Field(None, max_length=255)
    reader_parallelism: Optional[int] = Field(None, ge=1, le=32)
    partition_splits: Optional[int] = Field(None, ge=1, le=10_000)
    partition_lower_bound: Optional[str] = Field(None, max_length=100)
    partition_upper_bound: Optional[str] = Field(None, max_length=100)
    # Discrete partition domain — literal list (`1-67`) or a discovery SELECT.
    # Turns the table into one reader per bucket whose predicate lives inside
    # the source query. See app/services/codegen/partition_values.py.
    partition_values: Optional[str] = Field(None, max_length=20_000)
    # Read split policy: None/'auto' = the platform picks per source type,
    # 'off' = keep the existing partition/column read for this table.
    read_split_mode: Optional[str] = Field(None, max_length=16)
    # Optional operator override for Oracle bare NUMBER/FLOAT columns.  This
    # is deliberately an advanced API field (the normal wizard stays simple).
    # Values are merged into numeric_profile with origin="business" and are
    # therefore never overwritten by automatic profiling.
    numeric_overrides: Optional[dict[str, "NumericProfileOverride"]] = None
    watermark_column: Optional[str] = Field(None, max_length=255)
    # [2026-06-11] Mốc bắt đầu incremental (xem PipelineTable.watermark_initial).
    # Chỉ áp lần chạy ĐẦU (chưa có run watermark): WHERE `wm_col >= initial`.
    # None/'' = full lần đầu. Chỉ có nghĩa khi sync_mode='incremental'.
    watermark_initial: Optional[str] = Field(None, max_length=255)
    # UI semantic persisted per table. `date_key` nghĩa là cột số/chuỗi có
    # vẻ lưu ngày/kỳ nhưng cần operator xác nhận YYYYMMDD hay YYYYMM.
    watermark_value_kind: Optional[str] = Field(None, max_length=32)
    # [D-056 / 2026-05-14] Per-table sync_mode (Smart Auto Incremental).
    # None → service fill từ pipeline-level sync_mode (backward compat).
    sync_mode: Optional[str] = Field(None, max_length=20)
    # [D-056 Phase 2 / 2026-05-14] Per-row DELETE handling. Default 'none'.
    # Chỉ có nghĩa khi sync_mode='incremental'; service raise nếu set ở
    # full_load. 'hard' chấp nhận ở schema nhưng codegen từ chối (defer P3).
    delete_handling: Optional[str] = Field(None, max_length=20)
    ordinal: int = Field(default=0, ge=0, le=10_000)
    # [OpenSpec 011] Several source tables into this one target (provinces ×
    # months). See app/services/source_set/config.py. When set, the source
    # columns above describe the set (``source_table`` = its label) and the
    # months come from the set, not from a watermark.
    source_set: Optional[dict[str, Any]] = None

    @field_validator("sink_table")
    @classmethod
    def _check_sink_table(cls, v: str) -> str:
        return _validate_ident(v, field_name="tables[].sink_table")

    @field_validator("source_set")
    @classmethod
    def _check_source_set(cls, v: Optional[dict[str, Any]]) -> Optional[dict[str, Any]]:
        if v is None:
            return None
        from app.services.source_set.config import parse_config

        return parse_config(v).model_dump(exclude_none=True)

    @model_validator(mode="after")
    def _source_set_shape(self):
        if self.source_set is None:
            return self
        if self.watermark_column or self.watermark_initial or self.partition_values or self.where_filter:
            raise ValueError(
                "Bảng gộp nhiều nguồn tự chọn kỳ và thành viên: bỏ cột mốc, mốc bắt đầu, "
                "giá trị phân vùng và bộ lọc nguồn."
            )
        from app.services.source_set.config import parse_config

        cfg = parse_config(self.source_set)
        self.source_schema = None
        self.source_table = cfg.label[:255]
        self.sync_mode = "incremental" if cfg.kind == "periodic" else "full_load"
        self.field_mappings = []
        return self

    @field_validator("numeric_overrides")
    @classmethod
    def _check_numeric_override_columns(
        cls, v: Optional[dict[str, "NumericProfileOverride"]]
    ) -> Optional[dict[str, "NumericProfileOverride"]]:
        if v is None:
            return None
        if len(v) > 200:
            raise ValueError("tables[].numeric_overrides tối đa 200 cột")
        for column in v:
            _validate_ident(column, field_name="tables[].numeric_overrides column")
        return v

    @field_validator("partition_lower_bound", "partition_upper_bound")
    @classmethod
    def _check_partition_bound(cls, v: Optional[str]) -> Optional[str]:
        if v is None or not str(v).strip():
            return None
        value = str(v).strip()
        try:
            Decimal(value)
        except Exception as exc:
            raise ValueError("partition bound phải là một số hợp lệ") from exc
        return value

    @field_validator("reader_parallelism")
    @classmethod
    def _check_reader_parallelism_policy(cls, v: Optional[int]) -> Optional[int]:
        return _validate_reader_budget(v, field_name="reader_parallelism")

    @field_validator("read_split_mode")
    @classmethod
    def _check_read_split_mode(cls, v: Optional[str]) -> Optional[str]:
        if v in (None, "", "auto"):
            return None
        if v != "off":
            raise ValueError("read_split_mode phải là 'auto' hoặc 'off'")
        return v

    @field_validator("partition_values")
    @classmethod
    def _check_partition_values(cls, v: Optional[str]) -> Optional[str]:
        """Reject a malformed domain at save time, not on the nightly run."""
        from app.services.codegen.partition_values import normalize_declaration

        return normalize_declaration(v)

    @model_validator(mode="after")
    def _check_partition_bounds_pair(self):
        lo = self.partition_lower_bound
        hi = self.partition_upper_bound
        if (lo is None) != (hi is None):
            raise ValueError(
                "partition_lower_bound và partition_upper_bound phải được đặt cùng nhau"
            )
        if lo is not None and Decimal(lo) > Decimal(hi):
            raise ValueError("partition_lower_bound không được lớn hơn upper bound")
        if (lo is not None or hi is not None) and not self.partition_column:
            raise ValueError("partition bounds yêu cầu partition_column")
        if self.partition_splits is not None and not self.partition_column:
            raise ValueError("partition_splits yêu cầu partition_column")
        if self.partition_values is not None:
            if not self.partition_column and self.partition_values != "auto:segments":
                raise ValueError(
                    "partition_values yêu cầu partition_column (cột phân vùng)"
                )
            # The two are different reader strategies for the same column:
            # bounds drive SeaTunnel's range splitter, a value domain replaces
            # it. Accepting both would silently ignore one of them.
            if lo is not None or hi is not None or self.partition_splits is not None:
                raise ValueError(
                    "partition_values (chia theo danh sách giá trị) không dùng "
                    "chung với partition_lower_bound/upper_bound/partition_splits "
                    "(chia theo khoảng số). Chọn một trong hai."
                )
        return self

    @field_validator("watermark_initial")
    @classmethod
    def _check_watermark_initial(cls, v: Optional[str]) -> Optional[str]:
        """[2026-06-23] Literal | Jinja point | Jinja range (`lo..hi`).
        Render thử với run_date=today để fail-fast cú pháp sai."""
        if v is None or v == "":
            return v
        from app.services.watermark_template import (
            is_dynamic_watermark,
            parse_watermark_window,
            render_watermark,
        )
        from app.templating.sql_render import SqlRenderError
        try:
            rng = parse_watermark_window(v)
        except (SqlRenderError, ValueError) as e:
            raise ValueError(
                f"Biểu thức watermark_initial không hợp lệ: {e}"
            )
        if rng is None and is_dynamic_watermark(v):
            try:
                render_watermark(v)
            except (SqlRenderError, ValueError) as e:
                raise ValueError(
                    f"Biểu thức watermark_initial không hợp lệ: {e}"
                )
        return v

    @field_validator("watermark_value_kind")
    @classmethod
    def _check_watermark_value_kind(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return v
        allowed = {
            "yyyymmdd",
            "yyyymm",
            "iso_date",
            "iso_datetime",
            "integer",
            "number",
            "date_key",
            "unknown",
        }
        if v not in allowed:
            raise ValueError(
                f"watermark_value_kind phải thuộc {sorted(allowed)}"
            )
        return v

    @field_validator("sync_mode")
    @classmethod
    def _check_per_table_sync_mode(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return v
        if v not in SYNC_MODES_SUPPORTED:
            raise ValueError(
                f"tables[].sync_mode phải thuộc {sorted(SYNC_MODES_SUPPORTED)}"
            )
        return v

    @field_validator("delete_handling")
    @classmethod
    def _check_delete_handling(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return v
        if v not in DELETE_HANDLINGS:
            raise ValueError(
                f"tables[].delete_handling phải thuộc {sorted(DELETE_HANDLINGS)}"
            )
        return v


class PipelineTableResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    pipeline_id: UUID
    source_schema: Optional[str] = None
    source_table: str
    sink_table: str
    field_mappings: list[dict[str, Any]] = Field(default_factory=list)
    where_filter: Optional[str] = None
    partition_column: Optional[str] = None
    reader_parallelism: Optional[int] = None
    partition_splits: Optional[int] = None
    partition_lower_bound: Optional[str] = None
    partition_upper_bound: Optional[str] = None
    partition_values: Optional[str] = None
    read_split_mode: Optional[str] = None
    watermark_column: Optional[str] = None
    # [2026-06-11] Mốc bắt đầu incremental (xem PipelineTable.watermark_initial).
    watermark_initial: Optional[str] = None
    watermark_value_kind: Optional[str] = None
    # [D-056] Per-table sync_mode (default 'full_load' cho row backfilled).
    sync_mode: str = "full_load"
    # [D-056 Phase 2] Per-row delete handling (default 'none').
    delete_handling: str = "none"
    # Physical SingleStore target is `<sink_table>_vN` when N > 1. Expose it
    # so schema-drift review can tell the operator exactly where the accepted
    # full-load schema will land while the previous table remains intact.
    sink_version: int = 1
    # Read-only effective profile.  Exposing it makes advanced overrides and
    # periodic review state auditable without adding wizard complexity.
    numeric_profile: Optional[dict[str, Any]] = None
    # [OpenSpec 011] Set configuration and what running it taught.
    source_set: Optional[dict[str, Any]] = None
    source_set_state: Optional[dict[str, Any]] = None
    ordinal: int
    created_at: datetime


class BatchSchemaDriftChangeResponse(BaseModel):
    """One current source-schema change awaiting an operator decision."""

    table_id: UUID
    source_schema: Optional[str] = None
    source_table: str
    sink_table: str
    physical_sink_table: str
    sync_mode: str
    change_type: str
    column_name: str
    severity: str
    from_type: Optional[str] = None
    to_type: Optional[str] = None
    message: str


class BatchSchemaDriftReviewResponse(BaseModel):
    pipeline_id: UUID
    has_pending: bool
    pipeline_status: str
    checked_at: Optional[datetime] = None
    fingerprint: Optional[str] = None
    changes: list[BatchSchemaDriftChangeResponse] = Field(default_factory=list)
    can_accept: bool = False
    blockers: list[str] = Field(default_factory=list)
    versioned_targets: list[str] = Field(default_factory=list)
    requires_rebuild: bool = False
    rebuild_run_id: Optional[UUID] = None
    rebuild_run_status: Optional[str] = None
    message: str


class BatchSchemaDriftAcceptRequest(BaseModel):
    # Optimistic concurrency guard: the source can change again while the
    # review dialog is open. Acceptance is valid only for the schema reviewed.
    fingerprint: str = Field(..., min_length=64, max_length=64)


class PipelineTableRunResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    run_id: UUID
    pipeline_table_id: Optional[UUID] = None
    source_schema: Optional[str] = None
    source_table: str
    sink_table: str
    ordinal: int
    status: str
    rows_read: int = 0
    rows_written: int = 0
    rows_errored: int = 0
    bytes_read: Optional[int] = None
    bytes_written: Optional[int] = None
    duration_seconds: Optional[int] = None
    started_at: Optional[datetime] = None
    finished_at: Optional[datetime] = None
    error_message: Optional[str] = None
    created_at: datetime

    @field_serializer("error_message")
    def _readable_error(self, value):
        from app.services.batch_failure import batch_error_message
        return batch_error_message(value)



# ─── Source Selector (D-033 lazy expand, Phase 3.6.1) ───────────────────
SOURCE_SELECTOR_MODES = {"explicit", "pattern", "schema_all"}


class SourceSelector(BaseModel):
    """Lazy source selector — expand tại trigger thay vì create-time.

    - `explicit` (default): bỏ qua selector, dùng `pipeline_tables` rows
      đã persist ở create-time. `schema_name/pattern/exclude` ignored.
    - `pattern`: query `source_table_cache` lấy bảng match glob trong
      `schema_name`. Required: schema_name + pattern.
    - `schema_all`: lấy mọi bảng trong `schema_name` của cache. Required:
      schema_name.

    Glob: `*` → SQL `%`, `?` → `_`. Excludes apply sau, AND-NOT-LIKE.
    """

    mode: str = Field(default="explicit", max_length=20)
    schema_name: Optional[str] = Field(None, max_length=255)
    pattern: Optional[str] = Field(None, max_length=255)
    exclude: list[str] = Field(default_factory=list, max_length=50)

    @field_validator("mode")
    @classmethod
    def _check_mode(cls, v: str) -> str:
        if v not in SOURCE_SELECTOR_MODES:
            raise ValueError(
                f"source_selector.mode phải thuộc {sorted(SOURCE_SELECTOR_MODES)}"
            )
        return v

    @model_validator(mode="after")
    def _check_required(self) -> "SourceSelector":
        if self.mode == "pattern":
            if not (self.schema_name and self.pattern):
                raise ValueError(
                    "source_selector mode='pattern' cần `schema_name` + `pattern`"
                )
        elif self.mode == "schema_all":
            if not self.schema_name:
                raise ValueError(
                    "source_selector mode='schema_all' cần `schema_name`"
                )
        return self


# ─── Pipeline ────────────────────────────────────────────────────────────
class SchedulePreviewRequest(BaseModel):
    cron_expression: str = Field(..., max_length=100)
    _validate_cron = field_validator("cron_expression")(validate_cron)


class PipelineCreate(BaseModel):
    _validate_cron = field_validator("cron_expression")(validate_cron)
    name: str = Field(..., min_length=1, max_length=200)
    description: Optional[str] = Field(None, max_length=1000)

    # Source
    source_connection_id: UUID
    source_schema: Optional[str] = Field(None, max_length=255)
    # D-028: Optional khi `tables` cung cấp (multi-table). Validator dưới sẽ
    # yêu cầu source_table khi tables rỗng.
    source_table: Optional[str] = Field(None, min_length=1, max_length=255)

    # [P0-A / 2026-05-28] ADR-014 medallion 2-layer (mig 072 / 2026-05-27):
    # bronze+silver+gold ĐÃ DROP, namespace duy nhất cho batch ingest = `raw`.
    # Trước đây default "bronze" → user không set sink_database sẽ vào
    # namespace không tồn tại trong Lakekeeper. Khớp với CdcPipelineCreate
    # (cdc.py:74) cùng namespace.
    # 2026-09-27: the default follows LAKE_INGEST_NAMESPACE (`raw_daily`
    # on the Lake) instead of the literal `raw`.
    sink_database: str = Field(default_factory=_ingest_namespace, max_length=255)
    sink_schema: str = Field(default_factory=_ingest_namespace, max_length=255)
    sink_table: Optional[str] = Field(None, min_length=1, max_length=255)

    # Sync
    sync_mode: str = Field(default="full_load")
    watermark_column: Optional[str] = Field(None, max_length=255)

    # Mapping + filter
    field_mappings: list[FieldMapping] = Field(default_factory=list)
    where_filter: Optional[str] = Field(None, max_length=5000)
    batch_size: int = Field(default=10_000, ge=1, le=1_000_000)
    partition_column: Optional[str] = Field(None, max_length=255)
    parallelism: int = Field(
        default_factory=lambda: settings.BATCH_SOURCE_DEFAULT_READER_BUDGET,
        ge=1,
        le=32,
    )
    error_handling: str = Field(default="abort_job")

    # Schedule
    schedule_type: str = Field(default="manual")
    cron_expression: Optional[str] = Field(None, max_length=100)
    depends_on_pipeline_id: Optional[UUID] = None

    # D-028 multi-table: nếu cung cấp `tables`, service chuyển sang multi-mode
    # và bỏ qua field root `source_schema/source_table/sink_table/
    # field_mappings/where_filter/watermark_column`. Validate share
    # source_connection + sink_database làm ở service.
    tables: Optional[list[PipelineTableCreate]] = None

    # D-033 Phase 3.6.1: optional, default `{mode:'explicit'}` ở service nếu None.
    # Khi mode != 'explicit' → service KHÔNG yêu cầu `tables` / root
    # source_table; expand tại trigger qua `source_table_cache`.
    source_selector: Optional[SourceSelector] = None

    # [D-038 Phase 3.7b] Wizard v2 mapping config — see model docstring.
    # Shape lỏng (dict) vì wizard có thể không gửi đầy đủ; service tự fill
    # defaults. Không có pydantic inner-shape validation để tránh khoá cứng
    # UI khi user typing nửa chừng rule trong live preview.
    mapping_rules: Optional[dict[str, Any]] = None

    # HRM timestamp-folder integration. Presence selects the dedicated
    # direct HRM path in PipelineService: no SeaTunnel table rows/codegen.
    snapshot_config: Optional[SnapshotPipelineConfig] = None

    # ─── validators ──────────────────────────────────────────────────────
    @field_validator("parallelism")
    @classmethod
    def _check_parallelism_policy(cls, v: int) -> int:
        return int(_validate_reader_budget(v, field_name="parallelism") or 1)

    @field_validator("sync_mode")
    @classmethod
    def _check_sync_mode(cls, v: str) -> str:
        # D-022: 'cdc' khai báo trong schema nhưng API trả 422 ngay tại Pydantic
        # để FE thấy rõ "chưa hỗ trợ" thay vì 400 generic.
        if v not in SYNC_MODES_ALL:
            raise ValueError(f"sync_mode phải thuộc {sorted(SYNC_MODES_ALL)}")
        if v == "cdc":
            raise ValueError("sync_mode='cdc' chưa hỗ trợ — defer v2.0 (D-022)")
        return v

    @field_validator("error_handling")
    @classmethod
    def _check_err(cls, v: str) -> str:
        if v not in ERROR_HANDLINGS:
            raise ValueError(f"error_handling phải thuộc {sorted(ERROR_HANDLINGS)}")
        return v

    @field_validator("schedule_type")
    @classmethod
    def _check_sched(cls, v: str) -> str:
        if v not in SCHEDULE_TYPES:
            raise ValueError(f"schedule_type phải thuộc {sorted(SCHEDULE_TYPES)}")
        return v

    @field_validator("sink_schema")
    @classmethod
    def _check_sink_schema(cls, v: str) -> str:
        return _validate_ident(v, field_name="sink_schema")

    @field_validator("sink_table")
    @classmethod
    def _check_sink_table(cls, v: Optional[str]) -> Optional[str]:
        return _validate_ident(v, field_name="sink_table") if v is not None else v

    @model_validator(mode="after")
    def _check_tables_or_root(self) -> "PipelineCreate":
        """D-028 + D-033: 3 source paths
        1. `source_selector.mode ∈ {pattern, schema_all}` → expand tại trigger,
           không cần `tables` / root `source_table` ở create-time. Incremental
           cấm (cùng lý do multi-table incremental defer).
        2. `tables` non-empty → multi-table explicit (D-028).
        3. Root `source_table` + `sink_table` → single-table legacy.
        """
        if self.snapshot_config is not None:
            return self
        selector_mode = self.source_selector.mode if self.source_selector else "explicit"
        if selector_mode in ("pattern", "schema_all"):
            if self.sync_mode == "incremental":
                raise ValueError(
                    "source_selector mode='pattern'/'schema_all' không hỗ trợ "
                    "sync_mode='incremental' — defer v3.0."
                )
            # Tables/root optional khi dùng selector lazy.
            return self
        if self.tables:
            if len(self.tables) == 0:
                raise ValueError("tables không được rỗng")
            sinks = [t.sink_table for t in self.tables]
            if len(set(sinks)) != len(sinks):
                raise ValueError(
                    "tables[].sink_table phải duy nhất trong cùng pipeline"
                )
            # [D-056 / 2026-05-14] Multi-table incremental allowed — per-table
            # sync_mode + watermark trên `pipeline_tables`. Validate watermark
            # required cho mọi row sync_mode='incremental' (whether explicit
            # hoặc fall back về pipeline-level).
            effective_mode = self.sync_mode
            for t in self.tables:
                row_mode = t.sync_mode or effective_mode
                # [OpenSpec 011] A source set's month is in its table names.
                if row_mode == "incremental" and not t.watermark_column and not t.source_set:
                    raise ValueError(
                        f"tables[{t.ordinal}] sync_mode='incremental' yêu cầu "
                        f"watermark_column (source_table={t.source_table!r})"
                    )
            return self
        # Single-table legacy path
        if not self.source_table or not self.sink_table:
            raise ValueError(
                "Phải cung cấp HOẶC `source_selector` (mode='pattern'|"
                "'schema_all'), HOẶC `tables: [...]`, HOẶC root "
                "`source_table` + `sink_table`"
            )
        return self


class PipelineUpdate(BaseModel):
    """PATCH/PUT update — tất cả field optional. Service sẽ chặn update khi status='active'."""

    expected_version: Optional[int] = Field(None, ge=1)
    _validate_cron = field_validator("cron_expression")(validate_cron)

    name: Optional[str] = Field(None, min_length=1, max_length=200)
    description: Optional[str] = Field(None, max_length=1000)
    source_connection_id: Optional[UUID] = None
    source_schema: Optional[str] = Field(None, max_length=255)
    source_table: Optional[str] = Field(None, min_length=1, max_length=255)
    sink_database: Optional[str] = Field(None, max_length=255)
    sink_schema: Optional[str] = Field(None, max_length=255)
    sink_table: Optional[str] = Field(None, min_length=1, max_length=255)
    sync_mode: Optional[str] = None
    watermark_column: Optional[str] = Field(None, max_length=255)
    field_mappings: Optional[list[FieldMapping]] = None
    where_filter: Optional[str] = Field(None, max_length=5000)
    batch_size: Optional[int] = Field(None, ge=1, le=1_000_000)
    partition_column: Optional[str] = Field(None, max_length=255)
    parallelism: Optional[int] = Field(None, ge=1, le=32)
    error_handling: Optional[str] = None
    schedule_type: Optional[str] = None
    cron_expression: Optional[str] = Field(None, max_length=100)
    depends_on_pipeline_id: Optional[UUID] = None
    status: Optional[str] = None  # admin/de manual toggle 'active' ↔ 'inactive'
    # D-028: replace toàn bộ pipeline_tables nếu cung cấp.
    tables: Optional[list[PipelineTableCreate]] = None
    # D-033 Phase 3.6.1: replace source_selector. Khi mode='explicit' →
    # selector inert, dùng `tables`/root field như cũ.
    source_selector: Optional[SourceSelector] = None
    # [D-038 Phase 3.7b] Wizard v2 mapping config — replace whole dict.
    mapping_rules: Optional[dict[str, Any]] = None
    snapshot_config: Optional[SnapshotPipelineConfig] = None

    # [I2 Reconciliation v1.1 / 2026-05-19] Opt-in Camp B verify config.
    # Validation is performed at service layer via reconciliation_validator
    # (sqlglot AST) because validator depends on additional rules (multi-
    # statement reject, alien bind reject) that don't fit Field constraints.
    reconciliation_enabled: Optional[bool] = None
    count_source_sql: Optional[str] = Field(None, max_length=5000)
    count_condition: Optional[str] = Field(None, max_length=2000)
    # [2026-06-16 DEPRECATED] reconciliation_cron — field giữ trong DB +
    # schema cho back-compat (rows cũ có thể đã set). UI đã ẨN field,
    # sensor IGNORE giá trị. CDC dùng cadence GLOBAL duy nhất
    # (`settings.CDC_RECON_CADENCE_MINUTES`); Batch event-driven 5p. Học
    # theo Fivetran/Airbyte/DMS — cadence ở mức platform, không per-pipeline.
    # Validator vẫn giữ để API PATCH cũ không phá hỏng client cũ.
    reconciliation_cron: Optional[str] = Field(None, max_length=100)
    # [2026-06-16] Tên field giữ `_seconds` cho backward compatibility với
    # rows DB cũ. Thực chất so sánh SỐ DÒNG chênh (xem
    # reconciliation_service._classify_full: `abs(src.count - dest.count) <= tol`).
    # UI label đã đổi thành "số dòng" để match implementation.
    cdc_tolerance_seconds: Optional[int] = Field(None, ge=0, le=86400)

    @field_validator("parallelism")
    @classmethod
    def _check_parallelism_policy(cls, v: Optional[int]) -> Optional[int]:
        return _validate_reader_budget(v, field_name="parallelism")

    @field_validator("reconciliation_cron")
    @classmethod
    def _check_recon_cron(cls, v: Optional[str]) -> Optional[str]:
        if v is None or not v.strip():
            return None  # normalize empty → None
        v = v.strip()
        try:
            from croniter import croniter as _cr
            if not _cr.is_valid(v):
                raise ValueError(
                    f"reconciliation_cron không phải cron hợp lệ: '{v}'. "
                    "Ví dụ: '*/15 * * * *' (15p), '0 */1 * * *' (đầu mỗi giờ), "
                    "'0 6 * * *' (6h sáng mỗi ngày)."
                )
        except ImportError:
            # croniter chưa có — bypass validation (sensor cũng sẽ ignore).
            pass
        return v

    @field_validator("sync_mode")
    @classmethod
    def _check_sync_mode(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return v
        if v not in SYNC_MODES_ALL:
            raise ValueError(f"sync_mode phải thuộc {sorted(SYNC_MODES_ALL)}")
        if v == "cdc":
            raise ValueError("sync_mode='cdc' chưa hỗ trợ — defer v2.0 (D-022)")
        return v

    @field_validator("error_handling")
    @classmethod
    def _check_err(cls, v: Optional[str]) -> Optional[str]:
        if v is not None and v not in ERROR_HANDLINGS:
            raise ValueError(f"error_handling phải thuộc {sorted(ERROR_HANDLINGS)}")
        return v

    @field_validator("schedule_type")
    @classmethod
    def _check_sched(cls, v: Optional[str]) -> Optional[str]:
        if v is not None and v not in SCHEDULE_TYPES:
            raise ValueError(f"schedule_type phải thuộc {sorted(SCHEDULE_TYPES)}")
        return v

    @field_validator("status")
    @classmethod
    def _check_status(cls, v: Optional[str]) -> Optional[str]:
        if v is not None and v not in STATUSES:
            raise ValueError(f"status phải thuộc {sorted(STATUSES)}")
        return v

    @field_validator("sink_schema")
    @classmethod
    def _check_sink_schema(cls, v: Optional[str]) -> Optional[str]:
        return _validate_ident(v, field_name="sink_schema") if v is not None else v

    @field_validator("sink_table")
    @classmethod
    def _check_sink_table(cls, v: Optional[str]) -> Optional[str]:
        return _validate_ident(v, field_name="sink_table") if v is not None else v


# [SEC 2026-06-02] `seatunnel_job_config` lưu HOCON ĐÃ render. DB password
# nguồn/đích dùng placeholder `${SOURCE_PASSWORD}`/`${SINK_PASSWORD}` (an toàn)
# NHƯNG S3/MinIO secret-access-key + access-key-id được Jinja render LITERAL ở
# codegen-time → blob chứa secret thật. Field này KHÔNG có FE consumer (chỉ khai
# báo type) nên ta redact secret khi trả ra HTTP; bản gốc trong DB giữ nguyên cho
# worker submit. Placeholder `${...}` để nguyên (không phải secret).
import re as _re  # noqa: E402

_SECRET_CFG_RE = _re.compile(
    r'("(?:s3\.secret-access-key|s3\.access-key-id|secret-access-key|access-key-id'
    r'|aws\.s3\.secret_key|aws\.s3\.access_key|password|secret|token)"\s*:\s*")'
    r'([^"]*)(")',
    _re.IGNORECASE,
)


def _redact_seatunnel_secrets(cfg: Optional[str]) -> Optional[str]:
    if not cfg:
        return cfg

    def _sub(m: "_re.Match[str]") -> str:
        val = m.group(2)
        # Giữ placeholder runtime (không phải secret thật).
        if val.startswith("${") and val.endswith("}"):
            return m.group(0)
        if val == "":
            return m.group(0)
        return m.group(1) + "***REDACTED***" + m.group(3)

    return _SECRET_CFG_RE.sub(_sub, cfg)


class PipelineResponse(BaseModel):
    """Response — không leak tên password nào (Pipeline không chứa password)."""

    model_config = ConfigDict(from_attributes=True)

    id: UUID
    name: str
    description: Optional[str] = None

    source_connection_id: UUID
    source_schema: Optional[str] = None
    # [D-033] NULL khi source_selector.mode != 'explicit'.
    source_table: Optional[str] = None

    sink_database: str
    sink_schema: str
    # [D-033] NULL khi source_selector.mode != 'explicit'.
    sink_table: Optional[str] = None

    # [D-121 / M14] "batch" | "cdc" — UI dùng để hiển thị badge + filter trên
    # Pipelines/Runs page (streaming uptime ≠ scheduled execution count).
    pipeline_type: str = "batch"

    sync_mode: str
    watermark_column: Optional[str] = None

    field_mappings: list[dict[str, Any]] = Field(default_factory=list)
    where_filter: Optional[str] = None
    batch_size: int
    partition_column: Optional[str] = None
    parallelism: int
    error_handling: str

    schedule_type: str
    cron_expression: Optional[str] = None
    depends_on_pipeline_id: Optional[UUID] = None

    dbt_model_name: Optional[str] = None
    seatunnel_job_config: Optional[str] = None
    seatunnel_job_id: Optional[str] = None

    @field_validator("seatunnel_job_config", mode="after")
    @classmethod
    def _redact_secrets(cls, v: Optional[str]) -> Optional[str]:
        # [SEC 2026-06-02] Mask S3/MinIO secret + bất kỳ password literal trong
        # config blob trước khi trả ra HTTP (xem _redact_seatunnel_secrets).
        return _redact_seatunnel_secrets(v)

    status: str
    version: int
    created_by: Optional[UUID] = None
    created_at: datetime
    updated_at: datetime

    # [D-031] Latest run summary — enriched bởi API layer (None nếu chưa có run).
    latest_run_id: Optional[UUID] = None
    latest_run_status: Optional[str] = None
    latest_run_started_at: Optional[datetime] = None

    # [D-028] Multi-table — enriched bởi API layer.
    # Single-table legacy pipeline: 1 row (backfilled). Multi-table: N rows.
    # FE check `len(tables) > 1` để biết có drill-down hay không.
    tables: list[PipelineTableResponse] = Field(default_factory=list)

    # [D-033] Lazy selector — FE phát hiện pattern/schema_all qua `mode`.
    source_selector: SourceSelector = Field(
        default_factory=lambda: SourceSelector(mode="explicit")
    )

    # [D-038 Phase 3.7b] Wizard v2 mapping config — None với pipeline v1 cũ.
    mapping_rules: Optional[dict[str, Any]] = None

    # Non-null only for the direct HRM integration.
    snapshot_config: Optional[SnapshotPipelineConfig] = None

    # [I2 Reconciliation v1.1 / 2026-05-19] Per-pipeline Camp B verify config.
    # All NULL-safe — pipeline without `reconciliation_enabled=True` ignores
    # the rest. UI shows tab `Đối soát` on PipelineDetailPage.
    reconciliation_enabled: bool = False
    count_source_sql: Optional[str] = None
    count_condition: Optional[str] = None
    reconciliation_cron: Optional[str] = None
    cdc_tolerance_seconds: Optional[int] = None


class PipelineListResponse(BaseModel):
    items: list[PipelineResponse]
    total: int
    page: int
    pages: int


# ─── PipelineRun (M2-D) ──────────────────────────────────────────────────
class PipelineRunResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    pipeline_id: UUID
    run_number: int
    dagster_run_id: Optional[str] = None
    status: str
    # Transport/publish success and reconciliation success are intentionally
    # separate. ``verified_success=None`` means not configured/not run yet.
    load_success: bool = False
    verified_success: Optional[bool] = None
    triggered_by: str
    triggered_by_user: Optional[UUID] = None
    started_at: Optional[datetime] = None
    # [2026-06-23] Thời điểm SeaTunnel ghi data thật (rows_written>0 lần đầu).
    # FE dùng cho rec/s — loại trừ overhead pre-submit. NULL trước khi data flow.
    data_started_at: Optional[datetime] = None
    finished_at: Optional[datetime] = None
    duration_seconds: Optional[int] = None
    rows_read: int = 0
    rows_written: int = 0
    rows_errored: int = 0
    bytes_read: Optional[int] = None
    bytes_written: Optional[int] = None
    # D-028 multi-table counters — NULL cho legacy single-table runs.
    # Drill-down per-table KHÔNG nằm trong response này (tránh payload bloat ở
    # scale 1K+ tables — N×M problem). Gọi `/sub-runs/summary` riêng khi user
    # expand row.
    total_tables: Optional[int] = None
    tables_succeeded: Optional[int] = None
    tables_failed: Optional[int] = None
    error_message: Optional[str] = None
    # [Proposal 002 / 2026-05-28] Retry lineage. Always sent to clients; legacy
    # runs return is_retry=False + parent_run_id/retry_of_table_ordinals=None.
    parent_run_id: Optional[UUID] = None
    is_retry: bool = False
    retry_of_table_ordinals: Optional[list[int]] = None
    # Ids of the tables a subset run covers; None for a run over every table.
    # Ordinals are reassigned on every save, so after a table is removed its
    # retry ordinal names the table that moved into its slot (04/11: a retry
    # of DWD_GEO_RVN_MTD_D refused by the source check, then GEO removed, and
    # DWD_VNP_CUST_DNA_DAY showed "run #109 stopped before this table").
    table_ids: Optional[list[str]] = None
    # [088 / 2026-06-11 liveness] Nhịp tim op ingest (~30s khi sống) — FE
    # stuck-banner so heartbeat stale thay vì đoán theo tuổi run (batch dài
    # hợp lệ không còn false-positive "có thể treo"). NULL = run cũ.
    heartbeat_at: Optional[datetime] = None
    # Existing JSONB observability bag (readiness, startup phase timings,
    # post-run delivery state). Never contains generated HOCON or credentials.
    run_metadata: Optional[dict[str, Any]] = None
    created_at: datetime

    @field_serializer("error_message")
    def _readable_error(self, value):
        from app.services.batch_failure import batch_error_message
        return batch_error_message(value)


    @field_serializer('run_metadata')
    def _compact_run_metadata(self, value):
        # Full table contracts are fetched explicitly from /runs/{id}/detail.
        # Keep paginated history small for pipelines with hundreds of tables.
        return {key: item for key, item in value.items() if key != 'config_snapshot'} if isinstance(value, dict) else value

    @model_validator(mode="after")
    def _derive_delivery_states(self) -> "PipelineRunResponse":
        self.load_success = self.status == "success"
        metadata = self.run_metadata if isinstance(self.run_metadata, dict) else {}
        verification = metadata.get("verification")
        if isinstance(verification, dict):
            state = str(verification.get("status") or "").upper()
            if state == "MATCH":
                self.verified_success = True
            elif state in {"UNMATCH", "ERROR"}:
                self.verified_success = False
        self.table_ids = _subset_table_ids(
            metadata, self.retry_of_table_ordinals is not None
        )
        return self


def _subset_table_ids(metadata: dict, subset: bool) -> Optional[list[str]]:
    """The table ids a subset run covers: the snapshot it was prepared with,
    or, for a run refused before that, the ids its request named."""
    request = metadata.get("trigger_request")
    request = request if isinstance(request, dict) else {}
    readiness = metadata.get("scheduled_readiness")
    readiness = readiness if isinstance(readiness, dict) else {}
    named = [
        *(request.get("retry_table_ids") or []),
        *(request.get("table_ids") or []),
        *(readiness.get("table_ids") or []),
        *(
            item.get("table_id")
            for item in request.get("backfill_tables") or []
            if isinstance(item, dict)
        ),
    ]
    if not subset and not named:
        return None
    snapshot = metadata.get("config_snapshot")
    tables = snapshot.get("tables") if isinstance(snapshot, dict) else None
    if isinstance(tables, list):
        named = [table.get("id") for table in tables if isinstance(table, dict)]
    ids = list(dict.fromkeys(str(i) for i in named if i))
    return ids or None


class PipelineRunListResponse(BaseModel):
    items: list[PipelineRunResponse]
    total: int
    page: int
    pages: int


# ─── Plan A D5: Global runs firehose (cross-pipeline) ───────────────────
class GlobalRunItem(PipelineRunResponse):
    """PipelineRunResponse + denormalized pipeline_name (saves a round-trip
    on the firehose page — operator needs the pipeline label to scan rows).
    [M14] pipeline_type denormalized too — RecentRunsPage filters Batch vs CDC.
    """

    pipeline_name: str
    pipeline_type: str = "batch"


class GlobalRunListResponse(BaseModel):
    """Cursor-paginated firehose. `next_cursor=None` → end of feed.

    ISS-30: `status_counts` is an authoritative aggregate over the full
    filtered set (respects `statuses` filter when present, but counts
    every matching row in the DB — NOT only the paginated slice). FE
    uses this to drive the status filter chips so the numbers don't
    drift while the operator pages through the feed.
    Optional + defaults to empty dict so older clients that ignore it
    keep working unchanged.
    """

    items: list[GlobalRunItem]
    next_cursor: Optional[str] = None
    status_counts: dict[str, int] = Field(default_factory=dict)


# ─── D-028: Sub-runs summary + paginated browse ──────────────────────────
class PipelineSubRunSummary(BaseModel):
    """Aggregate counts + top 10 failures cho 1 run multi-table.

    UI hiện inline khi user expand row. KHÔNG trả full list — dùng
    `/sub-runs?status=&page=` để browse từng status.
    """

    run_id: UUID
    total: int = 0
    by_status: dict[str, int] = Field(default_factory=dict)
    top_failures: list[PipelineTableRunResponse] = Field(default_factory=list)


class PipelineSubRunListResponse(BaseModel):
    items: list[PipelineTableRunResponse]
    total: int
    page: int
    pages: int


class PipelineTableLastStatus(BaseModel):
    """Trạng thái terminal gần nhất của 1 bảng (per-ordinal, cross-run).

    [2026-06-23] Phục vụ TablesSyncList giữ row-count + status cũ khi user
    re-run 1 bảng — không phụ thuộc baselineRun (vốn sai khi run trước đó
    cũng là subset re-run).
    """

    # The table this row describes. Ordinals are reassigned on every save, so
    # clients key rows by this id rather than by position (15/10).
    pipeline_table_id: Optional[UUID] = None
    ordinal: int
    status: str
    # READY uses the last successful count. After TRUNCATE, a failed/in-flight
    # full replacement reports the current (possibly zero/partial) target.
    rows_written: int = 0
    finished_at: Optional[datetime] = None
    run_id: Optional[UUID] = None
    run_number: Optional[int] = None
    sink_table: Optional[str] = None
    last_success_run_number: Optional[int] = None
    # Per-table freshness. Distinct from the run-level status so the UI can
    # show "table X: 3h ago" and "table Y: 28h ago" instead of one aggregate.
    last_success_at: Optional[datetime] = None
    refresh_state: str = "ready"
    active_run_id: Optional[UUID] = None
    state_changed_at: Optional[datetime] = None
    maintenance_started_at: Optional[datetime] = None
    truncate_started_at: Optional[datetime] = None
    truncated_at: Optional[datetime] = None
    refresh_error: Optional[str] = None


class PipelineTablesLastStatusResponse(BaseModel):
    items: list[PipelineTableLastStatus]


class PipelineBackfillTableRequest(BaseModel):
    """Backfill riêng một bảng trong pipeline.

    `table_id` là `pipeline_tables.id`; mỗi bảng có thể dùng watermark range
    riêng. `backfill_to` bỏ trống = chạy lại đúng một giá trị `backfill_from`.
    """

    table_id: UUID
    backfill_from: str = Field(..., min_length=1, max_length=64)
    backfill_to: Optional[str] = Field(None, max_length=64)


class PipelineTriggerRequest(BaseModel):
    """`POST /pipelines/{id}/trigger` body. `reason` ghi vào Dagster tag.

    [2026-06-11 backfill] `backfill_from`/`backfill_to`: chạy lại 1 khoảng
    watermark cụ thể (vd DAY_KEY 20260610 → from=to='20260610'). Chỉ áp cho
    bảng incremental có watermark_column; dest bị PRE-DELETE đúng dải đó
    trước khi ingest lại (tránh duplicate vì sink APPEND). `backfill_to`
    bỏ trống = chạy lại đúng 1 giá trị from.
    """

    reason: Optional[str] = Field(None, max_length=500)
    backfill_from: Optional[str] = Field(None, max_length=64)
    backfill_to: Optional[str] = Field(None, max_length=64)
    backfill_tables: Optional[list[PipelineBackfillTableRequest]] = None


class PipelineTriggerTablesRequest(BaseModel):
    """Run only the selected current pipeline tables.

    This is intentionally separate from watermark backfill: full-load tables
    are refreshed normally, while incremental tables use their current
    watermark state.
    """

    table_ids: list[UUID] = Field(..., min_length=1, max_length=500)
    reason: Optional[str] = Field(None, max_length=500)


class PipelineTriggerResponse(BaseModel):
    """Trả ngay khi Dagster nhận dispatch (thường status='queued')."""

    run_id: UUID
    dagster_run_id: Optional[str] = None
    status: str


class PipelineRunLogEntry(BaseModel):
    timestamp: Optional[str] = None
    level: Optional[str] = None
    message: Optional[str] = None


class PipelineRunLogsResponse(BaseModel):
    run_id: UUID
    dagster_run_id: Optional[str] = None
    status: str
    cursor: Optional[str] = None  # cho pagination tiếp theo (nếu có)
    events: list[PipelineRunLogEntry] = Field(default_factory=list)


# ─── D-038 Phase 3.7b: Preview-mapping (wizard Step 4 live preview) ─────
class MappingRule(BaseModel):
    """1 rule trong list `mapping_rules.rules`. Inner-shape lỏng (extra fields
    cho phép) — frontend có thể gửi rule đang typing dở."""

    model_config = ConfigDict(extra="allow")

    kind: str = Field(..., max_length=50)


class PreviewMappingRequest(BaseModel):
    """`POST /pipelines/preview-mapping` body — không cần pipeline tồn tại."""

    source_tables: list[str] = Field(..., min_length=1, max_length=50)
    rules: list[MappingRule] = Field(default_factory=list, max_length=20)
    sink_schema: Optional[str] = Field(None, max_length=255)


class MappingPreviewRow(BaseModel):
    source: str
    sink: str


class PreviewMappingResponse(BaseModel):
    """Bounded preview (max 5 rows) — service tự cắt."""

    previews: list[MappingPreviewRow] = Field(default_factory=list)
    sink_schema: Optional[str] = None


class PipelineSourceCountResponse(BaseModel):
    """Phase 3.4: COUNT(*) trên source table (best-effort, timeout 5s).

    Dùng cho FE hiển thị progress bar `rows_written / source_count`. Trả
    `count=None + error` khi vượt timeout / connection fail.

    [BUG-FIX 2026-05-16 — Multi-table] Khi pipeline có >1 bảng, service
    trả `count=None, error='multi_table', table_count=N` để FE ẨN progress
    bar và hiển thị label "Đang xử lý N bảng" thay vì 1,000,100%."""

    count: Optional[int] = None
    elapsed_ms: int = 0
    error: Optional[str] = None
    table_count: Optional[int] = None


# ─── Phase 3.8: Pipeline Detail metrics (D-053 Amended) ───────────────────


class MetricsSuccessRate(BaseModel):
    """Tỉ lệ success/failed trong window."""

    total: int = 0
    success: int = 0
    failed: int = 0
    percent: int = 0  # 0..100, làm tròn


class MetricsLastSuccess(BaseModel):
    """Run success gần nhất — null khi pipeline chưa có run success nào."""

    run_id: UUID
    at: datetime
    duration_seconds: Optional[int] = None
    rows: int = 0  # rows_written của run đó


class MetricsNextRun(BaseModel):
    """Lần chạy kế tiếp dự kiến.

    [2026-05-22] `next_run_at` is the concrete next fire time computed in
    APP_TIMEZONE via croniter (already a transitive dep, used by transform
    scheduler + named jobs). When None: schedule is manual/event, or cron
    failed to parse — FE falls back to rendering `cron` text.
    """

    type: str  # 'manual' | 'scheduled' | 'event'
    schedule_type: str  # raw value từ pipeline.schedule_type
    cron: Optional[str] = None
    next_run_at: Optional[datetime] = None


# [D-056 / 2026-05-14] Smart Auto Incremental — detect + pattern expand.
# Wizard v2 Step 3 gọi `detect-incremental` để gợi ý sync_mode + watermark
# per-table dựa trên `source_table_cache.columns`. Pattern mode dùng
# `expand-pattern` để pre-expand list bảng cụ thể trước khi detect.

# Priority waterfall constants — exposed làm reason code, không string fuzzy.
DETECT_REASON_NO_COLUMNS = "no_columns_in_cache"
DETECT_REASON_UPDATED_AT = "matched_updated_at_timestamp"
DETECT_REASON_MODIFIED_AT = "matched_modified_at_timestamp"
DETECT_REASON_CREATED_AT = "matched_created_at_append_only"
DETECT_REASON_OTHER_TS = "matched_generic_timestamp_column"
# [2026-05-22] Numeric date columns — common in banking/insurance legacy
# schemas where business_date/txn_date is stored as INT in YYYYMMDD form.
# Detected by name pattern (*_date, *_dt, business_date, ...) + integer type.
DETECT_REASON_INT_DATE = "matched_int_date_pattern"
DETECT_REASON_MONOTONIC_PK = "matched_monotonic_int_id"
DETECT_REASON_NO_CANDIDATE = "no_incremental_candidate_full_load"


class DetectIncrementalTableRequest(BaseModel):
    source_schema: Optional[str] = Field(None, max_length=255)
    source_table: str = Field(..., min_length=1, max_length=255)


class ProbeWatermarkRequest(BaseModel):
    """`POST /pipelines/probe-watermark` body — one column, one source read."""

    connection_id: UUID
    source_schema: Optional[str] = None
    source_table: str
    column: str


class ProbeWatermarkResponse(BaseModel):
    """What a bounded sample of the column actually shows.

    `ok=False` carries `error` and nothing else: a probe that cannot run leaves
    the wizard exactly as it was, with the name-based suggestion still standing
    and the column still selectable.

    `grain` and `encoding` are reported separately because they are separate
    facts — a billing period written as `20260701` has a month grain and a
    yyyymmdd encoding, and collapsing the two is what makes such a column
    generate period lists full of days that never existed. `anchor` says which
    instant inside the period the value names.
    """

    ok: bool
    error: Optional[str] = None
    sampled: int = 0
    distinct: int = 0
    examples: list[str] = Field(default_factory=list)
    null_in_sample: Optional[int] = None
    grain: Optional[str] = None       # 'day' | 'month'
    encoding: Optional[str] = None    # yyyymmdd | yyyymm | iso_date | ...
    anchor: Optional[str] = None      # 'period_start' | 'period_end'
    source: Optional[str] = None      # 'stats' (optimizer statistics) | 'sample'
    low: Optional[str] = None
    high: Optional[str] = None
    analyzed_at: Optional[str] = None
    monotonic_hint: Optional[str] = None  # 'sequence_like' | 'low_cardinality'


class DetectIncrementalRequest(BaseModel):
    """`POST /pipelines/detect-incremental` body.

    `connection_id`: bắt buộc — service tra `source_table_cache` per-connection
    để lấy columns metadata. KHÔNG hit source DB live (bounded latency).
    """

    connection_id: UUID
    tables: list[DetectIncrementalTableRequest] = Field(
        ..., min_length=1, max_length=500
    )


class DetectIncrementalCandidate(BaseModel):
    """1 candidate column + reason code để FE render dropdown override."""

    column: str
    data_type: Optional[str] = None
    reason: str  # 1 trong DETECT_REASON_* hằng số trên
    # Type-aware UI metadata. Các field optional để giữ tương thích API.
    value_kind: Optional[str] = None
    eligible_as_watermark: bool = False
    requires_format_confirmation: bool = False
    eligibility_hint: Optional[str] = None
    # [2026-09-05] `eligible_as_watermark` now answers "can this be picked at
    # all", which for a comparable type is almost always yes. How much the
    # platform can vouch for the choice is a separate axis, because the two
    # were previously conflated into a gate: a numeric period column whose name
    # the dictionary did not know — PRD_ID, or any non-English naming at
    # another customer — became unselectable, with no way for an operator who
    # knew better to override. No other platform gates this: AWS Glue states
    # the monotonicity requirement and lets you set it, and Databricks answers
    # a bad choice with INVALID_CURSOR_COLUMNS at run time rather than hiding
    # the option. `proven` = type or name establishes ordering; `unverified` =
    # comparable but nothing proves it only ever moves forward.
    watermark_confidence: Optional[str] = None  # 'proven' | 'unverified'
    # Classified from optimizer statistics cached by the crawler (Oracle).
    value_profile: Optional[ProbeWatermarkResponse] = None


class DetectIncrementalSuggestion(BaseModel):
    """Suggestion cho 1 bảng — sync_mode + watermark_column tốt nhất + reason
    + list candidates khác để user override.

    [Phase 2 / 2026-05-14] Thêm `delete_signal_column` + `has_primary_key`:
    - delete_signal_column: cột phát hiện được dùng soft-delete (tên match
      'deleted_at' timestamp HOẶC 'is_deleted' boolean). None nếu không có.
    - has_primary_key: có PK trong cache không → codegen quyết định dùng
      `>=` (UPSERT dedup) hay giữ `>` (legacy, không PK).
    """

    source_schema: Optional[str] = None
    source_table: str
    suggested_sync_mode: str  # 'full_load' | 'incremental'
    suggested_watermark: Optional[str] = None
    reason: str
    candidates: list[DetectIncrementalCandidate] = Field(default_factory=list)
    # [D-056 Phase 2]
    delete_signal_column: Optional[str] = None
    has_primary_key: bool = False
    # [2026-06-11] TOÀN BỘ cột của bảng (tên + type) — FE render dropdown
    # watermark cho phép user chọn BẤT KỲ cột (vd DAY_KEY mà detector chưa
    # nhận), không chỉ candidates. Nguồn: source_table_cache (đã crawl).
    all_columns: list[DetectIncrementalCandidate] = Field(default_factory=list)
    # [2026-09-11] Parallel-read shape for this table. None when the table has
    # never been crawled, which the wizard shows as "chưa phân tích" rather
    # than inventing a default.
    read_plan: Optional["ReadPlanSuggestion"] = None


class ReadPlanSuggestion(BaseModel):
    """How the planner would read this table in parallel, and on what evidence.

    The wizard renders one sentence from `reason` plus `evidence`, so an
    operator can tell whether the shape was chosen from real statistics or
    defaulted because none had been gathered.
    """

    strategy: str                       # 'single' | 'range' | 'discrete'
    key: Optional[str] = None
    readers: int = 1
    domain: Optional[str] = None        # discrete: 'auto:segments' or literals
    reason: str = ""
    # 'certain' (declared by the source or a unique key) | 'estimated'
    # (plausible key, unproven spread) | 'unknown' (no statistics).
    confidence: str = "estimated"
    evidence: dict[str, Any] = Field(default_factory=dict)


class DetectIncrementalResponse(BaseModel):
    suggestions: list[DetectIncrementalSuggestion] = Field(default_factory=list)
    # Bảng không có trong cache → user phải Crawl source trước (FE banner).
    unknown_tables: list[str] = Field(default_factory=list)


class ExpandPatternRequest(BaseModel):
    """`POST /pipelines/expand-pattern` body — pre-expand pattern thành list
    bảng cụ thể trước khi deploy (D-038 Step 5 pattern mode pre-expand)."""

    connection_id: UUID
    schema_name: str = Field(..., min_length=1, max_length=255)
    pattern: str = Field(..., min_length=1, max_length=255)
    exclude: list[str] = Field(default_factory=list, max_length=50)


class ExpandedTable(BaseModel):
    schema_name: str
    table_name: str


class ExpandPatternResponse(BaseModel):
    """Trả danh sách bảng match pattern.

    [Module4 P1-15 / 2026-05-19] `truncated` is an explicit signal — FE was
    previously inferring it via `total > items.length`, but the cap-vs-total
    check is unambiguous only when BE sends the cap directly. Including `cap`
    in the response future-proofs the UI banner copy if the cap is bumped.
    """

    items: list[ExpandedTable] = Field(default_factory=list)
    total: int = 0
    truncated: bool = False
    cap: int = 500


# [D-053 P5 / 2026-05-14] Cross-pipeline sink collision check.
# Khi FE wizard chuẩn bị deploy, hỏi BE xem có pipeline khác cùng sink_schema
# nào đang ghi vào sink_table trùng tên không. Phòng case 2 pipeline overwrite
# lẫn nhau ở cùng namespace `datalake.raw` — backend chưa có UNIQUE constraint
# nên phải check soft.
class SinkCollisionItem(BaseModel):
    sink_table: str
    pipeline_id: UUID
    pipeline_name: str


class SinkCollisionResponse(BaseModel):
    """Trả list collisions; mỗi item là 1 sink_table đã được pipeline khác claim
    trong cùng sink_schema. Empty list = an toàn deploy."""

    sink_schema: str
    collisions: list[SinkCollisionItem] = Field(default_factory=list)


class PipelineMetricsResponse(BaseModel):
    """[D-053 Amended Phase 3.8] Aggregate metrics cho 4 MetricCards trên
    Tab Overview của PipelineDetail.

    Window: '1d' | '7d' | '30d' (default 7d). Service trả 0/null cho
    pipeline chưa có run nào trong window thay vì 404."""

    window: str  # echo back window param
    success_rate: MetricsSuccessRate
    last_success: Optional[MetricsLastSuccess] = None
    avg_duration_seconds: int = 0
    duration_trend: str = "stable"  # 'stable' | 'increasing' | 'decreasing'
    next_run: MetricsNextRun


# ─── I3 Reconciliation grid (v1.1) ───────────────────────────────────────


class ReconciliationLogItem(BaseModel):
    """One row of the 30-day reconciliation grid.

    Shape mirrors `reconciliation_log` table verbatim (see migration 049)
    minus the heavy `sql_query` / `count_condition` columns — those stay
    on detail-fetch endpoints when we need them.
    """

    model_config = ConfigDict(from_attributes=True)

    id: UUID
    log_time: datetime
    system_name: str
    table_name: str
    # [2026-06-25] Tên bảng đích Iceberg/SR — UI cần hiển thị song song với
    # `table_name` (= source) để operator biết đối soát đang chấm cặp nào.
    # Null trên legacy rows trước khi enrich được thêm.
    sink_table: Optional[str] = None
    # Per-table FK (migration 061). NULL on legacy rows (pre-061) or when a
    # disabled-pipeline run writes the audit row.
    pipeline_table_id: Optional[UUID] = None
    count_source: Optional[int] = None
    count_dest: Optional[int] = None
    diff_count: Optional[int] = None
    status: str  # 'MATCH' | 'UNMATCH' | 'ERROR'
    error_message: Optional[str] = None
    flag_scheduled: bool = False
    flag_backfill: bool = False
    duration_ms: Optional[int] = None
    # [2026-06-16] Mode: 'light_offset' = zero-source-touch (CDC sensor 15p);
    # 'count'/'checksum'/'sampled_checksum' = full check. Null trên legacy rows.
    comparison_mode: Optional[str] = None
    # Mig 127 — how much of the table the value comparison covered, and the
    # measurement protocol behind the verdict (see ReconciliationLog.evidence).
    sample_percent: Optional[Decimal] = None
    evidence: Optional[dict[str, Any]] = None


class ReconciliationLogListResponse(BaseModel):
    """Per-pipeline reconciliation log list (newest first).

    No pagination v1.1 — capped server-side by `days` window (default 30,
    max 90). 30 days × 1 row/day ≈ 30 rows = fits one screen comfortably.
    """

    days: int
    items: list[ReconciliationLogItem] = Field(default_factory=list)


# ─── Cross-pipeline reconciliation listing (added 2026-05-20) ────────────


class ReconciliationLogGlobalItem(ReconciliationLogItem):
    """Same shape as the per-pipeline item, with pipeline coordinates so
    the global grid (Pipelines → tab Đối soát) can render the row without a
    second fetch. `pipeline_name` denormalized at query time via JOIN.

    `pipeline_type` added 2026-05-20 so FE can render a CDC/Batch badge
    inline (CDC reconciliation triggers on T+1 cadence vs batch event-driven).
    """

    pipeline_id: UUID
    pipeline_name: str
    pipeline_type: str = "batch"


class ReconciliationSummary(BaseModel):
    """Counters powering the 4 KPI tiles on the global recon tab.

    These are scoped to the same filter window (start/end + pipeline_id +
    table) as the items list — clicking a tile then filters items by status.
    """

    total: int = 0
    match: int = 0
    unmatch: int = 0
    error: int = 0


class ReconciliationLogGlobalListResponse(BaseModel):
    """Paginated cross-pipeline reconciliation log list + summary counters.

    Single round trip (vs. CDC pattern of 4 page_size=1 fetches) — recon
    rows are far fewer (≤1/day/pipeline) so a GROUP BY status COUNT(*) on
    the same filter window is cheap and avoids client-side mismatch
    between the table and the tiles.
    """

    items: list[ReconciliationLogGlobalItem] = Field(default_factory=list)
    summary: ReconciliationSummary = Field(default_factory=ReconciliationSummary)
    total: int = 0
    page: int = 1
    size: int = 50


# ─── Per-table reconciliation rules (migration 061) ──────────────────────


class ReconRuleBase(BaseModel):
    """Common writable fields shared by Create + Update."""

    mode: str = Field(
        default="auto",
        description="'auto' = SQL derived from pipeline_tables; 'custom' = user-supplied",
    )
    # Mig 063: 'count' | 'checksum' | 'sampled_checksum'. Default 'count' so
    # pre-063 clients posting without this field keep current behaviour.
    comparison_mode: str = Field(
        default="count",
        description=(
            "'count' (rows), 'checksum' (rows + md5 aggregate), "
            "'sampled_checksum' (statistical sample of checksum)"
        ),
    )
    sample_percent: Optional[Decimal] = Field(
        default=None,
        ge=Decimal("0.01"),
        le=Decimal("100"),
        description="Required when comparison_mode='sampled_checksum'; (0, 100]",
    )
    checksum_columns: Optional[list[str]] = Field(
        default=None,
        description="Column subset for checksum; NULL → all pipeline_table cols",
    )
    count_source_sql: Optional[str] = None
    count_condition: Optional[str] = None
    tolerance_seconds: Optional[int] = Field(
        default=None,
        ge=0,
        description="CDC per-rule override; NULL → pipeline default → 300s",
    )
    enabled: bool = True


class ReconRuleCreate(ReconRuleBase):
    """Operator binds the rule to a specific pipeline_table_id.
    pipeline_id comes from the path param so we don't accept it in body
    (prevents body/path mismatch attacks)."""

    pipeline_table_id: UUID


class ReconRuleUpdate(BaseModel):
    """PATCH-style — every field optional. Service merges into existing row."""

    mode: Optional[str] = None
    comparison_mode: Optional[str] = None
    sample_percent: Optional[Decimal] = Field(
        default=None, ge=Decimal("0.01"), le=Decimal("100")
    )
    checksum_columns: Optional[list[str]] = None
    count_source_sql: Optional[str] = None
    count_condition: Optional[str] = None
    tolerance_seconds: Optional[int] = Field(default=None, ge=0)
    enabled: Optional[bool] = None


class ReconRuleOut(BaseModel):
    """Read shape returned by list/get endpoints.

    `resolved_source_sql` / `resolved_condition` are server-rendered
    previews of what the auto-mode SQL would look like — UI shows them
    read-only so operators can verify before enabling. Computed at fetch
    time, not stored.
    """

    model_config = ConfigDict(from_attributes=True)

    id: UUID
    pipeline_id: UUID
    pipeline_table_id: UUID
    # Denormalized for UI display (avoid client-side join). Filled by service.
    source_table: Optional[str] = None
    sink_table: Optional[str] = None
    sync_mode: Optional[str] = None
    watermark_column: Optional[str] = None
    mode: str
    comparison_mode: str = "count"
    sample_percent: Optional[Decimal] = None
    checksum_columns: Optional[list[str]] = None
    count_source_sql: Optional[str] = None
    count_condition: Optional[str] = None
    tolerance_seconds: Optional[int] = None
    enabled: bool
    # Auto-mode preview — empty string when mode='custom' (UI hides preview).
    resolved_source_sql: Optional[str] = None
    resolved_condition: Optional[str] = None
    created_at: datetime
    updated_at: datetime


class ReconRuleListResponse(BaseModel):
    """Wrap list for forward-compat (paging if a pipeline ever exceeds 100
    tables). v1 doesn't paginate — pipeline_tables is hard-capped well
    below that."""

    items: list[ReconRuleOut] = Field(default_factory=list)


class ReconRuleTestRequest(BaseModel):
    """`ngay` defaults server-side to yesterday (T+1) when omitted."""

    ngay: Optional[str] = Field(
        default=None,
        pattern=r"^\d{4}-\d{2}-\d{2}$",
        description="YYYY-MM-DD; default = T-1 in APP_TIMEZONE",
    )


class ReconRuleTestResult(BaseModel):
    """Inline test result rendered next to the rule row. Mirrors
    `_classify_full()` semantics so the preview matches scheduled-run behaviour
    exactly. `status='ERROR'` carries `error_message`."""

    rule_id: UUID
    ngay: str
    rendered_source_sql: str
    rendered_condition: str
    count_source: Optional[int] = None
    count_dest: Optional[int] = None
    diff_count: Optional[int] = None
    # Mig 063 — comparison-mode echoes + checksum fields. NULL on count mode.
    comparison_mode: str = "count"
    sample_percent_used: Optional[Decimal] = None
    source_checksum: Optional[str] = None
    dest_checksum: Optional[str] = None
    checksum_match: Optional[bool] = None
    status: str  # MATCH | UNMATCH | ERROR
    error_message: Optional[str] = None
    duration_ms: int
