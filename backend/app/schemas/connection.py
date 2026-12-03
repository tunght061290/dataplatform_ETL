"""Connection Pydantic schemas — 3 dạng riêng (Create/Update/Response).

QUY TẮC: Response KHÔNG BAO GIỜ có encrypted_password / password_iv / plain password.

[081 / 2026-06-10] db_type `file` (CSV/JSON local hoặc S3) và `rest_api` không
có host/port/username/password kiểu RDBMS. Config riêng nằm trong `extra`:
xem `FileExtra`, `RestApiExtra` — discriminated theo `extra.kind`.
"""
import re
from datetime import datetime
from typing import Literal, Optional, Union
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

# [C1 2026-05-18] Slug regex — match DB CHECK constraint.
SLUG_RE = re.compile(r"^[a-z][a-z0-9_]{1,29}$")


def _validate_slug(v: str) -> str:
    if not SLUG_RE.match(v):
        raise ValueError(
            "Slug phải bắt đầu bằng chữ thường (a-z), chỉ chứa a-z, 0-9, _; "
            "độ dài 2–30 ký tự"
        )
    return v

# Supported DB types — match docs/04 M1 spec.
DB_TYPES = {
    "mysql",
    "postgresql",
    "starrocks",
    "singlestore",
    "sqlserver",
    "oracle",
    "mongodb",
    "s3",
    "rest_api",
    "file",
    "snapshot_folder",
}

VALID_ROLES = {"source", "sink"}

# Types a NEW connection may use: each one has a connection test, a catalog
# crawler or a declared schema, and a SeaTunnel generator behind it. The rest
# of DB_TYPES stays valid so connections created earlier still load.
CREATABLE_DB_TYPES = {
    "oracle",
    "postgresql",
    "mysql",
    "sqlserver",
    "file",
    "rest_api",
    "snapshot_folder",
}


# ─── Extra config per non-DB type ────────────────────────────────────────
class FileExtra(BaseModel):
    """Config cho db_type='file' — CSV/JSON từ local hoặc S3/MinIO.

    `storage='local'`: `path` là đường dẫn TRONG container (vd /data/ingest/foo.csv).
    `storage='s3'`: dùng S3 credentials từ settings (MinIO platform-managed) —
    `path` là `s3://bucket/key` hoặc `bucket/key`. Endpoint/keys không lưu ở đây.
    """

    kind: Literal["file"] = "file"
    storage: Literal["local", "s3"] = "local"
    path: str = Field(..., min_length=1, max_length=1024)
    format: Literal["csv", "json", "parquet"] = "csv"
    encoding: str = Field(default="utf-8", max_length=32)
    # CSV options
    delimiter: str = Field(default=",", max_length=4)
    has_header: bool = True
    quote_char: str = Field(default='"', max_length=2)
    # JSON options — JSONPath để rút root array trong response/file. Empty = root.
    json_root_path: str = Field(default="", max_length=256)


class RestApiExtra(BaseModel):
    """Config cho db_type='rest_api' — GET URL, ingest JSON response.

    Secret (token/password) KHÔNG đặt ở đây — gửi qua trường `password` của
    ConnectionCreate, BE encrypt vào `encrypted_password`. Field `auth_kind`
    chỉ định cách BE inject (Bearer / Basic / X-API-Key header).

    Pagination [081 P2 2026-06-10, verified] — page-number (SeaTunnel `pageing`):
      - none : 1 request, response = array (hoặc object có response_path).
      - page : gửi `?{page_param}=1..total_pages` + `?{page_size_param}={page_size}`.
               total_pages BẮT BUỘC ≥1 (số trang biết trước). E2E verified: 3
               trang × 3 = 9 dòng distinct, dừng đúng.
    LƯU Ý AN TOÀN: KHÔNG hỗ trợ loop-until-empty (total_pages=0) — SeaTunnel
    `total_page_size=0` chạy LOẠN không dừng (verified 12k+ rows duplicate). Phải
    biết trước total_pages. Offset/cursor defer (SeaTunnel Http chỉ page-number).
    """

    kind: Literal["rest_api"] = "rest_api"
    base_url: str = Field(..., min_length=1, max_length=2048)
    method: Literal["GET"] = "GET"  # POST/PUT defer
    auth_kind: Literal["none", "bearer", "basic", "api_key"] = "none"
    api_key_header: str = Field(default="X-API-Key", max_length=64)
    extra_headers: dict[str, str] = Field(default_factory=dict)
    response_path: str = Field(
        default="", max_length=256,
        description="JSONPath rút mảng record. Empty = response = array gốc.",
    )
    # [081 P2] page-number pagination — SeaTunnel `pageing` (page_field +
    # total_page_size + batch_size). SeaTunnel bắt đầu từ trang 1, tăng tới
    # total_pages. page_param phải được seed vào params (codegen tự làm).
    pagination_kind: Literal["none", "page"] = "none"
    page_param: str = Field(default="page", max_length=64, description="query param số trang")
    page_size: int = Field(default=100, ge=1, le=10_000, description="số record/trang (batch_size)")
    page_size_param: str = Field(default="size", max_length=64, description="query param page size")
    # total_pages ≥1 khi pagination_kind=page (validator dưới). 0 chỉ hợp lệ khi
    # pagination_kind=none. KHÔNG cho loop-until-empty (footgun chạy loạn).
    total_pages: int = Field(default=0, ge=0, le=100_000, description="số trang (bắt buộc ≥1 khi paging)")
    timeout_seconds: int = Field(default=30, ge=1, le=300)
    verify_ssl: bool = True

    @model_validator(mode="after")
    def _check_pagination(self) -> "RestApiExtra":
        if self.pagination_kind == "page" and self.total_pages < 1:
            raise ValueError(
                "pagination_kind='page' yêu cầu total_pages ≥ 1 (số trang biết trước). "
                "SeaTunnel không hỗ trợ loop-until-empty an toàn."
            )
        return self


class SnapshotFolderExtra(BaseModel):
    """Nguồn snapshot theo thư mục thời điểm, đọc qua SFTP (Linux hoặc Windows
    OpenSSH).

    Các trường dưới mô tả cách nguồn ghi file; mặc định là quy ước của nguồn
    đầu tiên (export information_schema.columns, ``|``, UTF-8, ``\\N``, thư mục
    ``YYYYMMDD_HHMMSS``). Fingerprint là bắt buộc để không gửi mật khẩu tới
    nhầm máy.
    """

    kind: Literal["snapshot_folder"] = "snapshot_folder"
    remote_base_path: str = Field(..., min_length=1, max_length=1024)
    # Empty = no metadata file: tables are the .csv files, columns the header.
    metadata_file: str = Field(default="information_schema_columns.csv", max_length=255)
    delimiter: str = Field(default="|", min_length=1, max_length=2)
    encoding: str = Field(default="utf-8-sig", min_length=2, max_length=32)
    null_marker: str = Field(default=r"\N", max_length=16)
    folder_format: str = Field(default="%Y%m%d_%H%M%S", min_length=4, max_length=64)

    @field_validator("metadata_file")
    @classmethod
    def _metadata_name(cls, value: str) -> str:
        value = value.strip()
        if any(sep in value for sep in ("/", "\\")) or value in {".", ".."}:
            raise ValueError("Tên file metadata không được chứa đường dẫn")
        return value

    @field_validator("delimiter")
    @classmethod
    def _delimiter(cls, value: str) -> str:
        value = "\t" if value in ("\\t", "\t") else value
        if len(value) != 1 or value in {'"', "\n", "\r"}:
            raise ValueError("Ký tự phân cách phải là một ký tự (vd | , ; hoặc \\t)")
        return value

    @field_validator("encoding")
    @classmethod
    def _encoding(cls, value: str) -> str:
        import codecs

        try:
            codecs.lookup(value.strip())
        except LookupError as exc:
            raise ValueError(f"Encoding không hỗ trợ: {value}") from exc
        return value.strip()

    @field_validator("folder_format")
    @classmethod
    def _folder_format(cls, value: str) -> str:
        from datetime import datetime

        missing = [part for part in ("%Y", "%m", "%d", "%H", "%M") if part not in value]
        if missing:
            raise ValueError(
                "Định dạng tên thư mục phải có năm, tháng, ngày, giờ, phút "
                f"(thiếu {' '.join(missing)}), vd %Y%m%d_%H%M%S"
            )
        sample = datetime(2026, 1, 2, 3, 4, 5)
        if datetime.strptime(sample.strftime(value), value).replace(second=sample.second) != sample:
            raise ValueError("Định dạng tên thư mục không đọc ngược được")
        return value
    ssh_fingerprint: str = Field(
        ...,
        min_length=15,
        max_length=128,
        pattern=r"^SHA256:[A-Za-z0-9+/]+={0,2}$",
        description="OpenSSH SHA256 host-key fingerprint",
    )


# Discriminated union — Pydantic dispatch theo `extra.kind`.
ExtraConfig = Union[FileExtra, RestApiExtra, SnapshotFolderExtra]


class CrawlFilter(BaseModel):
    """D-037: declarative metadata crawl filter (Phase 3.6).

    Pattern dùng glob (`*` = wildcard, `?` = 1 ký tự). Crawler convert sang
    SQL LIKE và apply tại nguồn → không "crawl all rồi lọc".
    """

    schema_includes: list[str] = Field(default_factory=list, max_length=50)
    schema_excludes: list[str] = Field(default_factory=list, max_length=50)
    table_includes: list[str] = Field(default_factory=list, max_length=100)
    table_excludes: list[str] = Field(default_factory=list, max_length=100)
    # [SAFETY 2026-06-03] Restrict crawl to tables WHERE login user has actual
    # SELECT/READ grant (direct, via PUBLIC, or via any role granted to them).
    # ALL_TABLES / pg_class show every object the user *could* see — including
    # APEX/OM/DBA artifacts user inherited via wide roles. With this on (default),
    # crawler only surfaces tables an ingestion job could realistically read.
    # Turn off if grants are managed externally (e.g. via SELECT_CATALOG_ROLE
    # without explicit object grants) — then full schema scan is needed.
    include_only_granted: bool = True
    # [SAFETY 2026-06-09] Chặn auto-crawl (test_success / wizard open) cho nguồn
    # cực nặng (vd BSS: query ALL_TAB_COLUMNS giờ cao điểm treo DB). Khi True,
    # maybe_auto_crawl() trả None ngay; trigger_refresh() thủ công vẫn chạy bình
    # thường (crawl tay off-peak). Phải set tường minh — default False.
    auto_crawl_disabled: bool = False
    # [2026-10-13] Oracle: crawl VIEW objects too (labelled VIEW in the
    # picker, batch only — CDC cannot capture a view). Opt-in per connection:
    # a source can hold thousands of views (BSS 9,083; db60 14,466 INVALID).
    include_views: bool = False


def _validate_db_type(v: str) -> str:
    if v not in DB_TYPES:
        raise ValueError(f"db_type must be one of {sorted(DB_TYPES)}")
    return v


def _validate_roles(v: list[str]) -> list[str]:
    if not v:
        raise ValueError("roles must have at least one of source/sink")
    invalid = set(v) - VALID_ROLES
    if invalid:
        raise ValueError(f"invalid roles {invalid}, must be subset of {VALID_ROLES}")
    return v


_RDBMS_TYPES = {
    "mysql", "postgresql", "starrocks", "singlestore",
    "sqlserver", "oracle", "mongodb",
}


class ConnectionCreate(BaseModel):
    name: str = Field(
        ...,
        min_length=1,
        max_length=100,
        description="Display name — cho phép Unicode/VN diacritics (vd 'Kế toán PROD').",
    )
    # [C1 2026-05-18] Technical key — định danh vận hành duy nhất cho
    # connector/topic/FQN. Prefix tên bảng sink đã tách sang
    # `sink_table_prefix` để nhiều connection cùng hệ thống có thể dùng chung.
    # Slug KHÔNG có trong ConnectionUpdate vì DB trigger sẽ raise nếu đổi.
    slug: str = Field(
        ...,
        min_length=2,
        max_length=30,
        description=(
            "Technical key duy nhất (a-z, 0-9, _) cho connector/topic. "
            "KHÔNG đổi được sau khi có pipeline phụ thuộc."
        ),
    )
    sink_table_prefix: Optional[str] = Field(
        default=None,
        min_length=2,
        max_length=30,
        description=(
            "Prefix nghiệp vụ dùng cho tên bảng sink. Có thể dùng chung giữa "
            "nhiều connection; mặc định bằng slug."
        ),
    )
    db_type: str = Field(..., max_length=30)
    # [081 / 2026-06-10] host/port/username/password optional ở schema layer —
    # validator dưới enforce theo db_type:
    #   - RDBMS (mysql/pg/oracle/...): bắt buộc.
    #   - file: tất cả ignore, config trong `extra`.
    #   - rest_api: host/port không cần (base_url ở extra); username optional
    #     theo auth_kind; password = token nếu auth_kind != 'none'.
    host: Optional[str] = Field(None, max_length=255)
    port: Optional[int] = Field(None, ge=1, le=65535)
    database_name: str = Field(default="", max_length=255)
    username: Optional[str] = Field(None, max_length=64)
    password: Optional[str] = Field(None, max_length=256)
    ssl_enabled: bool = False
    ca_certificate: Optional[str] = None
    conn_timeout: int = Field(default=30, ge=1, le=300)
    max_pool_size: int = Field(default=10, ge=1, le=100)
    roles: list[str] = Field(default_factory=lambda: ["source"])
    description: Optional[str] = Field(None, max_length=500)
    crawl_filter: CrawlFilter = Field(default_factory=CrawlFilter)
    # [081 / 2026-06-10] type-specific config. Discriminator = 'kind' inside.
    # RDBMS → {} (Pydantic accept dict trống, validator dưới đảm bảo).
    extra: Optional[
        Union[FileExtra, RestApiExtra, SnapshotFolderExtra, dict]
    ] = Field(
        default=None,
        description="Config riêng cho db_type='file'/'rest_api' (xem FileExtra/RestApiExtra).",
    )

    @field_validator("db_type")
    @classmethod
    def _check_db_type(cls, v: str) -> str:
        v = _validate_db_type(v)
        if v not in CREATABLE_DB_TYPES:
            raise ValueError(
                f"db_type '{v}' chưa hỗ trợ tạo kết nối mới "
                f"(hỗ trợ: {', '.join(sorted(CREATABLE_DB_TYPES))})"
            )
        return v

    @field_validator("roles")
    @classmethod
    def _check_roles(cls, v: list[str]) -> list[str]:
        return _validate_roles(v)

    @field_validator("slug")
    @classmethod
    def _check_slug(cls, v: str) -> str:
        return _validate_slug(v)

    @field_validator("sink_table_prefix")
    @classmethod
    def _check_sink_table_prefix(cls, v: Optional[str]) -> Optional[str]:
        return _validate_slug(v) if v is not None else v

    @model_validator(mode="after")
    def _check_per_type(self) -> "ConnectionCreate":
        dt = self.db_type
        if dt in _RDBMS_TYPES:
            # RDBMS-style: phải có host/port/username/password
            missing = []
            if not self.host:
                missing.append("host")
            if self.port is None:
                missing.append("port")
            if not self.username:
                missing.append("username")
            if not self.password:
                missing.append("password")
            if missing:
                raise ValueError(
                    f"db_type='{dt}' yêu cầu: {', '.join(missing)}"
                )
        elif dt == "file":
            if not isinstance(self.extra, FileExtra):
                # accept dict — coerce
                if isinstance(self.extra, dict) and self.extra.get("kind", "file") == "file":
                    self.extra = FileExtra(**self.extra)
                else:
                    raise ValueError(
                        "db_type='file' yêu cầu extra config (path/format/...) — xem FileExtra."
                    )
        elif dt == "rest_api":
            if not isinstance(self.extra, RestApiExtra):
                if isinstance(self.extra, dict) and self.extra.get("kind", "rest_api") == "rest_api":
                    self.extra = RestApiExtra(**self.extra)
                else:
                    raise ValueError(
                        "db_type='rest_api' yêu cầu extra config (base_url/auth_kind/...) — xem RestApiExtra."
                    )
            # auth_kind != none cần password (token)
            if self.extra.auth_kind != "none" and not self.password:
                raise ValueError(
                    f"auth_kind='{self.extra.auth_kind}' yêu cầu trường password "
                    "(token / API key / basic password)."
                )
        elif dt == "snapshot_folder":
            if not isinstance(self.extra, SnapshotFolderExtra):
                if (
                    isinstance(self.extra, dict)
                    and self.extra.get("kind") == "snapshot_folder"
                ):
                    self.extra = SnapshotFolderExtra(**self.extra)
                else:
                    raise ValueError(
                        "db_type='snapshot_folder' yêu cầu cấu hình Snapshot SSH."
                    )
            missing = []
            if not self.host:
                missing.append("host")
            if self.port is None:
                missing.append("port")
            if not self.username:
                missing.append("username")
            if not self.password:
                missing.append("password")
            if missing:
                raise ValueError(
                    "db_type='snapshot_folder' yêu cầu: " + ", ".join(missing)
                )
        elif dt in ("s3",):
            # s3 chưa enforce schema phase này — defer
            pass
        return self


class ConnectionUpdate(BaseModel):
    # [C1 2026-05-18] `slug` intentionally absent — immutable through the API
    # contract; also enforced by DB trigger `trg_connections_slug_immutable`
    # and by the service layer. Display name (`name`) vẫn editable.
    # [Module3 P0-3 2026-05-19] `db_type` also absent — SeaTunnel codegen,
    # pipeline collision check, partition mapping all depend on db_type;
    # changing it silently corrupts existing pipeline runs.
    """PUT update — tất cả field optional, password optional (chỉ re-encrypt khi gửi)."""

    name: Optional[str] = Field(None, min_length=1, max_length=100)
    sink_table_prefix: Optional[str] = Field(None, min_length=2, max_length=30)
    host: Optional[str] = Field(None, max_length=255)
    port: Optional[int] = Field(None, ge=1, le=65535)
    database_name: Optional[str] = Field(None, max_length=255)
    username: Optional[str] = Field(None, max_length=64)
    password: Optional[str] = Field(None, max_length=256)
    ssl_enabled: Optional[bool] = None
    ca_certificate: Optional[str] = None
    conn_timeout: Optional[int] = Field(None, ge=1, le=300)
    max_pool_size: Optional[int] = Field(None, ge=1, le=100)
    roles: Optional[list[str]] = None
    description: Optional[str] = Field(None, max_length=500)
    crawl_filter: Optional[CrawlFilter] = None
    # [081 / 2026-06-10] full replacement của extra. Service không merge.
    extra: Optional[
        Union[FileExtra, RestApiExtra, SnapshotFolderExtra, dict]
    ] = None

    @field_validator("roles")
    @classmethod
    def _check_roles(cls, v: Optional[list[str]]) -> Optional[list[str]]:
        return _validate_roles(v) if v is not None else v

    @field_validator("sink_table_prefix")
    @classmethod
    def _check_sink_table_prefix(cls, v: Optional[str]) -> Optional[str]:
        return _validate_slug(v) if v is not None else v


class ConnectionResponse(BaseModel):
    """Response — KHÔNG có encrypted_password/password_iv/plain password."""

    model_config = ConfigDict(from_attributes=True)

    id: UUID
    name: str
    slug: str
    sink_table_prefix: str
    db_type: str
    # [081 / 2026-06-10] optional cho file/api types.
    host: Optional[str] = None
    port: Optional[int] = None
    database_name: str
    username: Optional[str] = None
    ssl_enabled: bool
    ca_certificate: Optional[str] = None
    conn_timeout: int
    max_pool_size: int
    roles: list[str]
    description: Optional[str] = None
    crawl_filter: CrawlFilter = Field(default_factory=CrawlFilter)
    # Extra config — empty dict cho RDBMS, FileExtra/RestApiExtra cho non-DB.
    extra: dict = Field(default_factory=dict)
    # Chỉ cho biết secret đã được lưu hay chưa; tuyệt đối không trả ciphertext.
    # UI dùng cờ này để phân biệt ô password trống ở edit mode với connection
    # thực sự chưa có credential.
    secret_configured: bool = False
    last_test_status: str
    last_test_at: Optional[datetime] = None
    last_test_message: Optional[str] = None
    last_test_latency_ms: Optional[int] = None
    # Number of pipelines whose source_connection_id == this connection.
    # Surfaces blast-radius before delete; service enriches list/get/update
    # responses. Defaults to 0 so single-row responses without enrichment
    # (e.g. POST create — guaranteed 0) stay correct.
    pipelines_count: int = 0
    created_by: Optional[UUID] = None
    created_at: datetime
    updated_at: datetime


class ConnectionListResponse(BaseModel):
    items: list[ConnectionResponse]
    total: int
    page: int
    pages: int


class ConnectionTestInline(BaseModel):
    """Test connection bằng payload trực tiếp (chưa save).

    [081 / 2026-06-10] Cho phép db_type='file'/'rest_api' với `extra` thay cho
    host/port/username/password. Validator dưới enforce per-type.
    """

    db_type: str = Field(..., max_length=30)
    host: Optional[str] = Field(None, max_length=255)
    port: Optional[int] = Field(None, ge=1, le=65535)
    database_name: str = Field(default="", max_length=255)
    username: Optional[str] = Field(None, max_length=64)
    password: Optional[str] = Field(None, max_length=256)
    ssl_enabled: bool = False
    ca_certificate: Optional[str] = None
    conn_timeout: int = Field(default=10, ge=1, le=60)
    extra: Optional[
        Union[FileExtra, RestApiExtra, SnapshotFolderExtra, dict]
    ] = None

    @field_validator("db_type")
    @classmethod
    def _check_db_type(cls, v: str) -> str:
        return _validate_db_type(v)

    @model_validator(mode="after")
    def _check_per_type(self) -> "ConnectionTestInline":
        dt = self.db_type
        if dt in _RDBMS_TYPES:
            missing = []
            if not self.host:
                missing.append("host")
            if self.port is None:
                missing.append("port")
            if not self.username:
                missing.append("username")
            if not self.password:
                missing.append("password")
            if missing:
                raise ValueError(
                    f"db_type='{dt}' yêu cầu: {', '.join(missing)}"
                )
        elif dt == "file":
            if isinstance(self.extra, dict):
                self.extra = FileExtra(**self.extra)
            elif not isinstance(self.extra, FileExtra):
                raise ValueError("db_type='file' yêu cầu extra config.")
        elif dt == "rest_api":
            if isinstance(self.extra, dict):
                self.extra = RestApiExtra(**self.extra)
            elif not isinstance(self.extra, RestApiExtra):
                raise ValueError("db_type='rest_api' yêu cầu extra config.")
        elif dt == "snapshot_folder":
            if isinstance(self.extra, dict):
                self.extra = SnapshotFolderExtra(**self.extra)
            elif not isinstance(self.extra, SnapshotFolderExtra):
                raise ValueError("db_type='snapshot_folder' yêu cầu extra config.")
            missing = []
            if not self.host:
                missing.append("host")
            if self.port is None:
                missing.append("port")
            if not self.username:
                missing.append("username")
            if not self.password:
                missing.append("password")
            if missing:
                raise ValueError(
                    "db_type='snapshot_folder' yêu cầu: " + ", ".join(missing)
                )
        return self


class ConnectionTestResponse(BaseModel):
    success: bool
    message: str
    server_version: Optional[str] = None
    latency_ms: Optional[int] = None


# ─── [081 audit 2026-06-10] Schema inference cho file/rest_api ────────────
class InferredColumn(BaseModel):
    """1 cột suy luận từ sample (CSV header / JSON keys)."""

    name: str
    col_type: str = Field(
        ..., description="SeaTunnel type đoán (string/bigint/double/boolean/...)"
    )


class InferSchemaResponse(BaseModel):
    """Kết quả dò schema — FE prefill Step1FileSchema columns."""

    success: bool
    message: str
    table_name: str = Field(
        default="", description="Tên bảng gợi ý (từ filename / endpoint)"
    )
    columns: list[InferredColumn] = Field(default_factory=list)
    sample_row_count: int = 0


class PreviewDataResponse(BaseModel):
    """[081 P2 2026-06-10] Xem dữ liệu mẫu file/API trước khi tạo pipeline
    (giống Airbyte/Fivetran 'preview'). columns = tên cột theo thứ tự;
    rows = list các dòng (mỗi dòng list giá trị string-hoá theo columns)."""

    success: bool
    message: str
    columns: list[str] = Field(default_factory=list)
    rows: list[list[str]] = Field(default_factory=list)
    truncated: bool = False
