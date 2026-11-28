"""Smart Auto Incremental detector — D-056 / 2026-05-14 / Phase 3.7d.

Priority waterfall: cho mỗi bảng nguồn, đọc metadata columns đã crawl trong
`source_table_cache` rồi chọn cột incremental tốt nhất theo thứ tự:

  1. Cột tên `updated_at` (hoặc tương đương) + type timestamp/timestamptz.
  2. Cột tên `modified_at` / `last_modified` / `modified` / `updated`
     + type timestamp/timestamptz.
  3. Cột tên `created_at` + type timestamp/timestamptz — append-only signal.
  4. Cột timestamp/timestamptz bất kỳ (fallback).
  5. Cột tên `id` + type integer/bigint — monotonic ID (caution: chỉ append-only).
  Fallback: full_load (không có candidate).

Pure function — KHÔNG hit source DB. Phụ thuộc duy nhất vào
`source_table_cache.columns`. Nếu bảng chưa được crawl → trả vào
`unknown_tables` để FE banner yêu cầu user Crawl source trước.
"""
from __future__ import annotations

import re
from typing import Optional
from uuid import UUID

from app.repositories.catalog_repository import SourceTableCacheRepository
from app.schemas.pipeline import (
    DETECT_REASON_CREATED_AT,
    DETECT_REASON_INT_DATE,
    DETECT_REASON_MODIFIED_AT,
    DETECT_REASON_MONOTONIC_PK,
    DETECT_REASON_NO_CANDIDATE,
    DETECT_REASON_NO_COLUMNS,
    DETECT_REASON_OTHER_TS,
    DETECT_REASON_UPDATED_AT,
    DetectIncrementalCandidate,
    DetectIncrementalRequest,
    DetectIncrementalResponse,
    DetectIncrementalSuggestion,
    ReadPlanSuggestion,
)
from app.core.config import settings
from app.services.codegen import read_plan as rp
from app.services.codegen.seatunnel_generator import (
    _column_will_be_integer,
    _shard_count_for,
)

# Matches the pipelines.parallelism column default, so the wizard's preview of
# the reader count is the count a freshly created pipeline really gets.
_NEW_PIPELINE_READER_BUDGET = 8

# Lowercase name match — case-insensitive cho user-side naming variance.
_UPDATED_NAMES = {"updated_at", "updated_on", "update_time", "updatetime"}
_MODIFIED_NAMES = {
    "modified_at",
    "modified_on",
    "modified",
    "last_modified",
    "last_modified_at",
    "updated",
    "modify_time",
    "modifytime",
}
_CREATED_NAMES = {"created_at", "created_on", "create_time", "createtime", "inserted_at"}
_MONOTONIC_PK_NAMES = {"id", "pk", "row_id", "rowid", "seq", "sequence_id"}

# [2026-05-22] Int-date pattern — banking/insurance legacy schemas (Oracle/
# Teradata migrations) thường lưu business_date dưới dạng INT YYYYMMDD.
# Match exact business names + wildcard tên kết thúc bằng `_date` / `_dt`.
# Pure name-based — không sample data ở Layer 1.
_INT_DATE_EXACT_NAMES = {
    "business_date",
    "biz_date",
    "txn_date",
    "trans_date",
    "trade_date",
    "value_date",
    "as_of_date",
    "asof_date",
    "process_date",
    "report_date",
    "posting_date",
    "effective_date",
    "data_date",
    "snapshot_date",
    # [2026-06-11] DWH dimension-key convention (telecom OCDM, Oracle BI):
    # DAY_KEY=YYYYMMDD, MO_KEY/MONTH_KEY=YYYYMM, WK_KEY=YYYYWW — NUMBER cột,
    # tăng đơn điệu theo ngày nạp → watermark hợp lệ.
    "day_key",
    "mo_key",
    "month_key",
    "wk_key",
    "week_key",
    "date_key",
}

# Cột kỳ/ngày legacy không có một naming convention duy nhất. Không hardcode
# từng tên nghiệp vụ (KY_CUOC, KY_HOA_DON, ...); match theo token để cover cả
# `KY_*`, `*_KY`, BILLING_PERIOD, INVOICE_CYCLE và các biến thể tương tự.
_PERIOD_NAME_TOKENS = {
    "ky",
    "period",
    "cycle",
    "billing",
    "invoice",
    "bill",
}
_DAY_NAME_TOKENS = {"day", "date", "ngay"}
_MONTH_NAME_TOKENS = {"month", "monthly", "thang"}


def _name_tokens(name_lower: str) -> set[str]:
    return {token for token in re.split(r"[^a-z0-9]+", name_lower) if token}


def _encoded_date_name_kind(name_lower: str) -> Optional[str]:
    """Infer semantic format from a column name without reading source rows.

    Strong day/month conventions are deterministic. Generic billing-period
    names intentionally return ``date_key`` so the UI asks whether values are
    YYYYMMDD or YYYYMM instead of silently choosing the wrong format.
    """
    tokens = _name_tokens(name_lower)
    if "yyyymmdd" in name_lower:
        return "yyyymmdd"
    if "yyyymm" in name_lower:
        return "yyyymm"
    if (
        name_lower in {"mo_key", "month_key"}
        or name_lower.endswith("mo_key")
        or name_lower.endswith("month_key")
        or "monthkey" in name_lower
        or bool(tokens & _MONTH_NAME_TOKENS)
    ):
        return "yyyymm"
    if name_lower in {"wk_key", "week_key"} or name_lower.endswith("week_key"):
        return "date_key"
    if (
        name_lower in _INT_DATE_EXACT_NAMES
        or name_lower.endswith("day_key")
        or name_lower.endswith("date_key")
        or "daykey" in name_lower
        or "datekey" in name_lower
        or bool(tokens & _DAY_NAME_TOKENS)
    ):
        return "yyyymmdd"
    if (
        tokens & _PERIOD_NAME_TOKENS
        or name_lower.startswith("ky")
        or any(marker in name_lower for marker in ("period", "cycle", "billing", "invoice"))
    ):
        return "date_key"
    return None


def _is_int_date_name(name_lower: str) -> bool:
    if _encoded_date_name_kind(name_lower) is not None:
        return True
    # Suffix match — `business_date`, `created_dt`, `txn_dt`, `x_day_key`, ...
    return (
        name_lower.endswith("_date")
        or name_lower.endswith("_dt")
        or name_lower.endswith("day_key")
        or name_lower.endswith("date_key")
        or name_lower.endswith("month_key")
    )

# [D-056 Phase 2 / 2026-05-14] Soft-delete signal candidates.
# Ưu tiên timestamp `deleted_at` (cho phép distinguish multiple deletes theo
# thời gian); fallback boolean `is_deleted`. Match case-insensitive theo tên.
_DELETED_TS_NAMES = {"deleted_at", "deleted_on", "delete_time", "deletetime"}
_DELETED_BOOL_NAMES = {"is_deleted", "deleted", "is_removed", "removed"}
_BOOL_TYPES = ("bool", "boolean", "tinyint")

_TS_TYPES = ("timestamp", "timestamptz", "datetime", "date")
_INT_TYPES = ("bigint", "integer", "int", "smallint", "serial", "bigserial", "int4", "int8")
# NUMBER / NUMBER(p) / NUMBER(p,0) / NUMERIC(p) / DECIMAL(p,0) — integer-ish.
_NUMERIC_INT_RE = re.compile(r"^(number|numeric|decimal)(\s*\(\s*\d+\s*(,\s*0\s*)?\))?$")

_NUMERIC_TYPES = (
    "number",
    "numeric",
    "decimal",
    "float",
    "double",
    "real",
)
_STRING_TYPES = ("char", "varchar", "nvarchar", "text", "string")


def _is_timestamp(data_type: Optional[str]) -> bool:
    if not data_type:
        return False
    dt = data_type.lower()
    return any(t in dt for t in _TS_TYPES)


def _is_integer(data_type: Optional[str]) -> bool:
    if not data_type:
        return False
    dt = data_type.lower()
    if any(t in dt for t in _INT_TYPES):
        return True
    # [2026-06-11] Oracle/legacy DWH: NUMBER / NUMBER(p) / NUMBER(p,0) và
    # NUMERIC/DECIMAL scale 0 đều là integer về ngữ nghĩa. Bare NUMBER (không
    # precision) chấp nhận — date-key OCDM khai báo kiểu này; name-match
    # (_is_int_date_name) mới là signal chính, type chỉ cần "số".
    return bool(_NUMERIC_INT_RE.match(dt))


def _is_boolean(data_type: Optional[str]) -> bool:
    if not data_type:
        return False
    dt = data_type.lower()
    return any(t in dt for t in _BOOL_TYPES)


def _data_type_family(data_type: Optional[str]) -> str:
    """Normalize heterogeneous JDBC/Oracle type labels for UI decisions."""
    if not data_type:
        return "unknown"
    dt = re.sub(r"\s+", " ", data_type.strip().lower())
    if "timestamp" in dt or "datetime" in dt:
        return "datetime"
    if dt == "date" or dt.startswith("date("):
        return "date"
    # TINYINT thường được dùng làm cờ 0/1. Phải nhận boolean trước integer
    # để không vô tình cho cột trạng thái vào danh sách watermark.
    if _is_boolean(dt):
        return "boolean"
    if _is_integer(dt):
        return "integer"
    if any(token in dt for token in _NUMERIC_TYPES):
        return "number"
    if any(token in dt for token in _STRING_TYPES):
        return "string"
    return "unsupported"


def infer_watermark_value_kind(
    column_name: Optional[str], data_type: Optional[str]
) -> str:
    """Return the safest UI semantic without querying source data."""
    name = (column_name or "").strip().lower()
    family = _data_type_family(data_type)
    if family == "datetime":
        return "iso_datetime"
    if family == "date":
        return "iso_date"

    encoded = _encoded_date_name_kind(name)
    if encoded is not None and family in {"integer", "number", "string", "unknown"}:
        return encoded

    # ISO datetime persisted in VARCHAR is allowed only when the name strongly
    # signals a change timestamp. The UI still marks it as requiring review.
    if family == "string" and (
        name.endswith("_at")
        or "timestamp" in name
        or "datetime" in name
        or name.endswith("_time")
    ):
        return "iso_datetime"
    if family == "integer":
        return "integer"
    if family == "number":
        return "number"
    return "unknown"


def watermark_column_capability(
    column_name: Optional[str], data_type: Optional[str]
) -> tuple[str, bool, bool, str]:
    """Return (value_kind, eligible, needs_confirmation, user-facing hint).

    `eligible` is decided by the TYPE, which is the portable way to decide it —
    a date/timestamp, a number, or text that demonstrably holds a date. Plain
    text is refused: `>` on it compares alphabetically ('B10' before 'B9'), so
    it drops rows without ever failing. Confluent's JDBC Source connector, the
    reference implementation for batch incremental, accepts exactly a numeric
    column (`incrementing`) or a timestamp (`timestamp`) and validates both.
    Naming never decides eligibility — that made period columns unusable at
    any customer whose columns are not named in English or Vietnamese; it only
    feeds `watermark_confidence`, which ranks and warns.

    `needs_confirmation` answers one narrow question: is this an encoded date
    whose FORMAT the wizard still has to know (YYYYMM vs YYYYMMDD)? It is not
    a generic "we are unsure" flag — a plain integer counter carries no date
    format at all, so asking is nonsense, and the wizard used to block on that
    answer.

    The "may not be monotonic" warning stays in `hint` and in
    `watermark_confidence`; for a numeric column it is a caveat, not a gate.
    """
    kind = infer_watermark_value_kind(column_name, data_type)
    family = _data_type_family(data_type)
    name = (column_name or "").strip().lower()
    encoded_kind = _encoded_date_name_kind(name)

    if family in {"date", "datetime"}:
        return (
            kind,
            True,
            False,
            "Chỉ dùng khi cột được cập nhật theo dữ liệu mới hoặc thay đổi.",
        )
    if encoded_kind is not None and family in {"integer", "number"}:
        if kind == "date_key":
            return (kind, True, True, "Cột kỳ dạng số; cần chọn YYYYMMDD hoặc YYYYMM.")
        return (kind, True, False, "Tên cột cho thấy giá trị ngày/kỳ có thứ tự.")
    if family == "integer" and name in _MONOTONIC_PK_NAMES:
        return (
            kind,
            True,
            False,
            "Chỉ dùng nếu ID/sequence được cấp tăng dần và bảng chỉ thêm mới.",
        )
    if family == "string" and kind == "date_key":
        return (
            kind,
            True,
            True,
            "Cột dạng chữ có dấu hiệu lưu ngày/kỳ; cần xác nhận định dạng.",
        )
    if family == "string" and kind in {"yyyymmdd", "yyyymm", "iso_date", "iso_datetime"}:
        # The type is text but the name (`NGAY_TAO`, `updated_at`, `*_key`)
        # says it holds a date, so a shape was assumed. Text that really does
        # hold a zero-padded date orders correctly, so this stays a valid
        # cursor; the operator only overrides if the source writes it
        # differently.
        return (
            kind,
            True,
            False,
            "Cột dạng chữ mang tên ngày/kỳ; giả định theo tên. Đổi nếu nguồn ghi khác.",
        )
    # Below here the metadata carries no date signal at all.
    if family in {"integer", "number"}:
        return (
            kind,
            True,
            False,
            "Kiểu số không tự chứng minh cột luôn tăng. Chỉ chọn nếu bạn biết "
            "giá trị không bị dùng lại — mã trạng thái hay số hiệu bản sửa đổi "
            "thì không đạt.",
        )
    if family == "string":
        # [2026-09-05] Plain text is not a cursor. Above this line a string
        # column stays selectable when something shows it carries a date — an
        # encoded-period name, or an ISO/timestamp name. What is left here is
        # text with no date evidence at all: a name, a status, a business code.
        #
        # `>` on such a column compares alphabetically, so `TEN_TT >
        # 'Đang hoạt động'` silently skips every row sorting before it, and
        # 'B10' never comes after 'B9'. It loses rows without failing, which is
        # the worst way for an ingestion job to be wrong.
        #
        # This is a rule about the TYPE, not about the name — the portable kind.
        # The Confluent JDBC Source connector, the reference implementation for
        # batch incremental, offers exactly two modes and validates both:
        # `incrementing` requires a numeric column, `timestamp` requires a
        # timestamp. Neither accepts text. Airbyte, Fivetran, Sling and Glue all
        # document the same requirement.
        #
        # Filtering on a text column is still a legitimate thing to want — it is
        # what the source filter (`where_filter`) is for, and the hint says so.
        return (
            kind,
            False,
            False,
            "Cột chữ so sánh theo bảng chữ cái nên không làm mốc tăng dần được "
            "('B9' đứng sau 'B10'), dễ bỏ sót dòng mà không báo lỗi. Cần lọc "
            "theo cột này thì dùng “Lọc thêm” ở phần nâng cao.",
        )
    if family == "unknown":
        # No cached type at all (stale crawl, or a column the operator typed
        # by hand). The operator knows more than the cache here.
        return (
            kind,
            True,
            False,
            "Chưa có kiểu dữ liệu trong bộ nhớ đệm. Crawl lại nguồn để hệ "
            "thống kiểm tra giúp, hoặc tự xác nhận cột này luôn tăng.",
        )
    if family == "boolean":
        return (
            kind,
            False,
            False,
            "Cột cờ đúng/sai chỉ có hai giá trị nên không thể làm mốc tăng dần.",
        )
    return (
        kind,
        False,
        False,
        "Kiểu dữ liệu này không so sánh theo thứ tự được nên không làm mốc được.",
    )


def watermark_confidence(
    column_name: Optional[str], data_type: Optional[str]
) -> str:
    """'proven' when metadata establishes ordering, else 'unverified'.

    Kept separate from selectability so the picker can still lead with the
    columns worth trusting without taking the choice away from the operator.
    A date/timestamp orders by definition; a numeric or text column only earns
    `proven` when the name says it carries a date, period or sequence — which
    is a hint about this estate's conventions, never a rule about the world.
    """
    family = _data_type_family(data_type)
    name = (column_name or "").strip().lower()
    if family in {"date", "datetime"}:
        return "proven"
    if _encoded_date_name_kind(name) is not None and family in {
        "integer", "number", "string",
    }:
        return "proven"
    if family == "integer" and name in _MONOTONIC_PK_NAMES:
        return "proven"
    return "unverified"


_DATE_ENCODINGS = {"yyyymmdd", "yyyymm", "iso_date", "iso_datetime"}


def _candidate_model(col: dict, reason: str) -> DetectIncrementalCandidate:
    from app.services.codegen.watermark_stats import profile_from_cached_column

    kind, eligible, needs_confirmation, hint = watermark_column_capability(
        col.get("name"), col.get("data_type")
    )
    confidence = watermark_confidence(col.get("name"), col.get("data_type"))
    family = _data_type_family(col.get("data_type"))
    profile = profile_from_cached_column(col)
    encoding = (profile or {}).get("encoding")
    # The values outrank the name: they settle YYYYMM vs YYYYMMDD, and a
    # date-named surrogate key (NGAY_ID = 4567) is not a date at all.
    if eligible and family in {"integer", "number", "string", "unknown"}:
        if encoding in _DATE_ENCODINGS:
            kind, needs_confirmation, confidence = encoding, False, "proven"
        elif encoding == "integer" and family in {"integer", "number"}:
            kind, needs_confirmation = family, False
    return DetectIncrementalCandidate(
        column=col.get("name", ""),
        data_type=col.get("data_type"),
        reason=reason,
        value_kind=kind,
        eligible_as_watermark=eligible,
        requires_format_confirmation=needs_confirmation,
        eligibility_hint=hint,
        watermark_confidence=confidence,
        value_profile=profile,
    )


def _detect_delete_signal(columns: list[dict]) -> Optional[str]:
    """Tìm cột soft-delete signal: timestamp `deleted_at` > boolean `is_deleted`.

    Trả tên cột (case-sensitive như cache) hoặc None nếu không có."""
    ts_match: Optional[str] = None
    bool_match: Optional[str] = None
    for col in columns:
        name = (col.get("name") or "").lower()
        dtype = col.get("data_type")
        if name in _DELETED_TS_NAMES and _is_timestamp(dtype):
            ts_match = col.get("name")
            break  # ưu tiên timestamp, dừng sớm
        if name in _DELETED_BOOL_NAMES and _is_boolean(dtype):
            bool_match = bool_match or col.get("name")
    return ts_match or bool_match


def _has_primary_key(columns: list[dict]) -> bool:
    """Cache row crawled sau Phase 2 có flag `is_primary_key`. Trước đó không
    có → trả False (codegen sẽ giữ `>` legacy)."""
    return any(c.get("is_primary_key") is True for c in columns)


def _classify_column(col: dict) -> Optional[tuple[int, str]]:
    """Trả (priority_rank, reason_code) hoặc None nếu cột không phải candidate.

    Rank 0 = tốt nhất (updated_at). Caller chọn cột rank nhỏ nhất."""
    name = (col.get("name") or "").lower()
    dtype = col.get("data_type")
    if name in _UPDATED_NAMES and _is_timestamp(dtype):
        return (0, DETECT_REASON_UPDATED_AT)
    if name in _MODIFIED_NAMES and _is_timestamp(dtype):
        return (1, DETECT_REASON_MODIFIED_AT)
    if name in _CREATED_NAMES and _is_timestamp(dtype):
        return (2, DETECT_REASON_CREATED_AT)
    if _is_timestamp(dtype):
        return (3, DETECT_REASON_OTHER_TS)
    # [2026-05-22] Int-date pattern (e.g. business_date INT 20260101) — rank
    # giữa generic timestamp (3) và monotonic PK (5). Append-only signal
    # nhưng SEMANTIC hơn `id` vì gắn liền business day.
    if _is_integer(dtype) and _is_int_date_name(name):
        return (4, DETECT_REASON_INT_DATE)
    if name in _MONOTONIC_PK_NAMES and _is_integer(dtype):
        # Monotonic ID rank thấp nhất — append-only only, không catch UPDATE.
        return (5, DETECT_REASON_MONOTONIC_PK)
    return None


def _suggest_for_columns(columns: list[dict]) -> tuple[str, Optional[str], str, list[DetectIncrementalCandidate]]:
    """Apply waterfall trên list columns đã có metadata.

    Returns (sync_mode, watermark_column, reason, candidates).
    `candidates` = mọi cột candidate sort theo rank → cho FE dropdown override.
    """
    if not columns:
        return ("full_load", None, DETECT_REASON_NO_COLUMNS, [])

    candidates: list[tuple[int, dict, str]] = []
    for col in columns:
        c = _classify_column(col)
        if c is not None:
            rank, reason = c
            candidates.append((rank, col, reason))
    if not candidates:
        return ("full_load", None, DETECT_REASON_NO_CANDIDATE, [])

    candidates.sort(key=lambda x: x[0])
    best_rank, best_col, best_reason = candidates[0]
    cand_models = [_candidate_model(c, reason) for _, c, reason in candidates]
    return ("incremental", best_col.get("name"), best_reason, cand_models)


class IncrementalDetector:
    def __init__(self, cache_repo: SourceTableCacheRepository):
        self.cache_repo = cache_repo

    async def detect(
        self, payload: DetectIncrementalRequest
    ) -> DetectIncrementalResponse:
        return await detect_for_tables(
            self.cache_repo,
            payload.connection_id,
            [(t.source_schema, t.source_table) for t in payload.tables],
        )


def _read_plan_model(
    cached: dict, sync_mode: str, watermark: Optional[str],
) -> Optional[ReadPlanSuggestion]:
    """Plan the parallel read for a table the wizard is about to configure.

    The budget is the size tier a new pipeline will actually get, not the
    system ceiling: showing "20 luồng" for a table that will be rendered with
    eight would make the explanation the operator reads untrue on day one.
    """
    columns = cached.get("columns") or []
    if not columns:
        return None
    row_count = int(cached.get("row_count_est") or 0)
    budget = min(
        _shard_count_for(row_count),
        settings.BATCH_SOURCE_MAX_READER_BUDGET,
        _NEW_PIPELINE_READER_BUDGET,
    )
    plan = rp.plan_read(
        columns=columns,
        row_count=row_count,
        reader_budget=budget,
        sync_mode=sync_mode,
        watermark_column=watermark,
        partition_strategy=cached.get("partition_strategy"),
        partition_count=int(cached.get("partition_count") or 0),
        is_integer=lambda c: _column_will_be_integer(c, None),
    )
    return ReadPlanSuggestion(
        strategy=plan.strategy,
        key=plan.key,
        readers=plan.readers,
        domain=plan.domain,
        reason=plan.reason,
        confidence=plan.confidence,
        evidence=plan.evidence,
    )


async def detect_for_tables(
    cache_repo: SourceTableCacheRepository,
    connection_id: UUID,
    tables: list[tuple[Optional[str], str]],
) -> DetectIncrementalResponse:
    """Bulk detect — fetch đúng các bảng được chọn trong một cache query."""
    rows = await cache_repo.list_by_pairs(connection_id, tables)
    by_key: dict[tuple[Optional[str], str], dict] = {}
    for r in rows:
        by_key[(r.schema_name, r.table_name)] = {
            "columns": r.columns or [],
            "row_count_est": r.row_count_est or 0,
            "partition_strategy": r.partition_strategy,
            "partition_count": r.partition_count or 0,
        }

    suggestions: list[DetectIncrementalSuggestion] = []
    unknown: list[str] = []
    for schema, table in tables:
        cached = by_key.get((schema, table))
        if cached is None:
            unknown.append(f"{schema or ''}.{table}")
            continue
        mode, wm, reason, candidates = _suggest_for_columns(cached["columns"])
        # [D-056 Phase 2] enrich với delete signal + PK info — FE Step 3 dùng
        # để enable dropdown "Delete handling" cho từng row.
        delete_signal = _detect_delete_signal(cached["columns"])
        has_pk = _has_primary_key(cached["columns"])
        suggestions.append(
            DetectIncrementalSuggestion(
                source_schema=schema,
                source_table=table,
                suggested_sync_mode=mode,
                suggested_watermark=wm,
                reason=reason,
                candidates=candidates,
                delete_signal_column=delete_signal,
                has_primary_key=has_pk,
                # [2026-06-11] FE dropdown watermark: cho chọn mọi cột.
                all_columns=[
                    _candidate_model(c, "")
                    for c in cached["columns"]
                    if c.get("name")
                ],
                read_plan=_read_plan_model(cached, mode, wm),
            )
        )
    return DetectIncrementalResponse(
        suggestions=suggestions, unknown_tables=unknown
    )
