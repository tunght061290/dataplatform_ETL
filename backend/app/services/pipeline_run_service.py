"""Pipeline trigger + runs service (M2-D Phase 3.1).

HTTP flow persists a queued run envelope and launches a lightweight Dagster
dispatch. Worker flow resolves source metadata/secrets/HOCON, then launches
the ingestion job against that same business run row.

Bảo mật: plaintext password CHỈ tồn tại trong scope hàm trigger(); stored
seatunnel_job_config giữ nguyên placeholders; logs/runs response KHÔNG trả HOCON.
"""
from __future__ import annotations

import base64
import binascii
import json
import re
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Optional
from uuid import UUID, uuid4
from zoneinfo import ZoneInfo

import structlog
from sqlalchemy import text

from app.core.config import settings
from app.core.exceptions import (
    AppException,
    ConflictException,
    NotFoundException,
    ValidationException,
)
from app.core.security import decrypt_password
from app.integrations.dagster_client import DagsterClient, DagsterClientError
from app.models.connection import Connection
from app.models.pipeline import Pipeline
from app.models.pipeline_run import PipelineRun
from app.models.pipeline_table import PipelineTable, PipelineTableRun
from app.repositories.catalog_repository import SourceTableCacheRepository
from app.repositories.connection_repository import ConnectionRepository
from app.repositories.pipeline_repository import PipelineRepository
from app.repositories.pipeline_run_repository import PipelineRunRepository
from app.repositories.pipeline_table_repository import (
    PipelineTableRepository,
    PipelineTableRunRepository,
)
from app.modules.audit.service import AuditService
from app.services.batch_drift_service import (
    BatchDriftService,
    SourceObjectsUnreadable,
    raise_if_blocked,
)
from app.services.codegen import numeric_profile as np_svc
from app.services.codegen.seatunnel_generator import (
    build_table_where,
    generate_seatunnel_hocon_dispatch,
    generate_seatunnel_hocon_for_tables,
    estimate_table_readers,
    generate_seatunnel_waves,
    independent_table_jobs,
    pick_split_strategy,
    table_job_reader_budget,
)
from app.services.codegen.partition_values import resolve_partition_values
from app.services.codegen.split_bounds import fetch_split_bounds, tables_needing_bounds
from app.services.codegen.source_sessions import (
    ensure_source_session_limit,
)
from app.services.batch_schema_policy import read_schema_policy
from app.services.codegen.source_columns import (
    apply_lake_target_hints,
    fetch_columns_by_table,
    fill_uncached_oracle_columns,
    fetch_row_count_by_table,
)
from app.services.oracle_index_health import ensure_index_health
from app.services.singlestore_backfill import (
    WatermarkDeleteTarget,
    delete_watermark_range,
    physical_sink_name,
)
from app.services.singlestore_target_guard import (
    SingleStoreTargetGuardError,
    assert_pipeline_targets_safe,
)
from app.utils.naming import effective_sink_table_prefix

logger = structlog.get_logger()

_IN_FLIGHT_TRIGGER_STATUSES = {
    "pending",
    "queued",
    "waiting_source",
    "running",
    "canceling",
}


class SourceConnectionBusyException(ValidationException):
    """A source-level concurrency budget is currently occupied."""


def _iceberg_full_load_fanout_targets(
    hocons: list[str], full_load_targets: list[str]
) -> list[str]:
    """Return ``namespace.table`` targets with parallel APPEND sink vertices.

    Counting is per SeaTunnel job/wave: the same target appearing once in two
    sequential waves is not concurrent.  Filtering through the run's exact
    full-load target list prevents an incremental discrete-domain job (which
    also uses APPEND sinks) from ever entering the destructive reset path.
    """
    allowed = set(full_load_targets)
    targets: set[str] = set()
    for raw in hocons:
        try:
            config = json.loads(raw)
        except (json.JSONDecodeError, TypeError):
            # Legacy/test records can carry free-form HOCON rather than the
            # JSON-form HOCON emitted by the current generator.  They cannot
            # express this new explicit fan-out contract, so keep the old
            # behavior instead of blocking an otherwise valid trigger.
            continue
        counts: dict[tuple[str, str], int] = {}
        for sink in config.get("sink") or []:
            if sink.get("plugin_name") != "Iceberg":
                continue
            if sink.get("data_save_mode") != "APPEND_DATA":
                continue
            namespace = str(sink.get("namespace") or "")
            table = str(sink.get("table") or "")
            if table not in allowed or not namespace:
                continue
            key = (namespace, table)
            counts[key] = counts.get(key, 0) + 1
        targets.update(
            f"{namespace}.{table}"
            for (namespace, table), count in counts.items()
            if count > 1
        )
    return sorted(targets)


def _source_busy_exception(
    busy: tuple[PipelineRun, str], detail: str = ""
) -> SourceConnectionBusyException:
    busy_run, busy_pipeline_name = busy
    return SourceConnectionBusyException(
        f"DB nguồn đang được pipeline '{busy_pipeline_name}' dùng ở "
        f"run #{busy_run.run_number} ({busy_run.status}). Hệ thống "
        "tuần tự hóa các pipeline cùng connection để không vượt "
        "ngân sách JDBC session/I/O đã thống nhất với DBA."
        + (f" {detail}" if detail else "")
    )



# [2026-06-23] Dagster run status (DagsterRunStatus enum name) → platform
# terminal status. Dùng để đối soát run mồ côi: khi job Dagster đã terminal
# nhưng platform row còn kẹt in-flight (vd cancel xảy ra sau khi job đã chết →
# 'canceling' không bao giờ được asset-loop flip). Đây là root cause run kẹt
# canceling/pending chặn trigger vĩnh viễn.
_DAGSTER_TERMINAL_MAP = {
    "SUCCESS": "success",
    "FAILURE": "failed",
    "CANCELED": "canceled",
    "CANCELLED": "canceled",
}


def _encode_cursor(created_at: datetime, run_id: UUID) -> str:
    """[Plan A D5] Opaque base64url cursor for firehose pagination.

    Format: base64url(`{iso_created_at}|{uuid}`). Opaque to clients —
    they pass it back verbatim. Reason for embedding both fields: tuple
    keyset on `(created_at, id) < (cur_created, cur_id)` needs both halves
    to disambiguate ties (two runs created in the same microsecond).
    """
    payload = f"{created_at.isoformat()}|{run_id}".encode()
    return base64.urlsafe_b64encode(payload).rstrip(b"=").decode()


def _decode_cursor(cursor: str) -> tuple[datetime, UUID]:
    """Inverse of `_encode_cursor`. Raises ValidationException on tamper."""
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        raw = base64.urlsafe_b64decode(padded.encode()).decode()
        created_str, uuid_str = raw.split("|", 1)
        return datetime.fromisoformat(created_str), UUID(uuid_str)
    except (binascii.Error, ValueError, UnicodeDecodeError) as e:
        raise ValidationException(f"Invalid cursor: {e}") from None


# [Bug 2 fix 2026-05-26] Multi-table per-table watermark placeholder. Codegen
# emits `${LAST_WATERMARK__<sink_table>}` (seatunnel_generator.py:183). Trước
# fix này không có substitution nào replace placeholder per-table → HOCON gửi
# SeaTunnel còn nguyên literal trong WHERE → source DB error hoặc filter sai.
_PER_TABLE_WM_RE = re.compile(r"\$\{LAST_WATERMARK__([A-Za-z0-9_]+)\}")
_PER_TABLE_WM_QUOTED_RE = re.compile(r"'\$\{LAST_WATERMARK__([A-Za-z0-9_]+)\}'")

# [Bug 4 fix 2026-05-26] First-run-empty-watermark clause stripping.
# Codegen emits exactly `<watermark_column> > '${LAST_WATERMARK...}'`. On first
# run watermark is "" → naïve string substitution produces `<col> > ''` which
# PG rejects for non-text columns (timestamp/int/date) BEFORE the query even
# runs, because SeaTunnel calls `prepareStatement(query).getMetaData()` to
# introspect columns → `ERROR: invalid input syntax for type timestamp: ""`.
# Strategy: when watermark is empty, regex-replace the WHOLE clause with
# `1=1` (no-op filter that PG happily parses for any column type). Pattern
# matches `<identifier> > '<placeholder>'` — column name has no spaces so the
# `[\w.]+` capture is safe; quoting is from the codegen emit, not user input.
# [2026-06-11 backfill] Giá trị backfill đi vào SQL WHERE nguồn do codegen
# substitute. Giữ charset chặt; pre-delete SingleStore dùng bind parameters.
_BACKFILL_VALUE_RE = re.compile(r"^[\w\-:. ]{1,64}$")
_GLOBAL_WM_CLAUSE_RE = re.compile(r"([\w.\"]+)\s*>=?\s*'\$\{LAST_WATERMARK\}'")
_PER_TABLE_WM_CLAUSE_RE = re.compile(
    r"([\w.\"]+)\s*>=?\s*'\$\{LAST_WATERMARK__([A-Za-z0-9_]+)\}'"
)
# [2026-09-05] Upper bound emitted next to the lower one — see
# `ceiling_value_for_kind`. Always preceded by ` AND ` because codegen only
# ever appends it after the `>` clause, so swallowing that connector leaves a
# valid WHERE when the clause is dropped. A backfill replaces the whole `>`
# clause with its own explicit range, so the ceiling is dropped there too
# rather than fighting the range's own upper bound.
_PER_TABLE_CEILING_CLAUSE_RE = re.compile(
    r"\s+AND\s+[\w.\"]+\s*<=\s*'\$\{WM_CEILING__([A-Za-z0-9_]+)\}'"
)


@dataclass(frozen=True)
class BackfillTableSpec:
    table_id: UUID
    backfill_from: str
    backfill_to: Optional[str] = None


def _oracle_rowid_table_kind_ok(pipe, source_conn, table) -> bool:
    """A plain Oracle full load: no filter, no source set (ROWID tiles the table)."""
    return not (
        source_conn.db_type != "oracle"
        or (getattr(table, "sync_mode", None) or pipe.sync_mode) != "full_load"
        or (getattr(table, "where_filter", None) or "").strip()
        or (getattr(pipe, "where_filter", None) or "").strip()
        or getattr(table, "source_set", None)
    )


# Automatic read split, as on the SingleStore stack since 05/11/2026 (PHANGIAO_KH
# 123 -> 76 min, then 16 readers ~50 min; DB_LIENHE_MD 528 M rows in 7 min). Only
# Oracle; other source types keep their read. A table can opt out with
# read_split_mode='off'.
_ORACLE_ROWID_AUTO_MIN_ROWS = 5_000_000
_ORACLE_ROWID_RUN_BUDGET_SEC = 120
_ORACLE_ROWID_SERVED_CHECK_SEC = 20


def _declares_read_split(pipe, table) -> bool:
    """Whether the operator set how this table is read (a key, bounds or values)."""
    return any(
        getattr(obj, name, None) not in (None, "")
        for obj, names in (
            (table, ("partition_column", "partition_values", "partition_lower_bound",
                     "partition_upper_bound", "partition_splits")),
            (pipe, ("partition_column",)),
        )
        for name in names
    )


def _oracle_rowid_auto_reason(pipe, source_conn, table, domain, row_count) -> str | None:
    """None when this table may read ROWID slices automatically, else why not."""
    from app.services.codegen import source_segments as sseg

    if getattr(source_conn, "db_type", None) != "oracle":
        return "source_type"
    if (getattr(table, "read_split_mode", None) or "") == "off":
        return "table_off"
    if not settings.BATCH_ORACLE_ROWID_AUTO_ENABLED:
        return "platform_off"
    if not _oracle_rowid_table_kind_ok(pipe, source_conn, table):
        return "not_plain_full_load"
    if getattr(table, "id", None) is None:
        return "not_declared_table"
    if not isinstance(domain, sseg.SegmentPlan):
        if domain is not None:
            return "not_physical_segments"
        # A plain table with no split of its own: read by one reader for the
        # whole load. ROWID slices tile it without a business column. A key the
        # operator or the planner chose keeps it.
        if _declares_read_split(pipe, table):
            return "split_configured"
    if int(row_count or 0) < _ORACLE_ROWID_AUTO_MIN_ROWS:
        return "small"
    return None


def _effective_sink(table) -> str:
    version = int(getattr(table, "sink_version", 1) or 1)
    return table.sink_table if version <= 1 else f"{table.sink_table}_v{version}"


async def _served_on_lake(pipe, table) -> bool:
    """Whether the table's Iceberg main has a snapshot: its load goes on a WAP branch.

    A table with nothing served loads straight into main, where a ROWID read
    could not be held back after the topology check; it keeps its read.
    """
    import asyncio

    from app.core.lake_namespaces import ingest_namespace
    from orchestration.assets._iceberg_branch_ops import main_head

    namespace = pipe.sink_database or ingest_namespace()
    try:
        head = await asyncio.wait_for(
            asyncio.to_thread(main_head, namespace, _effective_sink(table)),
            timeout=_ORACLE_ROWID_SERVED_CHECK_SEC,
        )
    except Exception as exc:  # noqa: BLE001 — unknown is not served
        logger.warning("oracle_rowid_served_check_failed", table=table.sink_table, error=str(exc)[:200])
        return False
    return head is not None


def _full_load_sink_targets(pipe: Pipeline, tables: list) -> list[str]:
    """Resolve exactly the physical full-load targets for this run subset.

    This must be derived after table filtering.  Looking only at the parent
    pipeline mode can truncate incremental tables in a mixed/backfill run.
    """
    if tables:
        return [
            physical_sink_name(t)
            for t in tables
            if (getattr(t, "sync_mode", None) or pipe.sync_mode) == "full_load"
            # A source set replaces its scope on a staging branch; it is never
            # truncated (OpenSpec 011).
            and not getattr(t, "source_set", None)
        ]
    # Backward compatibility for legacy single-table pipelines whose service
    # was constructed without PipelineTableRepository.
    if pipe.sync_mode == "full_load" and pipe.sink_table:
        return [pipe.sink_table]
    return []


def _stage_atomic_full_load_candidates(
    pipe: Pipeline, tables: list[PipelineTable]
) -> list[str]:
    """Route persistent SingleStore full-load tables through ``_vN``.

    ``sink_version > 1`` is already the guarded candidate contract used by
    schema rebuilds. Reusing it keeps codegen, preflight, metrics and
    promotion on one physical-name rule. Lazy tables have no durable
    ``pipeline_table`` row for promotion/recovery, so they deliberately stay
    on the legacy path until they are materialised as explicit tables.
    """
    if (
        settings.USE_ICEBERG_SINK
        or not settings.BATCH_SINGLESTORE_ATOMIC_FULL_LOAD_ENABLED
    ):
        return []

    staged: list[str] = []
    for table in tables:
        if getattr(table, "id", None) is None:
            continue
        if (getattr(table, "sync_mode", None) or pipe.sync_mode) != "full_load":
            continue
        current = int(getattr(table, "sink_version", 1) or 1)
        if current <= 1:
            table.sink_version = 2
        staged.append(physical_sink_name(table))
    return staged


def _merge_runtime_layout_flags(
    columns_by_table: dict[tuple[str, str], list[dict]],
    tables: list[PipelineTable],
    current_columns: dict[UUID, list[dict[str, Any]]],
) -> None:
    """Merge live layout flags into rich catalog columns in-place.

    Drift metadata deliberately keeps Oracle types compact (``NUMBER``),
    while ``source_table_cache`` carries precision/scale used by codegen.
    Only copy physical-layout booleans so type fidelity is never degraded.
    """
    for table in tables:
        live_by_name = {
            str(column.get("name")): column
            for column in current_columns.get(table.id, [])
        }
        cached = columns_by_table.get(
            (table.source_schema or "", table.source_table), []
        )
        for column in cached:
            live = live_by_name.get(str(column.get("name")))
            if live and live.get("is_partition_key"):
                column["is_partition_key"] = True


def _read_spec_value(item: Any, key: str) -> Any:
    if isinstance(item, dict):
        return item.get(key)
    return getattr(item, key, None)


def _normalize_backfill_table_specs(items: Optional[list[Any]]) -> list[BackfillTableSpec]:
    specs: list[BackfillTableSpec] = []
    for item in items or []:
        raw_table_id = _read_spec_value(item, "table_id")
        raw_from = str(_read_spec_value(item, "backfill_from") or "").strip()
        raw_to_value = _read_spec_value(item, "backfill_to")
        raw_to = str(raw_to_value).strip() if raw_to_value is not None else None
        if not raw_table_id:
            raise ValidationException("backfill_tables cần table_id cho từng bảng")
        if not raw_from:
            raise ValidationException("backfill_tables cần backfill_from cho từng bảng")
        try:
            table_id = (
                raw_table_id
                if isinstance(raw_table_id, UUID)
                else UUID(str(raw_table_id))
            )
        except ValueError as e:
            raise ValidationException(f"table_id backfill không hợp lệ: {raw_table_id}") from e
        specs.append(
            BackfillTableSpec(
                table_id=table_id,
                backfill_from=raw_from,
                backfill_to=raw_to or None,
            )
        )
    return specs


def _range_scope_filter(table) -> Optional[str]:
    """The source filter a range replace must stay within, in target names.

    The run reads `window AND where_filter`, so the replace removes that and
    no more; rows of the window outside the filter (loaded under another
    filter, or by another pipeline) are kept. A field mapping may rename a
    filter column at the target, so names are translated through it.
    """
    text = (getattr(table, "where_filter", None) or "").strip()
    if not text:
        return None
    renames: dict[str, str] = {}
    for m in getattr(table, "field_mappings", None) or []:
        if not isinstance(m, dict):
            continue
        src = str(m.get("source") or "").strip()
        sink = str(m.get("sink") or m.get("target") or src).strip()
        if src and sink and src.casefold() != sink.casefold():
            renames[src.casefold()] = sink
    if not renames:
        return text
    import sqlglot
    from sqlglot import exp

    tree = sqlglot.parse_one(f"SELECT 1 WHERE {text}")
    for column in tree.find_all(exp.Column):
        target = renames.get(column.name.casefold())
        if target:
            column.set("this", exp.to_identifier(target))
    return tree.args["where"].this.sql()


def _guard_conn_ref(source_conn) -> dict[str, Any]:
    """What a deferred numeric-guard plan says about its source: where it is
    and which connection row holds the secret — never the password. The
    Dagster op reads the password from that row in memory."""
    return {
        "connection_id": str(getattr(source_conn, "id", "") or ""),
        "host": getattr(source_conn, "host", None),
        "port": getattr(source_conn, "port", None),
        "service": getattr(source_conn, "database_name", None),
        "user": getattr(source_conn, "username", None),
    }


def _substitute_placeholders(
    hocon: str,
    *,
    source_password: Optional[str],
    sink_password: Optional[str],
    last_watermark: str,
    per_table_watermarks: Optional[dict[str, str]] = None,
    per_table_initial: Optional[dict[str, str]] = None,
    backfill_from: Optional[str] = None,
    backfill_to: Optional[str] = None,
    backfill_ranges_by_sink: Optional[dict[str, tuple[str, str]]] = None,
    per_table_value_kinds: Optional[dict[str, str]] = None,
    source_db_type: str = "",
) -> str:
    """Replace placeholders bằng plaintext. Tránh dùng f-string để KHÔNG log nhầm.

    [Bug 2 fix 2026-05-26] Hỗ trợ thêm `${LAST_WATERMARK__<sink_table>}`
    per-table — lookup từ `per_table_watermarks` dict; missing → empty string
    (consistent với legacy single-table behavior). Substitution per-table
    được áp DỌN ĐẸP qua regex để tránh leak placeholder vào source SQL.

    [Bug 4 fix 2026-05-26] First-run với watermark rỗng PHẢI strip whole
    clause thay vì leave `col > ''` — xem `_GLOBAL_WM_CLAUSE_RE` ghi chú.

    [2026-09-27] Oracle + watermark kind iso_date/iso_datetime: every bound of
    that table is spelled `TO_DATE(...)` instead of a quoted ISO string — see
    `oracle_watermark_literal`.
    """
    # [SEC 2026-06-02] HOCON được SeaTunnel parse dạng JSON → giá trị chèn phải
    # escape `\` và `"`. Password/watermark chứa các ký tự này (hoặc data bẩn)
    # sẽ phá cú pháp ("Miss <Source> config" HTTP 500) hoặc chèn token ngoài ý
    # muốn. Escape no-op với chuỗi thường nên an toàn ngược.
    def _esc(v: str) -> str:
        return v.replace("\\", "\\\\").replace('"', '\\"')

    # None keeps the credential placeholder for the Dagster op to resolve in
    # memory at submit (app.services.pipeline_secrets): a job config that
    # reaches Dagster's run storage must not carry a password.
    out = hocon
    if source_password is not None:
        out = out.replace("${SOURCE_PASSWORD}", _esc(source_password))
    if sink_password is not None:
        out = out.replace("${SINK_PASSWORD}", _esc(sink_password))

    if per_table_watermarks is None:
        per_table_watermarks = {}
    if per_table_initial is None:
        per_table_initial = {}
    if backfill_ranges_by_sink is None:
        backfill_ranges_by_sink = {}

    from app.services.oracle_watermark_literal import (
        TEMPORAL_WATERMARK_KINDS,
        oracle_temporal_literal,
    )

    temporal_sinks = (
        {
            sink
            for sink, kind in (per_table_value_kinds or {}).items()
            if kind in TEMPORAL_WATERMARK_KINDS
        }
        if source_db_type == "oracle"
        else set()
    )

    def _lit(sink_table: Optional[str], value: str) -> str:
        if sink_table in temporal_sinks:
            return oracle_temporal_literal(value)
        return f"'{_esc(value)}'"

    # [2026-06-11 backfill] Chạy lại 1 khoảng watermark cụ thể (vd 1 ngày
    # DAY_KEY=20260610): thay clause `col > '${LAST_WATERMARK…}'` bằng
    # `col >= 'from' AND col <= 'to'` cho MỌI bảng incremental của run này.
    # Caller (trigger) đã pre-delete dải đó ở dest để tránh duplicate; state
    # watermark KHÔNG bị lùi vì update_watermark đọc MAX(dest) sau run.
    # [2026-09-05] Resolve the run ceiling before anything rewrites the `>`
    # clause it sits beside. A backfill states its own explicit range, so the
    # ceiling is dropped there rather than intersecting with it; likewise for
    # any table whose kind has no clock bound, where `ceiling_value_for_kind`
    # already returned '' and no substitution value exists.
    from app.services.starrocks_watermark import ceiling_value_for_kind as _ceil

    def _apply_ceilings(text: str, *, drop_all: bool) -> str:
        def _sub(m: "re.Match[str]") -> str:
            if drop_all:
                return ""
            sink_table = m.group(1)
            kind = (per_table_value_kinds or {}).get(sink_table, "")
            value = _ceil(kind)
            if not value:
                return ""
            return m.group(0).replace(
                f"'${{WM_CEILING__{sink_table}}}'", _lit(sink_table, value)
            )

        return _PER_TABLE_CEILING_CLAUSE_RE.sub(_sub, text)

    out = _apply_ceilings(
        out,
        drop_all=backfill_from is not None or bool(backfill_ranges_by_sink),
    )

    from app.services.watermark_template import day_after

    def _upper(col: str, sink: Optional[str], hi: str) -> str:
        # A DATE/TIMESTAMP range is whole days: stop before the next one.
        after = day_after((per_table_value_kinds or {}).get(sink or ""), hi)
        if after is not None:
            return f"{col} < {_lit(sink, after)}"
        return f"{col} <= {_lit(sink, hi)}"

    if backfill_from is not None:
        hi_raw = backfill_to if backfill_to is not None else backfill_from

        def _backfill_clause(m: "re.Match[str]") -> str:
            col = m.group(1)
            sink = m.group(2) if m.re.groups >= 2 else None
            return (
                f"{col} >= {_lit(sink, backfill_from)} "
                f"AND {_upper(col, sink, hi_raw)}"
            )

        out = _GLOBAL_WM_CLAUSE_RE.sub(_backfill_clause, out)
        out = _PER_TABLE_WM_CLAUSE_RE.sub(_backfill_clause, out)

    if backfill_ranges_by_sink:
        def _backfill_table_clause(m: "re.Match[str]") -> str:
            col = m.group(1)
            sink_table = m.group(2)
            rng = backfill_ranges_by_sink.get(sink_table)
            if rng is None:
                return m.group(0)
            return (
                f"{col} >= {_lit(sink_table, rng[0])} "
                f"AND {_upper(col, sink_table, rng[1])}"
            )

        out = _PER_TABLE_WM_CLAUSE_RE.sub(_backfill_table_clause, out)

    # STRIP empty-watermark clauses FIRST, before any substitution. Order
    # matters: once `${LAST_WATERMARK}` becomes `''` the regex no longer
    # matches the placeholder text.
    # [2026-06-11 mốc bắt đầu] Lần đầu (last_watermark rỗng): nếu có mốc khởi
    # điểm → `wm_col >= initial` (inclusive) thay vì `1=1` full. GLOBAL dùng
    # mốc single-table (truyền qua per_table_initial[""] cho legacy — hiếm).
    if last_watermark == "":
        global_initial = per_table_initial.get("", "")
        if global_initial:
            gi = _esc(global_initial)
            out = _GLOBAL_WM_CLAUSE_RE.sub(
                lambda m: f"{m.group(1)} >= '{gi}'", out
            )
        else:
            out = _GLOBAL_WM_CLAUSE_RE.sub("1=1", out)

    def _maybe_strip_per_table(m: "re.Match[str]") -> str:
        col = m.group(1)
        sink_table = m.group(2)
        run_wm = per_table_watermarks.get(sink_table, "")
        if run_wm != "":
            # Đã có watermark thực → giữ placeholder, substitute `> run_wm` sau.
            return m.group(0)
        initial = per_table_initial.get(sink_table, "")
        if initial:
            # Lần đầu + có mốc bắt đầu → cận dưới inclusive (chặn full toàn bộ).
            return f"{col} >= {_lit(sink_table, initial)}"
        # Lần đầu, không mốc → full load.
        return "1=1"

    out = _PER_TABLE_WM_CLAUSE_RE.sub(_maybe_strip_per_table, out)

    if temporal_sinks:
        # The quotes belong to the literal being replaced, so match them too.
        def _sub_temporal(m: "re.Match[str]") -> str:
            sink_table = m.group(1)
            if sink_table not in temporal_sinks:
                return m.group(0)
            return oracle_temporal_literal(per_table_watermarks.get(sink_table, ""))

        out = _PER_TABLE_WM_QUOTED_RE.sub(_sub_temporal, out)

    # Now substitute the remaining (non-empty) placeholders normally.
    out = out.replace("${LAST_WATERMARK}", _esc(last_watermark))

    def _sub_per_table(m: "re.Match[str]") -> str:
        sink_table = m.group(1)
        return _esc(per_table_watermarks.get(sink_table, ""))

    out = _PER_TABLE_WM_RE.sub(_sub_per_table, out)
    return out


def _resolve_last_watermark(pipe: Pipeline) -> str:
    """Đọc watermark từ `pipeline.last_sync_state`. Default '' khi chưa từng chạy.

    [Bug 3 fix 2026-05-26] Prefer canonical key `last_watermark` (matches
    production `update_watermark` write side). Fallback `last_value` để backward
    compat với data cũ + test fixtures legacy. Trước fix này read-side dùng
    `last_value` còn write-side dùng `last_watermark` → incremental luôn fetch
    lại all rows (would explode with APPEND_DATA — masked while Bug 1 was active).
    """
    state = pipe.last_sync_state or {}
    if not isinstance(state, dict):
        return ""
    val = state.get("last_watermark")
    if val is None:
        val = state.get("last_value")
    return str(val) if val is not None else ""


def _resolve_per_table_watermarks(pipe: Pipeline) -> dict[str, str]:
    """[Bug 2 fix 2026-05-26] Return {sink_table: watermark_str} cho multi-table.

    Schema mong đợi: `last_sync_state.tables[<sink_table>] = {"last_watermark": "<str>", ...}`
    Empty dict nếu pipeline chưa từng chạy hoặc chưa có table nào complete
    incremental run thành công. Caller substitute empty string nếu key missing
    (consistent với single-table behavior).
    """
    state = pipe.last_sync_state or {}
    if not isinstance(state, dict):
        return {}
    tables = state.get("tables") or {}
    if not isinstance(tables, dict):
        return {}
    result: dict[str, str] = {}
    for sink_table, entry in tables.items():
        if isinstance(entry, dict):
            wm = entry.get("last_watermark")
            if wm is not None:
                result[str(sink_table)] = str(wm)
    return result


def _sinks_with_uncommitted_cursor(pipe: Pipeline) -> set[str]:
    """Sinks whose last run landed data but could not chalk up its watermark.

    The stored `last_watermark` for these is the one from *before* that run, so
    the next `> watermark` window overlaps rows that are already in the target.
    The overlap is only safe if the planner deletes the slice first, which it
    otherwise skips whenever the previous table run succeeded.
    """
    state = pipe.last_sync_state or {}
    if not isinstance(state, dict):
        return set()
    out: set[str] = set()
    if state.get("watermark_error") and pipe.sink_table:
        out.add(str(pipe.sink_table))
    tables = state.get("tables")
    if isinstance(tables, dict):
        for sink_table, entry in tables.items():
            if isinstance(entry, dict) and entry.get("watermark_error"):
                out.add(str(sink_table))
    return out


async def resume_cursorless_tables(
    tables: list,
    ingest_windows: dict[str, dict[str, Any]],
    per_table_wm: dict[str, str],
    target_status,
    sink_namespace: str = "",
) -> None:
    """Never let an incremental table read its whole source into a filled target.

    A table with no committed cursor, no start value and no period expression
    reads everything (`1=1`) and APPENDs it. That is right for a first load into
    an empty target and wrong everywhere else: a target filled by another ETL
    tool, or one whose cursor was lost, gets every row a second time. When the
    target already holds rows the load resumes from its MAX, which is exactly
    the cursor a successful run would have committed. A target that cannot be
    read, or whose rows carry no value in the column, stops the run.

    ``target_status`` is ``query_watermark_with_status``-shaped:
    ``[(schema, table, column)] -> {table: {"current_max", "status"}}``; on
    the Lake ``sink_namespace`` is the Iceberg namespace the targets live in.
    """
    pending = [
        t for t in tables
        if (ingest_windows.get(t.sink_table) or {}).get("mode") == "incremental"
        and (ingest_windows.get(t.sink_table) or {}).get("lo") is None
    ]
    if not pending:
        return
    statuses = await target_status(
        [(sink_namespace, physical_sink_name(t), str(t.watermark_column)) for t in pending]
    )
    refused: list[str] = []
    for table in pending:
        info = statuses.get(physical_sink_name(table)) or {}
        status = info.get("status")
        current_max = info.get("current_max")
        if status in ("missing", "empty"):
            continue  # a first load into an empty target: read it all
        if status == "present" and current_max is not None and _BACKFILL_VALUE_RE.match(
            str(current_max)
        ):
            per_table_wm[table.sink_table] = str(current_max)
            ingest_windows[table.sink_table] = {
                **ingest_windows[table.sink_table],
                "lo": str(current_max),
                "lower_inclusive": False,
                "lo_source": "target_max",
            }
            logger.warning(
                "incremental_cursor_resumed_from_target",
                sink_table=table.sink_table,
                resumed_from=str(current_max),
            )
            continue
        refused.append(
            f"{table.sink_table} ("
            + (
                "không đọc được bảng đích" if status not in ("present",)
                else f"bảng đích có dữ liệu nhưng {table.watermark_column} không có giá trị dùng được"
            )
            + ")"
        )
    if refused:
        raise ValidationException(
            "Không chạy: các bảng nạp bù sau chưa có mốc và sẽ phải đọc toàn bộ nguồn "
            "rồi nối thêm vào bảng đích — "
            + "; ".join(refused)
            + ". Hãy đặt mốc bắt đầu/kỳ cho bảng, hoặc chọn \"Nạp lại toàn bộ\"."
        )


def split_unreadable_tables(
    source_conn: Connection,
    tables: list[PipelineTable],
    exc: SourceObjectsUnreadable,
) -> Optional[tuple[list[PipelineTable], list[tuple[PipelineTable, str]]]]:
    """(readable tables, [(unreadable table, reason)]), or None to refuse.

    None when nothing is readable — there is no run to make — or when the
    error names no selected table, which means it is not understood well
    enough to route around.
    """
    broken = [
        (table, exc.objects[pair])
        for table in tables
        if (pair := BatchDriftService._oracle_pair(source_conn, table)) in exc.objects
    ]
    if not broken or len(broken) == len(tables):
        return None
    broken_ids = {id(table) for table, _ in broken}
    return [t for t in tables if id(t) not in broken_ids], broken


class PipelineRunService:
    def __init__(
        self,
        run_repo: PipelineRunRepository,
        pipe_repo: PipelineRepository,
        conn_repo: ConnectionRepository,
        dagster: Optional[DagsterClient] = None,
        table_repo: Optional[PipelineTableRepository] = None,
        table_run_repo: Optional[PipelineTableRunRepository] = None,
        cache_repo: Optional[SourceTableCacheRepository] = None,
    ):
        self.run_repo = run_repo
        self.pipe_repo = pipe_repo
        self.conn_repo = conn_repo
        # [D-028] Optional để giữ backward compat với tests cũ (single-table
        # pipelines tạo qua ORM trực tiếp, không có pipeline_tables rows). API
        # factory production luôn inject 2 repo này.
        self.table_repo = table_repo
        self.table_run_repo = table_run_repo
        # [D-033 Phase 3.6.1] Lazy pipeline expansion từ catalog cache.
        # Optional — chỉ cần khi trigger pattern/schema_all pipelines.
        self.cache_repo = cache_repo
        # Inject được trong test (mock client) — default tạo mới mỗi service.
        # Caller chịu trách nhiệm aclose nếu inject; mặc định service tự quản lý.
        self._dagster = dagster
        self._owns_dagster = dagster is None

    async def _get_dagster(self) -> DagsterClient:
        if self._dagster is None:
            self._dagster = DagsterClient()
        return self._dagster

    async def aclose(self) -> None:
        if self._owns_dagster and self._dagster is not None:
            await self._dagster.aclose()
            self._dagster = None

    # ─── [2026-06-23] Reconcile run mồ côi với Dagster ───────────────────
    async def _finalize_run_terminal(
        self, run: PipelineRun, status: str, *, reason: str
    ) -> None:
        """Đưa parent run + các sub-run còn dở về `status` terminal. Idempotent.

        Dùng khi phát hiện run kẹt in-flight nhưng orchestrator đã kết thúc.
        KHÔNG đụng watermark (chỉ run 'success' qua luồng asset mới advance).
        """
        now = datetime.now(timezone.utc)
        note = f"[reconcile {now:%Y-%m-%d %H:%M}] {reason}"
        run.status = status
        if run.finished_at is None:
            run.finished_at = now
        if run.duration_seconds is None and run.started_at is not None:
            run.duration_seconds = max(
                0, int((run.finished_at - run.started_at).total_seconds())
            )
        run.error_message = (
            (run.error_message + "\n") if run.error_message else ""
        ) + note
        await self.run_repo.update(run)
        if self.table_run_repo is not None:
            await self.table_run_repo.finalize_nonterminal(run.id, status, note)

    async def _assert_source_has_capacity(self, pipe, busy, exclude_run_id=None):
        """Refuse early only when the source has no reader left.

        Pipelines of one source share its reader budget (`source_reader_pool`);
        how many this run takes is decided at launch, once its jobs are known.
        """
        from app.services.source_reader_pool import (
            source_reader_budget,
            source_reader_usage,
        )

        source_conn = await self.conn_repo.get_by_id(pipe.source_connection_id)
        budget = source_reader_budget(source_conn) if source_conn else 1
        used, holders = await source_reader_usage(
            self.run_repo.session, pipe.source_connection_id,
            budget=budget, exclude_run_id=exclude_run_id,
        )
        if used < budget:
            return
        raise _source_busy_exception(
            busy, detail=f"Đang dùng {used}/{budget} luồng đọc: {'; '.join(holders[:4])}."
        )

    async def _reserve_source_readers(
        self, pipe, source_conn, waves, *, exclude_run_id=None,
    ) -> dict:
        """Take this run's readers from its source's budget, or refuse it for now.

        Called with the connection row locked, once the run's jobs are known.
        The count is written on the run, which gives it back by ending.
        """
        from app.services.codegen.seatunnel_generator import independent_table_jobs
        from app.services.source_reader_pool import (
            allocate,
            run_reader_need,
            source_reader_budget,
            source_reader_usage,
        )

        independent = bool(independent_table_jobs(pipe)) and len(list(waves)) > 1
        budget = source_reader_budget(source_conn)
        need = run_reader_need(waves, independent=independent)
        used, holders = await source_reader_usage(
            self.run_repo.session, pipe.source_connection_id,
            budget=budget, exclude_run_id=exclude_run_id,
        )
        readers = allocate(budget=budget, used=used, need=need, independent=independent)
        if readers is None:
            raise SourceConnectionBusyException(
                f"DB nguồn đang dùng {used}/{budget} luồng đọc ({'; '.join(holders[:4])}); "
                f"lượt này cần {need.floor} — sẽ chạy khi nguồn trả đủ luồng."
            )
        return {
            "source_claimed": True,
            "source_readers": int(readers),
            "source_reader_budget": int(budget),
            "source_readers_used_by_others": int(used),
        }

    async def _reconcile_stale_run(self, run: PipelineRun) -> bool:
        """Đối soát một run in-flight với Dagster (nguồn sự thật orchestrator).

        Nếu Dagster đã terminal (SUCCESS/FAILURE/CANCELED) trong khi platform
        row vẫn pending/queued/running/waiting_source/canceling → run mồ côi:
        finalize ngay để khớp + giải phóng guard chặn trigger.

        Trả True nếu đã finalize (caller coi run terminal). Trả False khi run
        còn sống thật HOẶC không xác định được (không có dagster_run_id / lỗi
        API) — caller giữ hành vi an toàn (chặn trigger), mạng an toàn cuối là
        orphan_run_sweeper theo tuổi. Best-effort, KHÔNG raise.
        """
        if run.status not in _IN_FLIGHT_TRIGGER_STATUSES:
            return False
        if not run.dagster_run_id:
            return False
        try:
            client = await self._get_dagster()
            info = await client.get_run_status(run.dagster_run_id)
            dstatus = (info.get("status") or "").upper()
        except AppException as e:
            # Run không tồn tại trên Dagster HOẶC API lỗi → KHÔNG đoán; để
            # sweeper theo tuổi xử lý (tránh finalize nhầm run đang sống khi
            # chỉ là blip mạng tới Dagster).
            logger.warning(
                "reconcile_dagster_query_failed",
                run_id=str(run.id),
                error=getattr(e, "message", str(e)),
            )
            return False
        terminal = _DAGSTER_TERMINAL_MAP.get(dstatus)
        if terminal is None:
            # Dagster còn STARTED/QUEUED/STARTING/CANCELING… → sống thật.
            return False
        # User đã bấm cancel (status canceling) mà job kết thúc fail/canceled
        # → 'canceled' phản ánh đúng ý định hơn 'failed'.
        if run.status == "canceling" and terminal in ("failed", "canceled"):
            terminal = "canceled"
        await self._finalize_run_terminal(
            run, terminal, reason=f"đối soát Dagster (status={dstatus})"
        )
        logger.warning(
            "stale_run_reconciled",
            run_id=str(run.id),
            dagster_status=dstatus,
            final_status=terminal,
        )
        return True

    # ─── [D-033] Lazy expand ─────────────────────────────────────────────
    async def _expand_selector(
        self,
        pipe: Pipeline,
        selector: dict[str, Any],
    ) -> list[PipelineTable]:
        """Expand `source_selector` thành list[PipelineTable] transient từ
        `source_table_cache`. KHÔNG hit source DB (D-035).

        - `pattern`: cache match glob trong `schema_name`, exclude áp sau.
        - `schema_all`: tất cả bảng trong `schema_name`.

        Returns list[PipelineTable] transient (id=None, không persist) với
        sink_table = source_table (auto-derive). Ordinal đánh theo thứ tự
        cache trả về (đã sort schema_name, table_name).
        """
        if self.cache_repo is None:
            raise ValidationException(
                "Cache repository chưa được inject — không thể expand lazy "
                "selector. Báo platform team."
            )
        schema = selector.get("schema_name")
        if not schema:
            raise ValidationException(
                "source_selector thiếu `schema_name`"
            )
        mode = selector.get("mode")
        pattern = selector.get("pattern") or "*"
        exclude = selector.get("exclude") or []
        if mode == "schema_all":
            pattern = "*"
            exclude = []
        rows = await self.cache_repo.match_pattern(
            pipe.source_connection_id,
            schema=schema,
            pattern=pattern,
            exclude=exclude,
        )
        # Sink naming has to match `PipelineService.create` exactly, or the
        # same deployment names tables two different ways depending on whether
        # the operator listed them or matched them by pattern.
        #
        # Both deployments name targets `<PREFIX>_<SCHEMA>_<TABLE>` UPPERCASE
        # (the Lake too since 2026-09-26). StarRocks resolves Iceberg table
        # names case-sensitively; the SQL Workspace maps a mis-cased name to
        # the one real table (`lake_identifier_case`), so an operator typing
        # the Oracle name still finds it.
        _derive = None
        _conn = await self.conn_repo.get_by_id(pipe.source_connection_id)
        if _conn is not None:
            _sink_prefix = effective_sink_table_prefix(_conn)
            from app.services.pipeline_service import derive_sink_table_convention

            def _derive(schema: str, table: str) -> str:  # noqa: F811
                return derive_sink_table_convention(_sink_prefix, schema, table)

        return [
            PipelineTable(
                pipeline_id=pipe.id,
                source_schema=r.schema_name,
                source_table=r.table_name,
                sink_table=(
                    _derive(r.schema_name, r.table_name)
                    if _derive is not None
                    else r.table_name
                ),
                field_mappings=[],
                where_filter=None,
                watermark_column=None,
                ordinal=i,
            )
            for i, r in enumerate(rows)
        ]

    # ─── Trigger ─────────────────────────────────────────────────────────
    async def _backfill_predelete(
        self,
        pipe: Pipeline,
        tables: list,
        lo: str,
        hi: Optional[str],
    ) -> list[str]:
        """Xóa dải watermark ở SingleStore trước khi ingest lại.

        Sink incremental là APPEND nên không xóa sẽ duplicate. Bảng đích chưa
        tồn tại được skip vì SeaTunnel sẽ tạo ở run đầu.

        - hi cho trước (backfill khoảng): xóa `wm >= lo AND wm <= hi`.
        - hi = None (mốc bắt đầu, open-ended): xóa `wm >= lo` — dùng cho lần
          chạy incremental ĐẦU có mốc, để chuyển full→incremental không nhân
          đôi (xóa từ mốc trở đi rồi nạp lại sạch).

        Giá trị được bind bằng parameter MySQL, không nối literal vào SQL.
        """
        if not _BACKFILL_VALUE_RE.match(lo) or (
            hi is not None and not _BACKFILL_VALUE_RE.match(hi)
        ):
            raise ValidationException(
                "Giá trị watermark chỉ cho phép chữ/số và _ - : . (vd 20260610 "
                "hoặc 2026-06-10 00:00:00)"
            )

        try:
            targets = [
                WatermarkDeleteTarget(
                    table_name=physical_sink_name(t),
                    watermark_column=str(t.watermark_column or ""),
                )
                for t in tables
            ]
            return await delete_watermark_range(targets, lo, hi)
        except ValidationException:
            raise
        except Exception as e:
            raise ValidationException(
                f"Backfill pre-delete thất bại — chưa trigger run: {e}"
            ) from e

    async def _numeric_guard(
        self,
        *,
        pipe: Pipeline,
        source_conn,
        run_tables: list,
        base_hocon: str,
        regen_hocon,
        watermark: str,
        per_table_wm: dict[str, str],
        per_table_initial: dict[str, str],
        backfill_from: Optional[str],
        backfill_to: Optional[str],
        backfill_ranges_by_sink: Optional[dict[str, tuple[str, str]]] = None,
        per_table_value_kinds: Optional[dict[str, str]] = None,
    ) -> tuple[str, str]:
        # Risk-only guard: building the plan is cheap and performs ZERO source
        # query in the API request. Only columns explicitly marked by a new or
        # expired profile are checked later by the Dagster worker. This closes
        # the silent-overflow gap left by the old unconditional early return,
        # without bringing the 15-30s Oracle scan back to the Run button.
        def _resolve_where_for_worker(t) -> str:
            raw = build_table_where(t, pipe.sync_mode)
            if not raw:
                return ""
            resolved = _substitute_placeholders(
                raw,
                source_password="",
                sink_password="",
                last_watermark=watermark,
                per_table_watermarks=per_table_wm,
                per_table_initial=per_table_initial,
                backfill_from=backfill_from,
                backfill_to=backfill_to,
                backfill_ranges_by_sink=backfill_ranges_by_sink,
                per_table_value_kinds=per_table_value_kinds,
                source_db_type=source_conn.db_type,
            )
            return "" if resolved.strip() == "1=1" else resolved

        risk_specs: list[dict[str, Any]] = []
        for t in run_tables:
            profile_cols = (t.numeric_profile or {}).get("columns", {})
            risk_cols = {
                c: [v["p"], v["s"], np_svc.rounding_accepted(v)]
                for c, v in profile_cols.items()
                if v.get("needs_review")
            }
            ordinal = getattr(t, "ordinal", None)
            asserted = (
                np_svc.asserted_columns(t.numeric_profile)
                if ordinal is not None else []
            )
            if not risk_cols and not asserted:
                continue
            sink_version = getattr(t, "sink_version", 1) or 1
            risk_specs.append({
                "schema": (t.source_schema or "").upper(),
                "table": t.source_table.upper(),
                "where": _resolve_where_for_worker(t),
                "cols": risk_cols,
                "pipeline_table_id": (
                    str(t.id) if getattr(t, "id", None) else None
                ),
                "sink_table": (
                    t.sink_table if sink_version <= 1
                    else f"{t.sink_table}_v{sink_version}"
                ),
                # How the codegen named this table's checked columns. The
                # worker looks for each check in the rendered job and scans
                # up front only the `cols` that are not checked as read.
                "ordinal": ordinal,
                "asserted": asserted,
                # The type each check holds the values to, clamped exactly as
                # the codegen clamps the CAST: what a value that did not fit
                # is measured against.
                "types": {
                    c: [
                        *np_svc.oracle_bounds(profile_cols[c]["p"], profile_cols[c]["s"]),
                        np_svc.rounding_accepted(profile_cols[c]),
                    ]
                    for c in asserted
                },
                # Periods and keys the loads are windowed or split by: they
                # stay whole numbers when the other columns are widened.
                "integer_columns": [
                    str(c).upper() for c in (
                        getattr(t, "watermark_column", None),
                        getattr(t, "partition_column", None),
                    ) if c
                ],
            })

        if risk_specs:
            logger.info(
                "numeric_guard_risk_plan_created",
                pipeline_id=str(pipe.id),
                tables=len(risk_specs),
                columns=sum(len(spec["cols"]) for spec in risk_specs),
            )
            return base_hocon, json.dumps({
                "version": 2,
                "mode": "risk_only",
                "conn": _guard_conn_ref(source_conn),
                "sink_namespace": pipe.sink_database or _ingest_ns(),
                "tables": risk_specs,
            })
        return base_hocon, ""

        """[2026-06-11 numeric fidelity] Guard chống tràn/làm tròn TRƯỚC khi
        chạy. Trả (base_hocon_cuối, guard_plan_json_defer).

        Per table Oracle có cột profile:
        - Slice bounded (incremental có watermark / backfill range) → guard
          INLINE (to_thread, timeout 15s/bảng, budget 30s tổng). Vi phạm →
          tự hiệu chỉnh numeric_profile + (full_load: drop sink) + regen
          HOCON + guard lại 1 lần. Còn vi phạm / sink-locked không sửa được
          → ValidationException 422 message đích danh cột.
        - Slice full / inline timeout → defer sang Dagster asset (plan JSON).
        """
        import asyncio
        import json as _json
        import time as _time

        conn_params = np_svc.conn_params_from_connection(source_conn)
        sink_ns = pipe.sink_database or _ingest_ns()

        def _resolve_where(t) -> str:
            raw = build_table_where(t, pipe.sync_mode)
            if not raw:
                return ""
            resolved = _substitute_placeholders(
                raw,
                source_password="",
                sink_password="",
                last_watermark=watermark,
                per_table_watermarks=per_table_wm,
                per_table_initial=per_table_initial,
                backfill_from=backfill_from,
                backfill_to=backfill_to,
                backfill_ranges_by_sink=backfill_ranges_by_sink,
                per_table_value_kinds=per_table_value_kinds,
                source_db_type=source_conn.db_type,
            )
            return "" if resolved.strip() == "1=1" else resolved

        def _spec(t) -> Optional[dict]:
            # (p, s, rounding_accepted) — phần tử 3 là quyết định nghiệp vụ
            # "chấp nhận làm tròn" (origin=business) cho cột mà int+frac > 38
            # bất khả bit-exact; guard sẽ bỏ check rounding, giữ check overflow.
            cols = {
                c: (v["p"], v["s"], bool(v.get("rounding_accepted")))
                for c, v in (t.numeric_profile or {}).get("columns", {}).items()
            }
            if not cols:
                return None
            mode = getattr(t, "sync_mode", None) or pipe.sync_mode
            where = _resolve_where(t)
            sink_version = getattr(t, "sink_version", 1) or 1
            sink_eff = (
                t.sink_table if sink_version <= 1
                else f"{t.sink_table}_v{sink_version}"
            )
            return {
                "schema": (t.source_schema or "").upper(),
                "table": t.source_table.upper(),
                "where": where,
                "cols": cols,
                "full_load": mode == "full_load",
                # Bounded = có watermark clause (incremental đã resolve /
                # backfill range) → đếm trên slice nhỏ được phép inline.
                "bounded": bool(where) and mode != "full_load",
                "pipeline_table_id": str(t.id) if getattr(t, "id", None) else None,
                "sink_table": sink_eff,
                "_t": t,
            }

        specs = [s for s in (_spec(t) for t in run_tables) if s]
        if not specs:
            return base_hocon, ""

        deferred: list[dict] = []
        # [2026-06-12 auto-fix] Không còn blocking list — best_fit_for_violation
        # luôn tìm ra kiểu vừa (hoặc best-effort rounding_accepted). Chỉ block
        # khi int_digits > 38 (vượt mọi decimal Iceberg — rác dữ liệu thật).
        hard_block: list[str] = []
        regen_needed = False
        inline_budget_deadline = _time.monotonic() + 30.0

        for spec in specs:
            if not spec["bounded"] or _time.monotonic() > inline_budget_deadline:
                deferred.append(spec)
                continue
            t = spec["_t"]
            for attempt in (1, 2):
                sql = np_svc.build_guard_sql(
                    spec["schema"], spec["table"], spec["cols"], spec["where"],
                )
                try:
                    row = await asyncio.to_thread(
                        np_svc.run_guard_sync, conn_params, sql,
                        np_svc.INLINE_GUARD_TIMEOUT_SEC,
                    )
                except Exception as e:  # noqa: BLE001 — timeout/transient
                    logger.info(
                        "numeric_guard_deferred",
                        table=spec["table"], error=str(e)[:120],
                    )
                    deferred.append(spec)
                    break
                violations = np_svc.parse_guard_row(row, spec["cols"])
                if not violations:
                    break

                # [2026-06-12] Dùng best_fit_for_violation: bit-exact nếu có,
                # best-effort rounding_accepted nếu int+frac > 38, None chỉ khi
                # int_digits > 38 (tuyệt đối bất khả — cần người xem dữ liệu).
                profile_cols = dict(
                    (t.numeric_profile or {}).get("columns", {})
                )
                has_hard_block = False
                for v in violations:
                    col = v["column"]
                    origin = profile_cols.get(col, {}).get("origin")
                    fix, rounding_accepted = np_svc.best_fit_for_violation(v)
                    if fix is None:
                        # int_digits > 38: bất khả với mọi decimal — báo lỗi thật.
                        has_hard_block = True
                        continue
                    # sink có data + incremental → scale không thể đổi (Iceberg
                    # không evolve). Dùng best-fit với rounding_accepted để guard
                    # sau bỏ check rounding nhưng vẫn check overflow.
                    if origin == "sink" and not spec["full_load"]:
                        # Khoá sink: giữ nguyên (p,s) hiện tại, đánh dấu
                        # rounding_accepted để guard hội tụ (không loop vô hạn).
                        cur = profile_cols.get(col, {})
                        profile_cols[col] = {
                            **cur,
                            "rounding_accepted": True,
                            "origin": "sink",
                        }
                    else:
                        profile_cols[col] = {
                            "p": fix[0], "s": fix[1],
                            "origin": "guard",
                            "int_digits": v["max_int_digits"],
                            "rounding_accepted": rounding_accepted,
                        }
                        # Patch HOCON ngay trong run hiện tại — không cần regen
                        # toàn bộ (không có ORM context ở Dagster path), nhưng
                        # trigger path thì có regen_needed để regen sạch.
                        old_ps = (spec["cols"][col][0], spec["cols"][col][1])
                        if old_ps != fix:
                            base_hocon = np_svc.patch_hocon_casts(
                                base_hocon, col, old_ps, fix,
                            )

                if has_hard_block or attempt == 2:
                    if has_hard_block:
                        # Chỉ đưa vào hard_block để log; không block toàn bộ run.
                        hard_block.append(
                            f"{spec['schema']}.{spec['table']}: "
                            f"có cột int_digits > 38 — vượt mọi decimal 38-bit, "
                            f"báo platform team kiểm tra dữ liệu nguồn"
                        )
                    break

                # Self-heal: persist profile + regen + guard lại (attempt 2
                # xác nhận sạch). The serving table is never dropped to
                # re-type it: that purged its data and its structure
                # (partition spec, sort order, properties) and left readers
                # with no table while the run was in flight — the opposite
                # of what the write-audit-publish load guarantees.
                t.numeric_profile = {
                    **(t.numeric_profile or {}),
                    "columns": profile_cols,
                }
                spec["cols"] = {
                    c: (
                        profile_cols[c]["p"],
                        profile_cols[c]["s"],
                        bool(profile_cols[c].get("rounding_accepted")),
                    )
                    for c in profile_cols
                }
                regen_needed = True
                logger.info(
                    "numeric_guard_self_healed",
                    table=spec["table"],
                    cols={
                        c: f"({d['p']},{d['s']})"
                             + ("+ra" if d.get("rounding_accepted") else "")
                        for c, d in profile_cols.items()
                    },
                )

        if regen_needed:
            await self.run_repo.session.commit()
            base_hocon = regen_hocon()

        if hard_block:
            # Log cảnh báo nhưng KHÔNG chặn run — defer sang asset để tiếp tục.
            logger.warning(
                "numeric_guard_hard_block_deferred",
                count=len(hard_block),
                details=hard_block,
            )

        plan = ""
        if deferred:
            plan = _json.dumps({
                "conn": _guard_conn_ref(source_conn),
                "sink_namespace": sink_ns,
                "tables": [
                    {k: v for k, v in s.items() if k != "_t"}
                    for s in deferred
                ],
            })
        return base_hocon, plan

    async def _plan_oracle_rowid(
        self, pipe, source_conn, tables, columns, rowcounts, domains,
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        """Replace a table's domain with ROWID slices where that shortens the run.

        A table its existing route reads by physical segments with several
        readers, or a plain table nobody split and the planner finds no key
        for. Its width is the table's reader ceiling ("Trần reader cho một
        bảng" = ``parallelism``, or the table's own reader count) within the
        source's budget. Nothing here can fail a run: any error, a timeout or
        an unsupported layout keeps that table's existing read.
        """
        import time as _time

        from app.services.codegen.oracle_rowid import plan_oracle_rowid
        from app.services.source_reader_pool import source_reader_budget

        plans: list[dict[str, Any]] = []
        skipped: list[dict[str, Any]] = []
        started = _time.monotonic()
        for table in tables:
            key = (table.source_schema or "", table.source_table)
            domain = domains.get(key)
            label = ".".join(v for v in key if v)
            reason = _oracle_rowid_auto_reason(pipe, source_conn, table, domain, rowcounts.get(key, 0))
            if reason is not None:
                if reason in ("small", "table_off"):
                    skipped.append({"table": label, "reason": reason})
                continue
            if _time.monotonic() - started > _ORACLE_ROWID_RUN_BUDGET_SEC:
                skipped.append({"table": label, "reason": "run_planning_budget"})
                continue
            try:
                readers = min(
                    source_reader_budget(source_conn),
                    max(1, int(pipe.parallelism or 1)),
                    max(1, int(getattr(table, "reader_parallelism", None) or pipe.parallelism or 1)),
                )
                if domain is None:
                    # A plain table: ROWID only where the planner finds no key
                    # to range-split on (bounds are fetched after this step, so
                    # its reader estimate cannot tell yet).
                    strategy, _k, _n = pick_split_strategy(
                        table, columns.get(key), None,
                        row_count_est=rowcounts.get(key, 0),
                        sync_mode=getattr(table, "sync_mode", None) or pipe.sync_mode,
                        db_type=source_conn.db_type, reader_limit=readers,
                    )
                    if strategy != "none":
                        skipped.append({"table": label, "reason": "column_split"})
                        continue
                    baseline = 1
                else:
                    baseline = estimate_table_readers(
                        table, pipe, source_conn,
                        cached_columns=columns.get(key), row_count_est=rowcounts.get(key, 0),
                        discrete_values=domain,
                    )
                if readers < 2 or (domain is not None and int(baseline) < 2):
                    skipped.append({"table": label, "reason": "single_reader"})
                    continue
                if not await _served_on_lake(pipe, table):
                    skipped.append({"table": label, "reason": "no_served_data"})
                    continue
                plan = await plan_oracle_rowid(source_conn, table, readers=readers)
            except Exception as exc:  # noqa: BLE001 — automatic mode never fails a run here
                logger.warning("oracle_rowid_plan_failed", table=label, error=str(exc)[:300])
                skipped.append({"table": label, "reason": f"plan_error: {str(exc)[:200]}"})
                continue
            if plan is None:
                skipped.append({"table": label, "reason": "kept_existing_read"})
                continue
            domains[key] = plan
            plans.append({
                **plan.to_metadata(readers),
                "pipeline_table_id": str(table.id), "sink_table": _effective_sink(table),
            })
        return plans, skipped

    async def enqueue(
        self,
        pipeline_id: UUID,
        user_id: Optional[UUID],
        reason: Optional[str] = None,
        triggered_by: str = "manual",
        *,
        table_ordinals: Optional[list[int]] = None,
        parent_run_id: Optional[UUID] = None,
        backfill_from: Optional[str] = None,
        backfill_to: Optional[str] = None,
        backfill_tables: Optional[list[Any]] = None,
        retry_table_ids: Optional[list[Any]] = None,
        table_ids: Optional[list[Any]] = None,
        scheduled_occurrence: Optional[str] = None,
    ) -> PipelineRun:
        """Persist a lightweight run envelope and queue preparation.

        No source connection, schema profiling, HOCON generation or secret
        resolution happens on the HTTP request.  The Dagster dispatch job
        calls :meth:`trigger` with ``_existing_run_id`` and completes the
        same audit row.

        ``scheduled_occurrence`` (ISO time) is the cron occurrence a
        catch-up run reloads; its date becomes the run date.
        """
        started = time.perf_counter()
        pipe = await self.pipe_repo.get_by_id(pipeline_id)
        if not pipe:
            raise NotFoundException(f"Pipeline {pipeline_id} không tồn tại")
        # A CDC pipeline has no batch run to enqueue: its writers are long
        # lived and controlled by pause/resume/redeploy. Queueing one here
        # would generate a batch HOCON against a target a stream already owns.
        # The UI never offers this, but the route did.
        ptype = (pipe.pipeline_type or "batch").strip().lower()
        if ptype != "batch":
            raise ValidationException(
                f"Pipeline {pipe.name!r} thuộc loại {ptype!r}; không chạy được "
                "như một run batch. Dùng điều khiển riêng của luồng đó."
            )
        if pipe.snapshot_config is not None:
            raise ValidationException(
                "HRM Snapshot SSH dùng nút 'Đồng bộ ngay' riêng để worker .97 "
                "đọc trực tiếp nguồn Snapshot SSH; không chạy qua SeaTunnel "
                "trigger chung."
            )
        if pipe.status != "active":
            raise ValidationException(
                f"Pipeline status='{pipe.status}' — chỉ trigger được khi 'active'"
            )

        latest = await self.run_repo.get_latest_one(pipeline_id)
        if latest and latest.status in _IN_FLIGHT_TRIGGER_STATUSES:
            if not await self._reconcile_stale_run(latest):
                raise ValidationException(
                    f"Pipeline đang có run #{latest.run_number} ở trạng thái "
                    f"'{latest.status}' — hãy chờ run kết thúc hoặc dừng run trước."
                )

        source_busy = await self.run_repo.get_inflight_for_source(
            pipe.source_connection_id
        )
        if source_busy is not None:
            busy_run, _ = source_busy
            if not await self._reconcile_stale_run(busy_run):
                await self._assert_source_has_capacity(pipe, source_busy)

        run_number = await self.run_repo.next_run_number(pipeline_id)
        locked_latest = await self.run_repo.get_latest_one(pipeline_id)
        if locked_latest and locked_latest.status in _IN_FLIGHT_TRIGGER_STATUSES:
            raise ValidationException(
                f"Pipeline vừa có run #{locked_latest.run_number} ở trạng thái "
                f"'{locked_latest.status}' từ một yêu cầu đồng thời."
            )
        source_busy = await self.run_repo.lock_source_and_get_inflight(
            pipe.source_connection_id
        )
        if source_busy is not None:
            await self._assert_source_has_capacity(pipe, source_busy)

        serialized_backfills = []
        for item in backfill_tables or []:
            serialized_backfills.append({
                "table_id": str(
                    item.get("table_id") if isinstance(item, dict)
                    else getattr(item, "table_id")
                ),
                "backfill_from": (
                    item.get("backfill_from") if isinstance(item, dict)
                    else getattr(item, "backfill_from")
                ),
                "backfill_to": (
                    item.get("backfill_to") if isinstance(item, dict)
                    else getattr(item, "backfill_to", None)
                ),
            })
        # The tables those ordinals name now, unless the caller named them:
        # the run is prepared by id, and a run refused before it is prepared
        # has no snapshot to show which tables it was for.
        if (
            table_ids is None and table_ordinals is not None
            and retry_table_ids is None and self.table_repo is not None
        ):
            wanted = set(table_ordinals)
            table_ids = sorted(
                str(t.id)
                for t in await self.table_repo.list_by_pipeline(pipeline_id)
                if t.ordinal in wanted
            )
        request = {
            "reason": reason,
            "triggered_by": triggered_by,
            "user_id": str(user_id) if user_id else None,
            # `[]` is a request for no table, never "every table".
            "table_ordinals": sorted(table_ordinals) if table_ordinals is not None else None,
            "retry_table_ids": (
                sorted(str(i) for i in retry_table_ids) if retry_table_ids is not None else None
            ),
            "table_ids": (
                sorted(str(i) for i in table_ids) if table_ids is not None else None
            ),
            "parent_run_id": str(parent_run_id) if parent_run_id else None,
            "backfill_from": backfill_from,
            "backfill_to": backfill_to,
            "backfill_tables": serialized_backfills or None,
        }
        run = await self.run_repo.create(PipelineRun(
            pipeline_id=pipeline_id,
            run_number=run_number,
            status="queued",
            triggered_by=triggered_by,
            triggered_by_user=user_id,
            parent_run_id=parent_run_id,
            is_retry=parent_run_id is not None,
            retry_of_table_ordinals=(
                sorted(table_ordinals) if table_ordinals is not None else None
            ),
            run_metadata={
                "trigger_request": request,
                "enqueue_started_at": datetime.now(timezone.utc).isoformat(),
                # Counted at one reader of its source while it waits to be
                # planned; its launch takes the readers it needs
                # (`_reserve_source_readers`).
                "source_readers": 1,
                **(
                    {"scheduled_occurrence": scheduled_occurrence}
                    if scheduled_occurrence else {}
                ),
            },
        ))
        await self.run_repo.session.commit()

        run_config = {
            "ops": {
                "dispatch_pipeline_trigger": {
                    "config": {
                        "pipeline_id": str(pipeline_id),
                        "pipeline_run_id": str(run.id),
                        "triggered_by": triggered_by,
                        "reason": reason or "manual run",
                    }
                }
            }
        }
        tags = [
            {"key": "pipeline_id", "value": str(pipeline_id)},
            {"key": "pipeline_run_id", "value": str(run.id)},
            {"key": "triggered_by", "value": triggered_by},
            {"key": "dispatch", "value": "prepare"},
        ]
        client = await self._get_dagster()
        try:
            dispatch_id = await client.launch_run(
                settings.DAGSTER_PIPELINE_TRIGGER_JOB_NAME,
                run_config,
                tags=tags,
            )
        except DagsterClientError as exc:
            run.status = "failed"
            run.error_message = f"Dagster dispatch failed: {exc.message}"
            await self.run_repo.update(run)
            await self.run_repo.session.commit()
            raise

        patch = {
            "dispatch_dagster_run_id": dispatch_id,
            "dispatch_accepted_at": datetime.now(timezone.utc).isoformat(),
            "enqueue_total_ms": round((time.perf_counter() - started) * 1000, 2),
        }
        await self.run_repo.session.execute(
            text(
                "UPDATE pipeline_runs SET "
                "dagster_run_id=COALESCE(dagster_run_id, :dispatch_id), "
                "metadata=COALESCE(metadata, '{}'::jsonb) "
                "|| CAST(:patch AS jsonb) WHERE id=:run_id"
            ),
            {
                "dispatch_id": dispatch_id,
                "patch": json.dumps(patch),
                "run_id": run.id,
            },
        )
        await self.run_repo.session.commit()
        await self.run_repo.session.refresh(run)
        return run

    async def _record_skipped_unreadable(
        self,
        run: PipelineRun,
        skipped: list[tuple[PipelineTable, str]],
    ) -> PipelineRun:
        """Close the tables this run could not read as failed, with the reason.

        They are part of the run the operator asked for, so they must show up
        in it — as failures naming the object and Oracle's error — rather than
        disappear from it and keep showing an older run's success. The
        finalizer leaves a table run that is already failed alone.
        """
        now = datetime.now(timezone.utc)
        existing = {
            table_run.ordinal: table_run
            for table_run in await self.table_run_repo.list_by_run(run.id)
        }
        created: list[PipelineTableRun] = []
        for table, reason in skipped:
            table_run = existing.get(table.ordinal)
            if table_run is None:
                created.append(PipelineTableRun(
                    run_id=run.id,
                    pipeline_table_id=getattr(table, "id", None),
                    source_schema=table.source_schema,
                    source_table=table.source_table,
                    sink_table=table.sink_table,
                    ordinal=table.ordinal,
                    status="failed",
                    finished_at=now,
                    error_message=reason,
                ))
            else:
                table_run.status = "failed"
                table_run.finished_at = now
                table_run.error_message = reason
        if created:
            await self.table_run_repo.bulk_create(created)
        await self.run_repo.session.flush()
        all_runs = await self.table_run_repo.list_by_run(run.id)
        run.total_tables = len(all_runs)
        run.tables_failed = sum(1 for tr in all_runs if tr.status == "failed")
        return await self.run_repo.update(run)

    async def _plan_source_sets(
        self, pipe, source_conn, explicit_tables, source_set_tables, *, triggered_by: str,
    ):
        """Plan a pipeline of source-set tables (OpenSpec 011).

        Raises ``SourceSetNothingDue`` when no table has a month owed or its
        source is not ready yet: the dispatch closes the run quietly and the
        next day's schedule tries again.
        """
        from app.services.codegen import wave_planner
        from app.services.codegen.source_sessions import cached_session_limit
        from app.services.source_set.planner import SourceSetNothingDue, plan_run

        if len(source_set_tables) != len(explicit_tables):
            raise ValidationException(
                "Pipeline có bảng gộp nhiều nguồn chỉ được chứa bảng gộp; hãy tách "
                "bảng thường sang pipeline khác."
            )
        if source_conn.db_type != "oracle":
            raise ValidationException("Bảng gộp nhiều nguồn hiện chỉ hỗ trợ nguồn Oracle.")
        budget = wave_planner.effective_session_budget(
            source_conn,
            settings.BATCH_SOURCE_MAX_READER_BUDGET,
            cached_session_limit(source_conn),
        )
        plan = await plan_run(
            list(explicit_tables), source_conn,
            triggered_by=triggered_by, session_budget=budget,
        )
        if not plan.tables:
            reasons = "; ".join(f"{s['table']}: {s['message']}" for s in plan.skipped)
            raise SourceSetNothingDue(
                reasons or "Không có bảng gộp nào cần nạp.",
                quiet=all(s["reason"] in ("nothing_due", "outside_window") for s in plan.skipped),
                detail={"skipped": plan.skipped},
            )
        for tp in plan.tables:
            # Codegen reads the reader queries from here; preflight reads the
            # column list and the target-locked numeric types from the row.
            tp.table._source_set_readers = tp.readers
            tp.table.source_schema_snapshot = tp.contract.snapshot()
            tp.table.numeric_profile = tp.contract.numeric_profile
        await self.run_repo.session.commit()
        return plan

    async def trigger(
        self,
        pipeline_id: UUID,
        user_id: Optional[UUID],
        reason: Optional[str] = None,
        triggered_by: str = "manual",
        *,
        table_ordinals: Optional[list[int]] = None,
        parent_run_id: Optional[UUID] = None,
        backfill_from: Optional[str] = None,
        backfill_to: Optional[str] = None,
        backfill_tables: Optional[list[Any]] = None,
        retry_table_ids: Optional[list[Any]] = None,
        table_ids: Optional[list[Any]] = None,
        _existing_run_id: Optional[UUID] = None,
    ) -> PipelineRun:
        """
        triggered_by: "manual" | "schedule" | "api" — controls the
        `pipeline_runs.triggered_by` column. Sensors pass "schedule" +
        `user_id=None` because there is no human in the loop.

        [Proposal 002 / 2026-05-28] Retry subset support:
          - `table_ordinals`: if set, only those `pipeline_tables.ordinal`
            values are loaded → codegen produces an HOCON with N' < N
            tables → SeaTunnel job processes only the subset. The pre-created
            `pipeline_table_runs` rows are also limited to that subset, so
            the post-mortem + grid render correctly for the retry run.
          - `parent_run_id`: when set, marks `is_retry=True` and stores the
            FK so the UI can render the "↑ Chạy lại từ run #N" banner.
          - `table_ordinals` ignored for lazy pattern/schema_all pipelines
            (those expand at trigger time, ordinals only have meaning for
            explicit-mode pipelines). Raises ValidationException in that
            case so the API surfaces the conflict early.
        """
        trigger_started = time.perf_counter()
        trigger_started_at = datetime.now(timezone.utc).isoformat()
        startup_phase_ms: dict[str, float] = {}

        def _phase_done(name: str, started: float) -> None:
            startup_phase_ms[name] = round(
                (time.perf_counter() - started) * 1000, 2
            )

        lookup_started = time.perf_counter()
        pipe = await self.pipe_repo.get_by_id(pipeline_id)
        _phase_done("pipeline_lookup", lookup_started)
        if not pipe:
            raise NotFoundException(f"Pipeline {pipeline_id} không tồn tại")

        existing_run: Optional[PipelineRun] = None
        if _existing_run_id is not None:
            existing_run = await self.run_repo.get_scoped(
                pipeline_id, _existing_run_id
            )
            if existing_run is None:
                raise NotFoundException(
                    f"Run envelope {_existing_run_id} không tồn tại"
                )
            if existing_run.status not in {"queued", "pending"}:
                raise ValidationException(
                    f"Run envelope #{existing_run.run_number} đã ở trạng thái "
                    f"'{existing_run.status}', không chuẩn bị lại."
                )
        # Allocate the business run identity before code generation so optional
        # Iceberg ingest metadata can stamp the exact same id into every row.
        planned_run_id = existing_run.id if existing_run is not None else uuid4()

        if pipe.snapshot_config is not None:
            raise ValidationException(
                "HRM snapshot dùng nút 'Đồng bộ ngay' riêng để worker .97 đọc "
                "trực tiếp nguồn Snapshot SSH; không chạy qua SeaTunnel trigger chung."
            )

        if pipe.status != "active":
            raise ValidationException(
                f"Pipeline status='{pipe.status}' — chỉ trigger được khi 'active'"
            )
        latest_run = await self.run_repo.get_latest_one(pipeline_id)
        if (
            latest_run
            and latest_run.status in _IN_FLIGHT_TRIGGER_STATUSES
            and (existing_run is None or latest_run.id != existing_run.id)
            and (latest_run.run_metadata or {}).get('source_claimed') is not False
        ):
            # [2026-06-23] Đối soát với Dagster TRƯỚC khi chặn: run "in-flight"
            # mà job Dagster đã chết (FAILURE/CANCELED) là run mồ côi — finalize
            # tại chỗ rồi cho trigger tiếp, thay vì chặn user vĩnh viễn. Đây là
            # fix triệt để cho TEST_BATCH_2 kẹt 'canceling' 4.8h: cancel xảy ra
            # sau khi job đã chết nên asset-loop không bao giờ flip canceling.
            # Chỉ chặn khi Dagster xác nhận run còn SỐNG thật.
            if not await self._reconcile_stale_run(latest_run):
                raise ValidationException(
                    f"Pipeline đang có run #{latest_run.run_number} "
                    f"ở trạng thái '{latest_run.status}' — hãy chờ run kết thúc "
                    "hoặc dừng run trước khi chạy tiếp."
                )

        # Fast source-budget gate before password resolution, metadata fetch,
        # drift profiling and codegen.  The final gate below takes a row lock
        # and is authoritative; this read-only check only avoids doing seconds
        # (or minutes) of source work for a run that cannot launch yet.
        source_busy = await self.run_repo.get_inflight_for_source(
            pipe.source_connection_id
        )
        if (
            source_busy is not None
            and (existing_run is None or source_busy[0].id != existing_run.id)
        ):
            # The holder may be an orphan from another pipeline sharing this
            # connection. Reconcile it against Dagster before blocking the
            # whole source budget forever; keep the conservative block when
            # Dagster is alive or temporarily unreachable.
            busy_run, _ = source_busy
            if not await self._reconcile_stale_run(busy_run):
                await self._assert_source_has_capacity(
                    pipe,
                    source_busy,
                    exclude_run_id=existing_run.id if existing_run else None,
                )

        if existing_run is not None and (existing_run.run_metadata or {}).get("source_claimed") is False:
            busy = await self.run_repo.lock_source_and_get_inflight(pipe.source_connection_id)
            if busy is not None and busy[0].id != existing_run.id:
                await self._assert_source_has_capacity(
                    pipe, busy, exclude_run_id=existing_run.id
                )
            existing_run.run_metadata = {
                **(existing_run.run_metadata or {}),
                "source_claimed": True,
                # Counted at one reader while it plans; its launch takes the rest.
                "source_readers": (existing_run.run_metadata or {}).get("source_readers", 1),
            }
            await self.run_repo.update(existing_run)
            await self.run_repo.session.commit()

        backfill_table_specs = _normalize_backfill_table_specs(backfill_tables)
        if table_ordinals is not None and not table_ordinals and parent_run_id is None:
            raise ValidationException("Danh sách bảng cần chạy rỗng — hãy chọn ít nhất một bảng.")
        if backfill_table_specs and backfill_from is not None:
            raise ValidationException(
                "Chỉ dùng một kiểu backfill: backfill_from/backfill_to toàn pipeline "
                "hoặc backfill_tables theo từng bảng."
            )
        # A retry may carry both: its subset, and the slices its parent was
        # loading for some of those tables (`retry_windows`).
        if backfill_table_specs and table_ordinals is not None and parent_run_id is None:
            raise ValidationException(
                "Không kết hợp backfill_tables với retry ordinals. "
                "Hãy chạy lại từng bảng bằng backfill_tables."
            )

        if (backfill_from is not None or backfill_table_specs) and parent_run_id is None:
            has_started_run = await self.run_repo.has_started_terminal_run(
                pipeline_id
            )
            if not has_started_run:
                raise ValidationException(
                    "Backfill chỉ khả dụng sau khi pipeline đã từng chạy thực tế. "
                    "Hãy chạy pipeline ít nhất một lần trước khi chạy lại watermark."
                )

        selector = pipe.source_selector or {"mode": "explicit"}
        selector_mode = selector.get("mode", "explicit")
        is_lazy = selector_mode != "explicit"
        # Both maps are filled per branch below; the numeric guard's HOCON
        # regeneration reads them from the enclosing scope, so give them a
        # defined empty value on every path that reaches it.
        partition_values_map: dict = {}
        split_bounds_map: dict = {}
        # Automatic ROWID read split of this run (explicit tables only).
        oracle_rowid_plans: list[dict[str, Any]] = []
        oracle_rowid_skipped: list[dict[str, Any]] = []

        # [Fix 2026-05-26 — fullload-iceberg follow-up] Bỏ guard cũ kiểm
        # `pipe.seatunnel_job_config` cho explicit mode. Trigger giờ luôn
        # regenerate HOCON từ pipeline + pipeline_tables (xem block else
        # bên dưới) nên persisted config chỉ là cache audit; absence
        # không còn là blocker. Defense vẫn còn ở `pipeline_tables` rỗng
        # → raise sau khi load.

        source_conn = await self.conn_repo.get_by_id(pipe.source_connection_id)
        if not source_conn:
            raise NotFoundException(
                f"Source connection {pipe.source_connection_id} không tồn tại"
            )

        # [081 / 2026-06-10] SOURCE_PASSWORD resolution per db_type:
        #   - file/local : không có secret → "" (template không dùng placeholder).
        #   - file/s3    : SOURCE_PASSWORD = S3 secret key (template
        #                  fs.s3a.secret-key=${SOURCE_PASSWORD}).
        #   - rest_api   : decrypt token nếu auth_kind != none; "" nếu none.
        #   - RDBMS      : decrypt như cũ (bắt buộc).
        src_db_type = source_conn.db_type
        if src_db_type == "file":
            storage = (source_conn.extra or {}).get("storage", "local")
            src_pwd = settings.S3_SECRET_KEY if storage == "s3" else ""
        elif src_db_type == "rest_api":
            if source_conn.encrypted_password and source_conn.password_iv:
                try:
                    src_pwd = decrypt_password(
                        source_conn.encrypted_password, source_conn.password_iv
                    )
                except Exception as e:
                    logger.error(
                        "trigger_decrypt_failed",
                        pipeline_id=str(pipeline_id),
                        connection_id=str(source_conn.id),
                        error=str(e),
                    )
                    raise ValidationException(
                        "Không decrypt được token của REST API connection"
                    ) from e
                # [081 audit 2026-06-10] Basic auth: codegen emit header
                # `Authorization: Basic ${SOURCE_PASSWORD}` — chuẩn HTTP yêu cầu
                # base64(user:pass). Token lưu plaintext "user:pass" → base64 ở
                # đây để header hợp lệ lúc ingest. (test_connection dùng
                # httpx.BasicAuth nên đã đúng — chỗ này đồng bộ runtime với test.)
                if (source_conn.extra or {}).get("auth_kind") == "basic":
                    import base64
                    src_pwd = base64.b64encode(src_pwd.encode("utf-8")).decode("ascii")
            else:
                src_pwd = ""  # auth_kind=none
        else:
            # Decrypt source password (plaintext chỉ tồn tại trong scope hàm này)
            try:
                src_pwd = decrypt_password(
                    source_conn.encrypted_password, source_conn.password_iv
                )
            except Exception as e:
                logger.error(
                    "trigger_decrypt_failed",
                    pipeline_id=str(pipeline_id),
                    connection_id=str(source_conn.id),
                    error=str(e),
                )
                raise ValidationException(
                    "Không decrypt được password của source connection"
                ) from e

        # [Proposal 002] Reject ordinal subset on lazy pipelines — pattern
        # expansion produces transient tables with synthetic ordinals that
        # don't survive across runs (different sets each time the cache
        # refreshes). The retry contract assumes ordinals are stable, which
        # only holds for explicit-mode pipelines.
        if (table_ordinals is not None or backfill_table_specs) and is_lazy:
            raise ValidationException(
                "Chạy lại subset bảng chỉ hỗ trợ pipeline explicit-mode. "
                "Pipeline pattern/schema_all phải re-trigger toàn bộ."
            )

        # [D-033] Lazy expand pattern/schema_all từ source_table_cache.
        # `expanded_tables` rỗng cho explicit; non-empty cho lazy.
        expanded_tables: list[PipelineTable] = []
        backfill_ranges_by_sink: dict[str, tuple[str, str]] = {}
        backfill_subset_ordinals: list[int] | None = None
        # Tables left out because Oracle cannot read them right now (an
        # INVALID view on a read-only standby, a dropped object). They are
        # recorded as failed table runs instead of blocking every other table.
        skipped_unreadable: list[tuple[PipelineTable, str]] = []
        # [2026-06-11 numeric fidelity] cols_map set ở 2 nhánh JDBC bên dưới;
        # default {} cho file/rest_api/legacy (numeric guard chỉ chạy Oracle).
        # The source profile outranks max_pool_size and must be known before
        # any codegen budget check. Cached on the connection after the first
        # discovery, so this is a no-op on later runs.
        source_limit_started = time.perf_counter()
        await ensure_source_session_limit(self.run_repo.session, source_conn)
        _phase_done("source_session_limit", source_limit_started)
        cols_map: dict[tuple[str, str], list[dict]] = {}
        # Discrete reader domains, resolved alongside cols_map in the JDBC
        # branches. Kept in the outer scope so a numeric-guard HOCON regen
        # rebuilds the same fan-out instead of silently collapsing the table
        # back to one serialized reader.
        partition_values_map: dict[tuple[str, str], list[str]] = {}
        # One HOCON per wave when the source's session ceiling forces the
        # tables to be loaded in several passes; a single entry otherwise.
        base_waves: list[str] = []
        source_set_plan = None
        # One job per table, side by side, each published on its own
        # (`BATCH_TABLE_JOBS_PIPELINES`): every table becomes a wave.
        independent = independent_table_jobs(pipe)
        if is_lazy:
            catalog_started = time.perf_counter()
            expanded_tables = await self._expand_selector(pipe, selector)
            _phase_done("catalog_expand", catalog_started)
            if not expanded_tables:
                raise ValidationException(
                    f"source_selector mode='{selector_mode}' không match "
                    f"bảng nào trong catalog cache. Kiểm tra schema/pattern "
                    f"hoặc chạy 'Refresh catalog' trước."
                )
            # [Module4 pre-tag round 4] Post-expand cross-pipeline sink
            # collision check. Explicit-mode hard-blocks ở create_/update_;
            # pattern-mode tables chỉ resolved tại đây. Nếu pattern expand ra
            # 1 bảng đã được pipeline khác claim → block run thay vì để 2
            # pipeline ghi chồng vào cùng Iceberg table (silent corrupt).
            sink_names = [t.sink_table for t in expanded_tables]
            collisions = await self.pipe_repo.find_sink_collisions(
                pipe.sink_schema,
                sink_names,
                exclude_pipeline_id=pipe.id,
                lock=True,
            )
            if collisions:
                details = ", ".join(
                    f"{sink} (đã có ở pipeline '{pname}')"
                    for sink, _pid, pname in collisions[:10]
                )
                more = (
                    f" và {len(collisions) - 10} bảng khác"
                    if len(collisions) > 10 else ""
                )
                raise ValidationException(
                    f"Pattern expand ra sink_table trùng với pipeline khác "
                    f"trong schema '{pipe.sink_schema}': {details}{more}. "
                    f"Thu hẹp pattern hoặc đổi exclude để tránh ghi đè."
                )
            try:
                await assert_pipeline_targets_safe(
                    pipe, [physical_sink_name(table) for table in expanded_tables]
                )
            except SingleStoreTargetGuardError as exc:
                raise ValidationException(str(exc)) from exc
            # [2026-05-28 batch drift] Lazy mode tables là transient (id=None,
            # source_schema_snapshot=None) → drift service luôn fall vào
            # first-snapshot path và không gây side effect persistent. Bỏ qua
            # detection để tránh write BatchSchemaDrift rows orphan (FK
            # pipeline_id ok nhưng table.id None làm bumped_tables key None).
            # Generate HOCON just-in-time từ expanded tables — KHÔNG persist
            # vào pipeline.seatunnel_job_config (mỗi run có thể khác N).
            metadata_started = time.perf_counter()
            cols_map = await fetch_columns_by_table(
                self.run_repo.session, source_conn.id, expanded_tables,
                source_conn.db_type,
            )
            await fill_uncached_oracle_columns(source_conn, expanded_tables, cols_map)
            # Tables the nightly crawl did not verify (new to a pipeline, or a
            # pattern expansion) get their index health checked now.
            await ensure_index_health(
                self.run_repo.session, source_conn,
                [(t.source_schema, t.source_table) for t in expanded_tables], cols_map,
            )
            if settings.USE_ICEBERG_SINK and source_conn.db_type == "oracle":
                await apply_lake_target_hints(
                    expanded_tables, cols_map, pipe.sink_database or _ingest_ns(),
                    add_columns=read_schema_policy(pipe.mapping_rules)[0],
                )
            rowcount_map = await fetch_row_count_by_table(
                self.run_repo.session, source_conn.id, expanded_tables,
            )
            _phase_done("source_metadata", metadata_started)
            # [2026-06-11 numeric fidelity] Lazy tables transient (id=None) →
            # profile in-memory mỗi trigger (stats query ~ms, không persist).
            if source_conn.db_type == "oracle":
                profile_started = time.perf_counter()
                await np_svc.ensure_numeric_profiles(
                    source_conn, expanded_tables, cols_map,
                    sink_namespace=pipe.sink_database or _ingest_ns(),
                )
                _phase_done("numeric_profile", profile_started)
            partition_started = time.perf_counter()
            partition_values_map = await resolve_partition_values(
                source_conn, expanded_tables,
            )
            _phase_done("partition_values", partition_started)
            bounds_started = time.perf_counter()
            split_bounds_map = await fetch_split_bounds(
                source_conn, tables_needing_bounds(pipe, expanded_tables, cols_map, rowcount_map),
            )
            _phase_done("split_bounds", bounds_started)
            codegen_started = time.perf_counter()
            base_waves = generate_seatunnel_waves(
                pipe, source_conn, expanded_tables,
                columns_by_table=cols_map,
                row_count_by_table=rowcount_map,
                partition_values_by_table=partition_values_map,
                split_bounds_by_table=split_bounds_map,
                pipeline_run_id=str(planned_run_id),
                independent=independent,
            )
            _phase_done("hocon_codegen", codegen_started)
            base_hocon = base_waves[0]
        else:
            # [Fix 2026-05-26 — fullload-iceberg follow-up] Always regenerate
            # HOCON cho explicit mode thay vì xài persisted
            # `pipe.seatunnel_job_config`. Persisted config chỉ là snapshot
            # tại thời điểm create/update — template changes (vd Bug 1
            # 2026-05-26 conditional DROP_DATA) sẽ KHÔNG apply cho pipeline
            # explicit đã tồn tại. User báo Pipeline_Demo_1 vẫn append sau
            # khi pull fix → chính do persisted config còn literal
            # `APPEND_DATA` cũ. Regen ensures latest template + current
            # `pipeline_tables` state.
            if self.table_repo is None:
                # Backward compat cho legacy tests inject service không có
                # table_repo (single-table ORM only). Fall back về persisted.
                base_hocon = pipe.seatunnel_job_config
                if not base_hocon:
                    raise ValidationException(
                        "Pipeline thiếu seatunnel_job_config — chạy lại bước generate"
                    )
                if pipe.sink_table:
                    try:
                        await assert_pipeline_targets_safe(pipe, [pipe.sink_table])
                    except SingleStoreTargetGuardError as exc:
                        raise ValidationException(str(exc)) from exc
            else:
                explicit_tables = await self.table_repo.list_by_pipeline(pipeline_id)
                # The tables named when the run was queued. Ordinals are
                # reassigned on every save, so the ones queued with it may
                # name other tables by now. A scheduled run loads exactly the
                # tables whose start conditions were met.
                scheduled_scope = (
                    (existing_run.run_metadata or {}).get('scheduled_readiness')
                    if existing_run is not None else None
                )
                if scheduled_scope is not None:
                    table_ids = scheduled_scope['table_ids']
                if table_ids is not None:
                    wanted_ids = {str(i) for i in table_ids}
                    named = [t for t in explicit_tables if str(t.id) in wanted_ids]
                    if not named:
                        raise ValidationException(
                            "Các bảng của lượt này không còn trong pipeline — đã "
                            "bị xoá sau khi xếp lượt; không chạy bảng khác thay."
                        )
                    table_ordinals = sorted(t.ordinal for t in named)
                if parent_run_id is not None:
                    from app.services.batch_retry_scope import requested_retry_ids, still_owed
                    from app.services.batch_run_contract import (
                        resolve_retry_tables,
                        retry_windows,
                        unknown_slices,
                    )

                    parent = await self.run_repo.get_scoped(pipeline_id, parent_run_id)
                    if parent is None or self.table_run_repo is None:
                        raise ValidationException("Không thể xác minh run gốc để retry.")
                    retry_results = await self.table_run_repo.list_by_run(parent_run_id)
                    # Only the subset asked for: a sibling repaired since must
                    # not be read and published again.
                    retry_tables = resolve_retry_tables(
                        pipe, explicit_tables, parent, retry_results,
                        only=requested_retry_ids(explicit_tables, retry_table_ids, table_ordinals),
                    )
                    unknown = unknown_slices(pipe, parent, retry_tables)
                    if unknown:
                        raise ConflictException(
                            "Không xác định được lát dữ liệu run gốc đã nạp cho "
                            + ", ".join(t.source_table for t in unknown)
                            + ". Hãy dùng 'Nạp lại dữ liệu' và chọn đúng lát cần nạp."
                        )
                    # Re-checked now, not at enqueue: a run may have finished
                    # these tables while this one waited in the queue.
                    retry_tables = await still_owed(
                        self.run_repo.session, pipe, parent, retry_tables
                    )
                    table_ordinals = [table.ordinal for table in retry_tables]
                    # The slices are the parent's, for exactly these tables.
                    backfill_table_specs = _normalize_backfill_table_specs(
                        retry_windows(pipe, parent, retry_tables)
                    )
                if not explicit_tables:
                    raise ValidationException(
                        "Pipeline explicit nhưng không có pipeline_tables — "
                        "cập nhật pipeline để re-generate trước khi chạy"
                    )
                if backfill_table_specs:
                    by_id = {t.id: t for t in explicit_tables}
                    selected_tables: list[PipelineTable] = []
                    missing: list[str] = []
                    for spec in backfill_table_specs:
                        t = by_id.get(spec.table_id)
                        if t is None:
                            missing.append(str(spec.table_id))
                            continue
                        if (t.sync_mode or pipe.sync_mode) != "incremental" or not t.watermark_column:
                            raise ValidationException(
                                f"Bảng {t.source_table} không phải incremental "
                                "hoặc thiếu watermark_column — không thể backfill."
                            )
                        selected_tables.append(t)
                        backfill_ranges_by_sink[t.sink_table] = (
                            spec.backfill_from,
                            spec.backfill_to or spec.backfill_from,
                        )
                    if missing:
                        raise ValidationException(
                            "Không tìm thấy table_id backfill trong pipeline: "
                            + ", ".join(missing[:5])
                        )
                    if not selected_tables:
                        raise ValidationException(
                            "backfill_tables không có bảng hợp lệ để chạy lại."
                        )
                    backfill_subset_ordinals = sorted(
                        {t.ordinal for t in selected_tables} | set(table_ordinals or [])
                    )
                    table_ordinals = backfill_subset_ordinals

                # [Proposal 002] Filter to the retry subset BEFORE drift
                # detection — drift on un-retried tables is irrelevant to
                # this run and shouldn't block it.
                if table_ordinals is not None:
                    wanted = set(table_ordinals)
                    filtered = [t for t in explicit_tables if t.ordinal in wanted]
                    if not filtered:
                        raise ValidationException(
                            f"Không tìm thấy bảng nào với ordinals="
                            f"{sorted(wanted)} trong pipeline. Bảng có thể "
                            f"đã bị xoá hoặc cấu hình thay đổi sau run gốc."
                        )
                    explicit_tables = filtered


                # [081 / 2026-06-10] file/rest_api source: schema khai báo tay
                # (field_mappings), KHÔNG có DB metadata để probe drift. Skip
                # BatchDriftService (sẽ cố connect source DB → fail) + dùng
                # dispatch codegen (LocalFile/S3File/Http template).
                source_set_tables = [
                    t for t in explicit_tables if getattr(t, "source_set", None)
                ]
                if source_set_tables:
                    plan_started = time.perf_counter()
                    source_set_plan = await self._plan_source_sets(
                        pipe, source_conn, explicit_tables, source_set_tables,
                        triggered_by=triggered_by,
                    )
                    _phase_done("source_set_plan", plan_started)
                    explicit_tables = [tp.table for tp in source_set_plan.tables]
                    cols_map = source_set_plan.columns_by_table
                    rowcount_map = source_set_plan.rowcounts
                    codegen_started = time.perf_counter()
                    base_waves = generate_seatunnel_waves(
                        pipe, source_conn, explicit_tables,
                        columns_by_table=cols_map,
                        row_count_by_table=rowcount_map,
                        partition_values_by_table={},
                        split_bounds_by_table={},
                        pipeline_run_id=str(planned_run_id),
                        # Each set its own job and publish, like any table.
                        independent=independent,
                    )
                    _phase_done("hocon_codegen", codegen_started)
                    base_hocon = base_waves[0]
                elif src_db_type in ("file", "rest_api"):
                    _stage_atomic_full_load_candidates(pipe, explicit_tables)
                    try:
                        await assert_pipeline_targets_safe(
                            pipe,
                            [physical_sink_name(table) for table in explicit_tables],
                        )
                    except SingleStoreTargetGuardError as exc:
                        raise ValidationException(str(exc)) from exc
                    base_hocon = generate_seatunnel_hocon_dispatch(
                        pipe, source_conn, explicit_tables
                    )
                else:
                    # [2026-05-28 batch schema drift] Detect source schema changes
                    # TRƯỚC codegen — BatchDriftService có thể bump
                    # `t.sink_version` (in-place trên ORM) khi policy=version +
                    # breaking change. Codegen đọc sink_version để render
                    # `<sink_table>_v<n>`, nên phải chạy detect trước. Audit rows
                    # + sink_version updates được commit ngay để giữ trail kể cả
                    # khi raise blocked. Caller (router) sẽ thấy ValidationException
                    # và trả 422 với message tiếng Việt.
                    drift_service = BatchDriftService(
                        self.run_repo.session, AuditService(self.run_repo.session)
                    )
                    drift_started = time.perf_counter()
                    try:
                        drift_report = await drift_service.detect_for_pipeline(
                            pipe,
                            source_conn,
                            list(explicit_tables),
                            run_id=None,
                            user_id=user_id,
                        )
                    except SourceObjectsUnreadable as exc:
                        # 24/09: one INVALID view on the BSS standby refused
                        # the whole views pipeline every morning, so the table
                        # that was fine did not load either. Load what can be
                        # read; the unreadable ones fail with their reason.
                        split = split_unreadable_tables(
                            source_conn, list(explicit_tables), exc
                        )
                        if split is None:
                            raise
                        explicit_tables, skipped_unreadable = split
                        logger.warning(
                            "pipeline_trigger_skipped_unreadable_tables",
                            pipeline_id=str(pipeline_id),
                            skipped=[t.source_table for t, _ in skipped_unreadable],
                        )
                        drift_report = await drift_service.detect_for_pipeline(
                            pipe,
                            source_conn,
                            list(explicit_tables),
                            run_id=None,
                            user_id=user_id,
                        )
                    logger.info(
                        "pipeline_trigger_phase",
                        pipeline_id=str(pipeline_id),
                        phase="source_schema_drift",
                        duration_ms=round(
                            (time.perf_counter() - drift_started) * 1000, 2
                        ),
                        tables=len(explicit_tables),
                    )
                    startup_phase_ms["source_schema_drift"] = round(
                        (time.perf_counter() - drift_started) * 1000, 2
                    )
                    # Commit ngay để durable bất kể nhánh sau (raise blocked /
                    # tiếp tục trigger). Quan trọng cho audit trail banking-grade.
                    if drift_report.has_changes or drift_report.fresh_snapshots:
                        await self.run_repo.session.commit()
                    # A table whose source change waits for review is skipped
                    # with that reason and the others load; only a run left
                    # with nothing to load is refused.
                    held = [
                        (t, drift_report.blocked_tables[t.id])
                        for t in explicit_tables
                        if t.id in drift_report.blocked_tables
                    ]
                    if held and len(held) == len(explicit_tables):
                        raise_if_blocked(drift_report)
                    if held:
                        held_ids = {id(t) for t, _ in held}
                        explicit_tables = [
                            t for t in explicit_tables if id(t) not in held_ids
                        ]
                        skipped_unreadable.extend(held)
                        logger.warning(
                            "pipeline_trigger_skipped_schema_drift_tables",
                            pipeline_id=str(pipeline_id),
                            skipped=[t.source_table for t, _ in held],
                        )

                    atomic_targets = _stage_atomic_full_load_candidates(
                        pipe, explicit_tables
                    )
                    if atomic_targets:
                        logger.info(
                            "pipeline_atomic_full_load_staged",
                            pipeline_id=str(pipeline_id),
                            targets=atomic_targets,
                        )
                    try:
                        await assert_pipeline_targets_safe(
                            pipe,
                            [physical_sink_name(table) for table in explicit_tables],
                        )
                    except SingleStoreTargetGuardError as exc:
                        raise ValidationException(str(exc)) from exc

                    metadata_started = time.perf_counter()
                    cols_map = await fetch_columns_by_table(
                        self.run_repo.session, source_conn.id,
                        explicit_tables, source_conn.db_type,
                    )
                    await fill_uncached_oracle_columns(
                        source_conn, explicit_tables, cols_map
                    )
                    await ensure_index_health(
                        self.run_repo.session, source_conn,
                        [(t.source_schema, t.source_table) for t in explicit_tables],
                        cols_map,
                    )
                    if settings.USE_ICEBERG_SINK and source_conn.db_type == "oracle":
                        await apply_lake_target_hints(
                            explicit_tables, cols_map,
                            pipe.sink_database or _ingest_ns(),
                            add_columns=read_schema_policy(pipe.mapping_rules)[0],
                        )
                    _merge_runtime_layout_flags(
                        cols_map,
                        list(explicit_tables),
                        drift_report.current_columns,
                    )
                    rowcount_map = await fetch_row_count_by_table(
                        self.run_repo.session, source_conn.id, explicit_tables,
                    )
                    _phase_done("source_metadata", metadata_started)
                    # [2026-06-11 numeric fidelity] Đảm bảo numeric_profile
                    # trước codegen — stats dictionary (~ms) / probe bounded.
                    # Persist để run sau không tính lại.
                    if source_conn.db_type == "oracle":
                        profile_started = time.perf_counter()
                        prof_changed = await np_svc.ensure_numeric_profiles(
                            source_conn, list(explicit_tables), cols_map,
                            sink_namespace=pipe.sink_database or _ingest_ns(),
                        )
                        if prof_changed:
                            await self.run_repo.session.commit()
                        logger.info(
                            "pipeline_trigger_phase",
                            pipeline_id=str(pipeline_id),
                            phase="numeric_profile",
                            duration_ms=round(
                                (time.perf_counter() - profile_started) * 1000, 2
                            ),
                            changed=prof_changed,
                        )
                        startup_phase_ms["numeric_profile"] = round(
                            (time.perf_counter() - profile_started) * 1000, 2
                        )
                    partition_started = time.perf_counter()
                    partition_values_map = await resolve_partition_values(
                        source_conn, explicit_tables,
                    )
                    _phase_done("partition_values", partition_started)
                    rowid_started = time.perf_counter()
                    oracle_rowid_plans, oracle_rowid_skipped = await self._plan_oracle_rowid(
                        pipe, source_conn, explicit_tables,
                        cols_map, rowcount_map, partition_values_map,
                    )
                    _phase_done("oracle_rowid", rowid_started)
                    rowid_planned = {
                        (p["schema"], p["table"]) for p in oracle_rowid_plans
                    }
                    bounds_started = time.perf_counter()
                    split_bounds_map = await fetch_split_bounds(
                        source_conn, tables_needing_bounds(pipe, [
                            t for t in explicit_tables
                            if (t.source_schema or "", t.source_table) not in rowid_planned
                        ], cols_map, rowcount_map),
                    )
                    _phase_done("split_bounds", bounds_started)
                    codegen_started = time.perf_counter()
                    base_waves = generate_seatunnel_waves(
                        pipe, source_conn, explicit_tables,
                        columns_by_table=cols_map,
                        row_count_by_table=rowcount_map,
                        partition_values_by_table=partition_values_map,
                        split_bounds_by_table=split_bounds_map,
                        pipeline_run_id=str(planned_run_id),
                        independent=independent,
                    )
                    _phase_done("hocon_codegen", codegen_started)
                    base_hocon = base_waves[0]

        # Tập bảng THỰC của run này — dùng cho cả backfill predelete lẫn
        # "mốc bắt đầu" (watermark_initial). Single-table legacy (table_repo
        # None) không có pipeline_tables → rỗng.
        run_tables = (
            list(expanded_tables) if is_lazy
            else list(explicit_tables) if self.table_repo is not None
            else []
        )

        # Validate requested backfill subsets here, but defer every destructive
        # DELETE to the Dagster worker.  The old flow deleted data before a
        # durable PipelineRun existed and before schema preflight; a Dagster
        # launch failure could therefore leave a silent hole in the target.
        if backfill_ranges_by_sink:
            bf_tables = [
                t for t in run_tables
                if t.sink_table in backfill_ranges_by_sink
            ]
            if not bf_tables:
                raise ValidationException(
                    "Không tìm thấy bảng backfill trong run hiện tại."
                )
            logger.info(
                "backfill_table_cleanup_planned",
                pipeline_id=str(pipeline_id),
                tables=[t.sink_table for t in bf_tables],
                ranges=backfill_ranges_by_sink,
            )
            bf_note = f"[backfill {len(bf_tables)} table(s)]"
            reason = f"{reason} {bf_note}".strip() if reason else bf_note
        elif backfill_from is not None:
            bf_tables = [
                t for t in run_tables
                if (getattr(t, "sync_mode", None) or pipe.sync_mode) == "incremental"
                and t.watermark_column
            ]
            if not bf_tables:
                raise ValidationException(
                    "Backfill cần ít nhất 1 bảng incremental có watermark "
                    "column — pipeline này toàn full_load hoặc thiếu watermark."
                )
            logger.info(
                "backfill_cleanup_planned",
                pipeline_id=str(pipeline_id),
                tables=[t.sink_table for t in bf_tables],
                backfill_from=backfill_from,
                backfill_to=backfill_to or backfill_from,
            )
            bf_note = (
                f"[backfill {backfill_from}..{backfill_to or backfill_from}]"
            )
            reason = f"{reason} {bf_note}".strip() if reason else bf_note

        watermark = _resolve_last_watermark(pipe)
        # [Bug 2 fix 2026-05-26] Multi-table per-table watermark dict —
        # codegen emit `${LAST_WATERMARK__<sink>}` per table khi sync_mode
        # incremental + watermark_column. Trước đây không ai substitute.
        per_table_wm = _resolve_per_table_watermarks(pipe)
        # [2026-09-05] The run ceiling is formatted per value kind, so the
        # substitution needs to know each table's kind. Read from the same
        # tables the run was built from rather than re-deriving it.
        per_table_value_kinds = {
            t.sink_table: (getattr(t, "watermark_value_kind", None) or "")
            for t in run_tables
            if getattr(t, "sink_table", None)
        }
        # [2026-06-11 mốc bắt đầu] {sink_table: watermark_initial} cho các bảng
        # incremental. Chỉ áp lần ĐẦU (sink chưa có run watermark trong
        # per_table_wm) → substitution sinh `wm_col >= initial`. Backfill set →
        # bỏ qua (clause đã bị thay bằng range, không còn placeholder).
        per_table_initial = {
            t.sink_table: t.watermark_initial
            for t in run_tables
            if (getattr(t, "sync_mode", None) or pipe.sync_mode) == "incremental"
            and t.watermark_column
            and getattr(t, "watermark_initial", None)
        }
        # [2026-06-23 watermark động] Bảng có watermark_initial dạng Jinja
        # (`{{ run_date_offset(-1, fmt='yyyymmdd') }}`) → resolve mỗi run thành
        # giá trị cụ thể, chuyển sang slice mode (exact-match, idempotent):
        #   - Pre-delete `wm = resolved` (range lo=hi)
        #   - WHERE `wm >= 'resolved' AND wm <= 'resolved'`
        # Bỏ khỏi per_table_initial + per_table_wm để substitute KHÔNG fall
        # vào path cumulative `> MAX`. Backfill explicit (admin trigger) thắng
        # — KHÔNG ghi đè khi user đã chọn dải.
        #
        # [2026-06-24 rolling window] Range form `"<lo>..<hi>"` (ít nhất 1 nửa
        # Jinja) chuyển sang window mode: pre-delete cả dải + WHERE BETWEEN.
        # Cùng đường code, chỉ khác lo<hi vs lo=hi. Bắt được updates ở mọi
        # row trong window (1..N tháng gần nhất tuỳ expression người dùng gõ).
        from app.services.watermark_template import (
            app_today,
            is_dynamic_watermark,
            parse_watermark_window,
            render_watermark,
        )
        from app.templating.sql_render import SqlRenderError
        # One date for every expression of this run; kept in the run metadata
        # so readiness checks ask about the same day the slices were cut for.
        run_date = app_today()
        envelope_meta = (
            (existing_run.run_metadata or {}) if existing_run is not None else {}
        )
        occurrence = (
            (envelope_meta.get('scheduled_readiness') or {}).get('occurrence')
            or envelope_meta.get('scheduled_occurrence')
        )
        if occurrence:
            # A scheduled run still owes its occurrence's slice when its flag
            # arrives after midnight or its dispatch queues. 26/10/2026: the
            # 17:30 ACCS run, held for its flag until 23:59, started at 00:00
            # and asked for 26/10's flag instead of 25/10's.
            run_date = datetime.fromisoformat(occurrence).astimezone(
                ZoneInfo(settings.APP_TIMEZONE)
            ).date()
        dynamic_ranges: dict[str, tuple[str, str]] = {}
        # [2026-06-25 fix bảng to bị ingest dư] Per-table backfill (UI "Chạy
        # bảng này") phải THẮNG dynamic window — user đã chọn dải 1 tháng thì
        # KHÔNG được resolve `watermark_initial` 3-tháng đè lên. Trước fix
        # này guard chỉ check `backfill_from` (pipeline-level) → backfill
        # per-table 202604 bị mở rộng thành 202604..202606 (window expression
        # `{{ to_yyyymm(run_date_offset(months=-2)) }}..{{ to_yyyymm(run_date) }}`)
        # → ingest 1.67M dòng thay vì 647K (sự cố DWB_ACCT_ACTVTN_BH ngày
        # 2026-06-25). Bỏ qua sinks đã có explicit range.
        if backfill_from is None:
            already_explicit = set(backfill_ranges_by_sink.keys())
            for sink, expr in list(per_table_initial.items()):
                if sink in already_explicit:
                    # Per-table backfill thắng — user input chuẩn xác hơn window.
                    del per_table_initial[sink]
                    per_table_wm.pop(sink, None)
                    continue
                rng: Optional[tuple[str, str]] = None
                try:
                    rng = parse_watermark_window(expr, run_date=run_date)
                except (SqlRenderError, ValueError) as e:
                    raise ValidationException(
                        f"Biểu thức 'Mốc bắt đầu' của bảng "
                        f"{sink} không hợp lệ: {e}"
                    )
                if rng is None and is_dynamic_watermark(expr):
                    try:
                        resolved = render_watermark(expr, run_date=run_date)
                    except (SqlRenderError, ValueError) as e:
                        raise ValidationException(
                            f"Biểu thức 'Mốc bắt đầu' của bảng "
                            f"{sink} không hợp lệ: {e}"
                        )
                    rng = (resolved, resolved)
                if rng is not None:
                    dynamic_ranges[sink] = rng
                    del per_table_initial[sink]
                    per_table_wm.pop(sink, None)
            if dynamic_ranges:
                backfill_ranges_by_sink = {
                    **(backfill_ranges_by_sink or {}),
                    **dynamic_ranges,
                }
                for sink, (lo, hi) in dynamic_ranges.items():
                    logger.info(
                        "watermark_dynamic_resolved",
                        pipeline_id=str(pipeline_id),
                        sink_table=sink,
                        resolved_lo=lo,
                        resolved_hi=hi,
                    )

        # Build one atomic worker-side cleanup plan for incremental APPEND.
        # A normal run uses a strict `> committed watermark` cursor and needs
        # no destination scan. A canceled/failed table never advances state;
        # its next attempt deletes that exact open tail before APPEND. Explicit
        # backfill/rolling windows remain inclusive replace operations.
        cleanup_slices: list[dict[str, Any]] = []
        ingest_windows: dict[str, dict[str, Any]] = {}
        latest_table_status: dict[UUID, str] = {}
        uncommitted_cursor_sinks = _sinks_with_uncommitted_cursor(pipe)
        if self.table_run_repo is not None:
            stable_table_ids = [
                t.id for t in run_tables if getattr(t, "id", None) is not None
            ]
            latest_table_status = (
                await self.table_run_repo.latest_status_by_table_ids(
                    pipeline_id, stable_table_ids
                )
            )
        for table in run_tables:
            mode = getattr(table, "sync_mode", None) or pipe.sync_mode
            if mode != "incremental" or not table.watermark_column:
                ingest_windows[table.sink_table] = {"mode": "full_load"}
                continue

            lo: Optional[str] = None
            hi: Optional[str] = None
            cleanup_hi: Optional[str] = None
            lower_inclusive = True
            needs_cleanup = True
            if backfill_from is not None:
                lo = backfill_from
                hi = backfill_to or backfill_from
                cleanup_hi = hi
            elif table.sink_table in backfill_ranges_by_sink:
                lo, hi = backfill_ranges_by_sink[table.sink_table]
                cleanup_hi = hi
            elif table.sink_table in per_table_wm:
                lo = per_table_wm[table.sink_table]
                lower_inclusive = False
                table_id = getattr(table, "id", None)
                prior_status = (
                    latest_table_status.get(table_id)
                    if table_id is not None
                    else (latest_run.status if latest_run is not None else None)
                )
                # A successful table left no rows above its persisted MAX.
                # Skipping DELETE here keeps normal startup constant-time.
                # Unless the MAX was never read: then rows above the stored
                # cursor did land, and reloading from it without the delete
                # appends them a second time.
                needs_cleanup = (
                    prior_status != "success"
                    or table.sink_table in uncommitted_cursor_sinks
                )
            elif table.sink_table in per_table_initial:
                lo = per_table_initial[table.sink_table]

            if lo is None:
                ingest_windows[table.sink_table] = {
                    "mode": "incremental",
                    "watermark_column": table.watermark_column,
                    "lo": None,
                    "hi": hi,
                    "lower_inclusive": lower_inclusive,
                }
                continue
            if not _BACKFILL_VALUE_RE.match(str(lo)) or (
                hi is not None and not _BACKFILL_VALUE_RE.match(str(hi))
            ):
                raise ValidationException(
                    "Giá trị watermark chỉ cho phép chữ/số và _ - : . "
                    "(vd 20260610 hoặc 2026-06-10 00:00:00)"
                )
            # A range of whole days on a DATE/TIMESTAMP column ends before
            # 00:00 of the next day, at the target as at the source; the
            # window keeps naming its days for retries, gaps and flags.
            from app.services.watermark_template import day_after

            kind = getattr(table, "watermark_value_kind", None)
            cleanup_after = day_after(kind, cleanup_hi)
            if needs_cleanup:
                entry = {
                    "table_name": physical_sink_name(table),
                    "state_key": table.sink_table,
                    "watermark_column": str(table.watermark_column),
                    "lo": str(lo),
                    "hi": (
                        cleanup_after if cleanup_after is not None
                        else str(cleanup_hi) if cleanup_hi is not None else None
                    ),
                    "lower_inclusive": lower_inclusive,
                    "upper_inclusive": cleanup_after is None,
                }
                scope_filter = _range_scope_filter(table)
                if scope_filter:
                    entry["scope_filter"] = scope_filter
                cleanup_slices.append(entry)
            ingest_windows[table.sink_table] = {
                "mode": "incremental",
                "watermark_column": str(table.watermark_column),
                "lo": str(lo),
                "hi": str(hi) if hi is not None else None,
                "lower_inclusive": lower_inclusive,
            }
            hi_after = day_after(kind, hi)
            if hi_after is not None:
                ingest_windows[table.sink_table]["hi_exclusive"] = hi_after

        # Tables left with no lower bound would read their whole source and
        # append it; resume them from the target instead when it has rows.
        from app.services.starrocks_watermark import query_watermark_with_status

        await resume_cursorless_tables(
            run_tables, ingest_windows, per_table_wm, query_watermark_with_status,
            sink_namespace=pipe.sink_database or _ingest_ns(),
        )

        if source_set_plan is not None:
            # The set's months (or the whole table) replace on a staging
            # branch; its window says which, for the run page.
            from app.services.source_set.planner import _local_now

            today = _local_now().date().isoformat()
            for tp in source_set_plan.tables:
                ingest_windows[tp.sink] = tp.window()
                cleanup_slices.append(tp.slice(physical_sink_name(tp.table), today))
        incremental_cleanup_plan = (
            json.dumps({"version": 1, "slices": cleanup_slices})
            if cleanup_slices else ""
        )
        # [2026-06-11 numeric fidelity — guard] TRƯỚC khi submit: đếm dòng vi
        # phạm kiểu decimal trên ĐÚNG slice sắp kéo. Slice nhỏ (incremental,
        # indexed) chạy inline tại đây — vi phạm thì TỰ HIỆU CHỈNH profile +
        # regen HOCON ngay trong cùng trigger (user không thấy gì); chỉ chặn
        # khi toán học bất khả (sink có data + cần đổi scale). Slice lớn
        # (full_load/lần đầu) defer sang Dagster asset (async, phút OK).
        numeric_guard_plan = ""
        if src_db_type == "oracle" and run_tables and cols_map and source_set_plan is None:
            def _regen_hocon() -> str:
                nonlocal base_waves
                tabs = expanded_tables if is_lazy else explicit_tables
                if len(base_waves) > 1:
                    # A run split into waves (the source caps its sessions)
                    # has to stay split. Regenerating a single HOCON for every
                    # table here made that text wave 0, so wave 0 loaded all
                    # tables and each later wave loaded its share again —
                    # duplicates, and a session count past the source's cap.
                    base_waves = generate_seatunnel_waves(
                        pipe, source_conn, tabs,
                        columns_by_table=cols_map,
                        row_count_by_table=rowcount_map,
                        partition_values_by_table=partition_values_map,
                        split_bounds_by_table=split_bounds_map,
                        independent=independent,
                    )
                    return base_waves[0]
                return generate_seatunnel_hocon_for_tables(
                    pipe, source_conn, tabs,
                    columns_by_table=cols_map,
                    row_count_by_table=rowcount_map,
                    partition_values_by_table=partition_values_map,
                    split_bounds_by_table=split_bounds_map,
                    pipeline_run_id=str(planned_run_id),
                )

            base_hocon, numeric_guard_plan = await self._numeric_guard(
                pipe=pipe,
                source_conn=source_conn,
                run_tables=run_tables,
                base_hocon=base_hocon,
                regen_hocon=_regen_hocon,
                watermark=watermark,
                per_table_wm=per_table_wm,
                per_table_initial=per_table_initial,
                backfill_from=backfill_from,
                backfill_to=backfill_to,
                backfill_ranges_by_sink=backfill_ranges_by_sink,
                per_table_value_kinds=per_table_value_kinds,
            )

        # [SingleStore POC 2026-07] Sink giờ là SingleStore (namespace flat),
        # không còn PG datalake — password lấy từ LAKEHOUSE_URL/STARROCKS_URL
        # (alias, xem app/core/config.py) thay vì settings.DATALAKE_PASSWORD.
        # Credentials stay placeholders here: the Dagster op resolves them in
        # memory at submit time. `src_pwd` was decrypted above only to fail
        # the trigger early when the stored secret is unreadable.
        def _resolve(hocon: str) -> str:
            return _substitute_placeholders(
                hocon,
                source_password=None,
                sink_password=None,
                last_watermark=watermark,
                per_table_watermarks=per_table_wm,
                per_table_initial=per_table_initial,
                backfill_from=backfill_from,
                backfill_to=backfill_to,
                backfill_ranges_by_sink=backfill_ranges_by_sink,
                per_table_value_kinds=per_table_value_kinds,
                source_db_type=src_db_type,
            )

        resolved_hocon = _resolve(base_hocon)
        # The numeric guard may have rewritten `base_hocon` in place; when it
        # did, the first wave is that corrected text rather than the generated
        # one, so resolve the remaining waves separately and keep wave 0 as is.
        resolved_waves = (
            [resolved_hocon] + [_resolve(w) for w in base_waves[1:]]
            if len(base_waves) > 1
            else []
        )

        # [Proposal 002] Mark retry lineage on the row directly so the FE
        # can render the breadcrumb without a join. `retry_of_table_ordinals`
        # is the canonical list of ordinals this run is touching (sorted to
        # keep diff-friendly; empty list → full re-run by convention).
        is_retry = parent_run_id is not None
        subset_ordinals = (
            backfill_subset_ordinals
            if backfill_subset_ordinals is not None
            else sorted(table_ordinals) if table_ordinals is not None
            else None
        )
        from app.services.batch_run_contract import run_contract

        prepared_metadata = {
            # Every table this run was asked to load, including any left out
            # because the source could not read it: a retry of those checks
            # them against this snapshot, and a table missing from it read as
            # "its configuration changed" instead of the real reason (24/09).
            "config_snapshot": run_contract(
                pipe, run_tables + [table for table, _ in skipped_unreadable]
            ),
            "ingest_windows": ingest_windows,
            "run_date": run_date.isoformat(),
            "trigger_started_at": trigger_started_at,
            "preparation_started_at": trigger_started_at,
            "startup_phase_ms": dict(startup_phase_ms),
            "atomic_publish_targets": [
                t.sink_table
                for t in run_tables
                if int(getattr(t, "sink_version", 1) or 1) > 1
                and (getattr(t, "sync_mode", None) or pipe.sync_mode)
                == "full_load"
            ],
        }
        if oracle_rowid_plans:
            prepared_metadata.update({
                "oracle_rowid_mode": "auto",
                "oracle_rowid_source_connection_id": str(source_conn.id),
                "oracle_rowid_plans": oracle_rowid_plans,
            })
        if oracle_rowid_skipped:
            prepared_metadata["oracle_rowid_skipped"] = oracle_rowid_skipped[:50]
        if source_set_plan is not None:
            prepared_metadata["source_sets"] = source_set_plan.manifest()
        if skipped_unreadable:
            prepared_metadata["skipped_unreadable"] = [
                {"ordinal": table.ordinal, "source_table": table.source_table, "reason": reason}
                for table, reason in skipped_unreadable
            ]
        if existing_run is None:
            # Direct/legacy callers still create the audit row here. HTTP
            # callers use ``enqueue`` and arrive with a durable queued row.
            run_number = await self.run_repo.next_run_number(pipeline_id)
            locked_latest = await self.run_repo.get_latest_one(pipeline_id)
            if (
                locked_latest
                and locked_latest.status in _IN_FLIGHT_TRIGGER_STATUSES
            ):
                raise ValidationException(
                    f"Pipeline vừa có run #{locked_latest.run_number} ở trạng thái "
                    f"'{locked_latest.status}' từ một yêu cầu đồng thời — không "
                    "khởi chạy job thứ hai."
                )
            await self.run_repo.lock_source_and_get_inflight(pipe.source_connection_id)
            prepared_metadata.update(await self._reserve_source_readers(
                pipe, source_conn, resolved_waves or [resolved_hocon],
            ))
            run = await self.run_repo.create(PipelineRun(
                id=planned_run_id,
                pipeline_id=pipeline_id,
                run_number=run_number,
                status="pending",
                triggered_by=triggered_by,
                triggered_by_user=user_id,
                error_message=None,
                parent_run_id=parent_run_id,
                is_retry=is_retry,
                retry_of_table_ordinals=subset_ordinals,
                run_metadata=prepared_metadata,
            ))
        else:
            run = existing_run
            await self.run_repo.session.refresh(run)
            if run.status not in {"queued", "pending"}:
                raise ValidationException(
                    f"Run #{run.run_number} đã chuyển sang '{run.status}' "
                    "trong lúc chuẩn bị; không submit ingestion."
                )
            await self.run_repo.lock_source_and_get_inflight(pipe.source_connection_id)
            prepared_metadata.update(await self._reserve_source_readers(
                pipe, source_conn, resolved_waves or [resolved_hocon], exclude_run_id=run.id,
            ))
            run.status = "pending"
            run.error_message = None
            run.parent_run_id = parent_run_id
            run.is_retry = is_retry
            run.retry_of_table_ordinals = subset_ordinals
            run.run_metadata = {
                **dict(run.run_metadata or {}),
                **prepared_metadata,
                "prepared_at": datetime.now(timezone.utc).isoformat(),
            }
            run = await self.run_repo.update(run)

        # [D-028] Pre-create N pipeline_table_runs rows (status='pending').
        # Orchestration sẽ update từng row khi terminal. Snapshot source/sink
        # name tại thời điểm trigger (FK SET NULL khi config thay đổi sau).
        if self.table_run_repo is not None:
            # [D-033] Lazy: dùng expanded_tables (transient — KHÔNG có
            # pipeline_table_id). Explicit: load từ pipeline_tables.
            # [Proposal 002] When retrying a subset, `explicit_tables` is
            # already filtered above — reuse instead of refetching so the
            # pre-created table_runs match the HOCON exactly.
            if is_lazy:
                source_tables = expanded_tables
            elif self.table_repo is not None:
                if (
                    table_ordinals is not None
                    or backfill_subset_ordinals is not None
                    # A source-set run loads only the tables with a month owed.
                    or source_set_plan is not None
                ):
                    source_tables = list(explicit_tables)
                else:
                    source_tables = await self.table_repo.list_by_pipeline(
                        pipeline_id
                    )
            else:
                source_tables = []

            existing_table_runs = (
                await self.table_run_repo.list_by_run(run.id)
                if existing_run is not None else []
            )
            if source_tables and not existing_table_runs:
                table_runs = [
                    PipelineTableRun(
                        run_id=run.id,
                        pipeline_table_id=getattr(t, "id", None),
                        source_schema=t.source_schema,
                        source_table=t.source_table,
                        sink_table=t.sink_table,
                        ordinal=t.ordinal,
                        status="pending",
                    )
                    for t in source_tables
                ]
                await self.table_run_repo.bulk_create(table_runs)
                run.total_tables = len(source_tables)
                run.tables_succeeded = 0
                run.tables_failed = 0
                run = await self.run_repo.update(run)
            elif existing_table_runs:
                # A transient Dagster launch failure retries preparation of
                # the same envelope. Reuse its audit children instead of
                # duplicating N pipeline_table_runs on every retry.
                run.total_tables = len(existing_table_runs)
            if skipped_unreadable:
                run = await self._record_skipped_unreadable(run, skipped_unreadable)

        # Build Dagster run_config — KHÔNG log HOCON đã sub (chứa password).
        # [M1a Source Readiness] `source_readiness_check` op chạy TRƯỚC
        # ingest_pipeline trong DAG; cả 2 op đều require pipeline_id +
        # pipeline_run_id. Op fast-paths về ready=True khi pipeline không có
        # readiness check enabled (xem `readiness_service.poll_until_ready...`).
        full_load_targets = _full_load_sink_targets(pipe, run_tables)
        iceberg_fanout_targets = _iceberg_full_load_fanout_targets(
            resolved_waves or [resolved_hocon], full_load_targets
        )
        run_config: dict[str, Any] = {
            "ops": {
                "source_readiness_check": {
                    "config": {
                        "pipeline_id": str(pipeline_id),
                        "pipeline_run_id": str(run.id),
                        "table_ordinals": subset_ordinals,
                    }
                },
                "ingest_pipeline": {
                    "config": {
                        "pipeline_id": str(pipeline_id),
                        "pipeline_run_id": str(run.id),
                        "seatunnel_config": resolved_hocon,
                        "sync_mode": pipe.sync_mode,
                        # Exact per-run subset. [] is intentional and means
                        # "do not truncate" (notably incremental backfill),
                        # even when the legacy parent mode is full_load.
                        "full_load_targets": full_load_targets,
                        "atomic_publish_targets": list(
                            prepared_metadata["atomic_publish_targets"]
                        ),
                        # [2026-06-11 numeric fidelity] Guard plan defer cho
                        # slice lớn — asset chạy trước submit (xem
                        # orchestration/assets/seatunnel.py). Chứa creds nguồn
                        # như seatunnel_config (cùng mức exposure, không log).
                        "numeric_guard": numeric_guard_plan,
                    }
                },
            }
        }
        if resolved_waves:
            run_config["ops"]["ingest_pipeline"]["config"][
                "seatunnel_waves"
            ] = resolved_waves
            if independent:
                # The worker runs these waves as independent table jobs
                # sharing the source's readers (`_run_table_jobs`).
                run_config["ops"]["ingest_pipeline"]["config"][
                    "table_job_reader_budget"
                ] = int(prepared_metadata.get("source_readers") or (table_job_reader_budget(source_conn)))
            logger.info(
                "pipeline_trigger_waves",
                pipeline_id=str(pipeline_id),
                waves=len(resolved_waves),
            )
        if iceberg_fanout_targets:
            run_config["ops"]["ingest_pipeline"]["config"][
                "iceberg_full_load_fanout_targets"
            ] = iceberg_fanout_targets
            logger.info(
                "pipeline_iceberg_full_load_fanout",
                pipeline_id=str(pipeline_id),
                targets=iceberg_fanout_targets,
            )
        if incremental_cleanup_plan:
            # Omit the optional field when there is no failed/canceled tail.
            # Besides keeping run config compact, this preserves rolling
            # compatibility while an older Dagster code location is draining
            # a long job. A non-empty cleanup never degrades to unsafe APPEND:
            # it is sent explicitly and old schemas reject it before launch.
            run_config["ops"]["ingest_pipeline"]["config"][
                "incremental_cleanup_plan"
            ] = incremental_cleanup_plan
        tags = [
            {"key": "pipeline_id", "value": str(pipeline_id)},
            {"key": "pipeline_run_id", "value": str(run.id)},
            {"key": "triggered_by", "value": triggered_by},
        ]
        if reason:
            tags.append({"key": "reason", "value": reason[:200]})

        # Durability boundary: Dagster uses a different DB connection and may
        # start immediately. A SQLAlchemy flush is not visible to that worker;
        # commit the run + table-run audit rows before launch so preflight,
        # cleanup or TRUNCATE can never race ahead of their durable record.
        await self.run_repo.session.commit()

        client = await self._get_dagster()
        dagster_launch_started = time.perf_counter()
        try:
            dagster_run_id = await client.launch_run(
                settings.DAGSTER_JOB_NAME, run_config, tags=tags
            )
        except DagsterClientError as e:
            run.status = "queued" if existing_run is not None else "failed"
            run.error_message = f"Dagster trigger failed: {e.message}"
            await self.run_repo.update(run)
            # [BUG-FIX 2026-05-16] Commit TRƯỚC khi raise — nếu không, get_db
            # dependency sẽ rollback toàn bộ session khi nhận exception, mất
            # luôn cả PipelineRun row đã tạo lẫn cập nhật status='failed'.
            # Hậu quả trước fix: user thấy toast lỗi nhưng Run History trống —
            # vi phạm audit trail (banking/healthcare không chấp nhận).
            await self.run_repo.session.commit()
            logger.error(
                "pipeline_trigger_failed",
                pipeline_id=str(pipeline_id),
                run_id=str(run.id),
                error=e.message,
            )
            raise

        _phase_done("dagster_launch", dagster_launch_started)
        accepted_metadata = {
            "startup_phase_ms": dict(startup_phase_ms),
            "dagster_accepted_at": datetime.now(timezone.utc).isoformat(),
            "trigger_total_ms": round(
                (time.perf_counter() - trigger_started) * 1000, 2
            ),
        }
        # Dagster can start the worker before launch_run() returns. Merge the
        # API timing patch in SQL instead of assigning the ORM JSON object, or
        # a fast worker's `worker_started_at` metadata could be overwritten.
        await self.run_repo.session.execute(
            text(
                "UPDATE pipeline_runs SET dagster_run_id=:dagster_run_id, "
                "metadata=COALESCE(metadata, '{}'::jsonb) || CAST(:patch AS jsonb) "
                "WHERE id=:run_id"
            ),
            {
                "dagster_run_id": dagster_run_id,
                "patch": json.dumps(accepted_metadata),
                "run_id": run.id,
            },
        )
        await self.run_repo.session.commit()
        await self.run_repo.session.refresh(run)
        logger.info(
            "pipeline_triggered",
            pipeline_id=str(pipeline_id),
            run_id=str(run.id),
            run_number=run.run_number,
            dagster_run_id=dagster_run_id,
            triggered_by_user=str(user_id),
            duration_ms=round((time.perf_counter() - trigger_started) * 1000, 2),
        )
        return run

    # ─── List runs ───────────────────────────────────────────────────────
    async def list_runs(
        self, pipeline_id: UUID, skip: int = 0, limit: int = 20, **filters
    ) -> tuple[list[PipelineRun], int]:
        pipe = await self.pipe_repo.get_by_id(pipeline_id)
        if not pipe:
            raise NotFoundException(f"Pipeline {pipeline_id} không tồn tại")
        return await self.run_repo.list_by_pipeline(
            pipeline_id, skip=skip, limit=limit, **filters
        )

    # ─── Plan A D5: Global firehose ──────────────────────────────────────
    async def list_all_runs(
        self,
        *,
        limit: int,
        cursor: Optional[str],
        statuses: Optional[list[str]],
    ) -> tuple[list[tuple[PipelineRun, str, str]], Optional[str]]:
        """Cross-pipeline runs feed with cursor pagination.

        Returns (items, next_cursor). `next_cursor=None` when feed is
        exhausted. Items shape `(PipelineRun, pipeline_name, pipeline_type)` —
        denormalized in the SQL join. [M14] pipeline_type for Batch/CDC filter.
        """
        decoded = _decode_cursor(cursor) if cursor else None
        # Fetch limit+1 so we can tell whether there's a next page without
        # a separate count query (true keyset — no COUNT(*) at all).
        rows = await self.run_repo.list_all_runs(
            limit=limit + 1, cursor=decoded, statuses=statuses or None
        )
        has_more = len(rows) > limit
        rows = rows[:limit]
        next_cursor: Optional[str] = None
        if has_more and rows:
            last_run = rows[-1][0]
            next_cursor = _encode_cursor(last_run.created_at, last_run.id)
        return rows, next_cursor

    # ─── ISS-30: Authoritative status counters ───────────────────────────
    async def count_all_runs_by_status(
        self,
        *,
        statuses: Optional[list[str]] = None,
    ) -> dict[str, int]:
        """Aggregate status counters over the same filtered set as
        `list_all_runs` (minus cursor). Returned in `GlobalRunListResponse.
        status_counts` so the FE chips reflect the whole feed, not just
        the loaded slice."""
        return await self.run_repo.count_all_runs_by_status(
            statuses=statuses or None
        )

    # ─── Cancel (Phase 3.4) ──────────────────────────────────────────────
    async def cancel_run(
        self, pipeline_id: UUID, run_id: UUID
    ) -> PipelineRun:
        """Mark `status='canceling'` (sentinel cho asset loop) + best-effort
        terminate Dagster run. Asset poll thấy sentinel → stop SeaTunnel job
        → mark 'canceled'. FE poll status để biết khi nào terminal thật."""
        pipe = await self.pipe_repo.get_by_id(pipeline_id)
        if not pipe:
            raise NotFoundException(f"Pipeline {pipeline_id} không tồn tại")

        run = await self.run_repo.get_scoped(pipeline_id, run_id)
        if not run:
            raise NotFoundException(
                f"Run {run_id} không thuộc pipeline {pipeline_id}"
            )

        # M1a: cho phép cancel khi đang chờ cờ nguồn — Dagster terminate sẽ
        # interrupt poll loop trong source_readiness_check_op (asyncio.sleep
        # raises CancelledError), op fail → job fail → run mark canceled.
        # Operator dùng khi cờ nguồn không bao giờ bật và họ muốn bỏ chờ
        # ngay thay vì đợi timeout (mặc định 120 phút).
        if run.status == "canceling":
            return run
        if run.status not in ("queued", "pending", "running", "waiting_source"):
            raise ValidationException(
                f"Run {run_id} status='{run.status}' — chỉ cancel được "
                f"khi pending/running/waiting_source"
            )

        run.status = "canceled" if run.status == "queued" else "canceling"
        if run.status == "canceled":
            run.finished_at = datetime.now(timezone.utc)
        run = await self.run_repo.update(run)
        # The worker polls this sentinel through a separate DB connection.
        # Make it durable before the best-effort Dagster RPC; otherwise a
        # slow/unreachable code server can delay the only cancellation path
        # and create a race where terminateRun targets an already-exiting
        # process.  The endpoint transaction may commit again after stale-run
        # reconciliation; this early boundary is intentionally idempotent.
        await self.run_repo.session.commit()

        if run.dagster_run_id:
            try:
                client = await self._get_dagster()
                await client.terminate_run(run.dagster_run_id)
            except AppException as e:
                # Soft-fail: status đã 'canceling', asset sẽ pick up sentinel
                logger.warning(
                    "cancel_dagster_terminate_failed",
                    run_id=str(run_id),
                    error=e.message,
                )
            # [2026-06-23] Nếu job Dagster ĐÃ terminal trước khi cancel (run
            # chết sớm / đã xong) thì asset-loop KHÔNG bao giờ flip 'canceling'
            # → kẹt vĩnh viễn (root cause #13). Đối soát ngay để finalize about
            # 'canceled'. Nếu Dagster còn đang terminate thật → giữ 'canceling',
            # asset-loop / sweeper sẽ hoàn tất.
            await self._reconcile_stale_run(run)
        logger.info(
            "pipeline_run_canceled",
            pipeline_id=str(pipeline_id),
            run_id=str(run_id),
            final_status=run.status,
        )
        return run

    # ─── Logs ────────────────────────────────────────────────────────────
    async def get_run_logs(
        self,
        pipeline_id: UUID,
        run_id: UUID,
        cursor: Optional[str] = None,
    ) -> dict[str, Any]:
        """Trả `{run_id, dagster_run_id, status, cursor, events}`.

        Nếu run chưa từng được Dagster nhận (dagster_run_id=None) → trả events=[]
        + status hiện tại của DB record. KHÔNG raise.
        """
        pipe = await self.pipe_repo.get_by_id(pipeline_id)
        if not pipe:
            raise NotFoundException(f"Pipeline {pipeline_id} không tồn tại")

        run = await self.run_repo.get_scoped(pipeline_id, run_id)
        if not run:
            raise NotFoundException(
                f"Run {run_id} không thuộc pipeline {pipeline_id}"
            )

        if not run.dagster_run_id:
            return {
                "run_id": run.id,
                "dagster_run_id": None,
                "status": run.status,
                "cursor": None,
                "events": [],
            }

        client = await self._get_dagster()
        try:
            payload = await client.get_run_logs(run.dagster_run_id, cursor=cursor)
        except AppException:
            # Bubble lên — global handler sẽ format. KHÔNG nuốt.
            raise

        return {
            "run_id": run.id,
            "dagster_run_id": run.dagster_run_id,
            "status": run.status,
            "cursor": payload.get("cursor"),
            "events": payload.get("events", []),
        }


def _ingest_ns() -> str:
    from app.core.lake_namespaces import ingest_namespace

    return ingest_namespace()
