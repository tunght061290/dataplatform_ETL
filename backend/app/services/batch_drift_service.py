"""Batch schema drift service — 2026-05-28.

Detect & enforce source-schema changes cho Batch pipeline trước khi
trigger Dagster job. Tách biệt CDC drift inbox (CdcSchemaDrift) — Batch
chỉ detect tại run start, quyết định ngay, không có queue pending review.

──────────────────────────────────────────────────────────────────────
Quy tắc nghiệp vụ (driven by `pipeline.mapping_rules.schema`)

  schema.auto_update_schema : bool (default True — xem batch_schema_policy)
    True  → ADD COLUMN ở source được auto propagate sang sink (Iceberg
            `schema-evolution-enabled=true`); chỉ apply additive. Mỗi lần
            tự thêm cột gửi 1 thông báo in-app (kèm nhắc nạp lại cho bảng
            chỉ lấy dữ liệu mới).
    False → tạm dừng pipeline trước khi tạo run để operator xác nhận
            (chỉ còn đặt được qua API).

  schema.on_breaking_change : 'pause' | 'version' (default 'pause')
    Áp dụng khi detect breaking change (DROP/TYPE_CHANGE/NULLABLE).
      pause   → chuyển pipeline sang inactive, không tạo run, audit + notify.
      version → chỉ giữ tương thích cho full-load legacy. Incremental luôn
                block vì bảng `_v<n>` mới không có lịch sử trước checkpoint.

──────────────────────────────────────────────────────────────────────
Snapshot lifecycle
- Run đầu tiên (snapshot=NULL): capture source columns → lưu vào
  pipeline_tables.source_schema_snapshot. KHÔNG so sánh, KHÔNG drift.
- Run tiếp theo: fetch current columns → so với snapshot → áp policy.
- Sau khi xử (kể cả full-load legacy → version bumped), CẬP NHẬT snapshot bằng
  current để các run sau không lặp lại cùng cảnh báo.
  Nếu policy=pause + block: KHÔNG cập nhật snapshot (để user thấy lại
  khi retry).

──────────────────────────────────────────────────────────────────────
Reuse `_fetch_source_columns` từ `source_schema_reader` (cùng logic
introspect MySQL/PG `information_schema.columns`).
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import re
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from typing import Any, Optional
from uuid import UUID

import structlog
from sqlalchemy import select, tuple_
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.exceptions import ValidationException
from app.models.batch_schema_drift import BatchSchemaDrift
from app.models.catalog import SourceTableCache
from app.models.connection import Connection
from app.models.pipeline import Pipeline
from app.models.pipeline_table import PipelineTable
from app.modules.audit.schemas import CreateAuditLog
from app.modules.audit.service import AuditService
from app.services.source_schema_reader import (
    _canonical_type,
    _fetch_source_columns,
)
from app.services import batch_drift_jdbc
from app.services.batch_schema_policy import read_schema_policy

logger = structlog.get_logger(__name__)


# ─── Data classes ───────────────────────────────────────────────────────

@dataclass
class ColumnChange:
    """Một thay đổi trên 1 cột."""
    table: PipelineTable
    change_type: str  # add_column | drop_column | type_change | nullable_change
    column_name: str
    severity: str  # 'additive' | 'breaking'
    from_type: Optional[str] = None
    to_type: Optional[str] = None
    message: str = ""


@dataclass
class DriftDecision:
    """Quyết định áp policy cho 1 ColumnChange."""
    change: ColumnChange
    resolution: str  # warn | auto_applied | blocked | version_bumped


@dataclass
class DriftReport:
    decisions: list[DriftDecision] = field(default_factory=list)
    bumped_tables: dict[UUID, int] = field(default_factory=dict)  # table.id → new sink_version
    fresh_snapshots: dict[UUID, list[dict[str, Any]]] = field(default_factory=dict)
    # Metadata của đúng lần probe hiện tại. Codegen dùng riêng các cờ layout
    # (vd Oracle native partition key), không thay thế type metadata giàu hơn
    # trong source_table_cache.
    current_columns: dict[UUID, list[dict[str, Any]]] = field(default_factory=dict)
    # Compatibility name used by existing callers; True for any policy block.
    has_breaking_blocked: bool = False
    pause_message: str = ""
    # Tables a policy block holds back, with the reason the run records for
    # each. The rest of the pipeline goes on loading.
    blocked_tables: dict[UUID, str] = field(default_factory=dict)

    @property
    def has_changes(self) -> bool:
        return bool(self.decisions)


@dataclass
class BatchDriftReview:
    """Current, source-verified review shown to a batch operator."""

    changes: list[ColumnChange] = field(default_factory=list)
    current_columns: dict[UUID, list[dict[str, Any]]] = field(default_factory=dict)
    fingerprint: Optional[str] = None
    checked_at: Optional[datetime] = None
    blockers: list[str] = field(default_factory=list)
    versioned_targets: list[str] = field(default_factory=list)
    rebuild_table_ids: list[UUID] = field(default_factory=list)
    has_pending: bool = False
    can_accept: bool = False
    message: str = ""


@dataclass(frozen=True)
class OracleObjectToken:
    """Cheap, exact identity of one selected Oracle table."""

    object_id: int
    last_ddl_at: datetime
    status: str
    # Oracle marks a view INVALID as soon as a dependency changes DDL, then
    # revalidates it lazily on first use — so the flag alone cannot tell a
    # view that will heal itself from one that raises ORA-04063. Set only for
    # a non-VALID object: None means a parse-only probe resolved it, a string
    # is the Oracle error that proves it is genuinely unreadable.
    probe_error: str | None = None
    object_type: str = "TABLE"


class SourceObjectsUnreadable(ValidationException):
    """Some selected Oracle tables/views cannot be read right now.

    ``objects`` maps each (OWNER, NAME) to the reason, so a caller can run the
    tables that are fine and record these as failed instead of refusing the
    whole pipeline over one broken view.
    """

    def __init__(self, message: str, objects: dict[tuple[str, str], str], detail: dict):
        super().__init__(message, detail=detail)
        self.objects = objects


class SourceDictionarySlow(ValidationException):
    """The Oracle dictionary did not answer a pre-run check in time.

    Nothing about the pipeline is wrong and the same check usually passes a
    few minutes later, so a queued run waits and asks again instead of
    failing. Only timeouts qualify: a wrong password retried on a timer can
    lock the account every pipeline on that source logs in with.
    """


# The driver's own call timeout (thick and thin spellings) and a connect that
# timed out at the listener.
_ORACLE_TIMEOUT_MARKERS = ("DPY-4024", "DPI-1067", "ORA-03156", "ORA-12170")


def _is_oracle_timeout(exc: BaseException) -> bool:
    text = str(exc)
    return isinstance(exc, TimeoutError) or any(m in text for m in _ORACLE_TIMEOUT_MARKERS)


_ORACLE_IDENTIFIER_RE = re.compile(r"^[A-Z][A-Z0-9_$#]*$")


def _probe_oracle_object(db: Any, cur: Any, owner: str, name: str) -> str | None:
    """Return None when a non-VALID Oracle object is still readable.

    ``cur.parse`` resolves names and forces the revalidation Oracle would do on
    first use, without fetching a row — so a view whose INVALID flag is merely
    stale passes here, while one that cannot be recompiled raises the same
    error the transport would hit after the sink was already truncated.
    """
    if not (_ORACLE_IDENTIFIER_RE.fullmatch(owner) and _ORACLE_IDENTIFIER_RE.fullmatch(name)):
        return f"Tên đối tượng không hợp lệ để kiểm tra: {owner}.{name}"
    previous_timeout = db.call_timeout
    # A stale view revalidates through a hard parse of its whole definition,
    # which routinely outlasts the dictionary-read budget above.
    db.call_timeout = max(
        previous_timeout, int(settings.BATCH_ORACLE_OBJECT_PROBE_TIMEOUT_MS)
    )
    try:
        cur.parse(f'SELECT * FROM "{owner}"."{name}"')
        return None
    except Exception as exc:  # noqa: BLE001 - any failure keeps the run blocked
        return " | ".join(str(exc).strip().splitlines())[:300]
    finally:
        db.call_timeout = previous_timeout


# ─── Diff core ──────────────────────────────────────────────────────────

def diff_columns(
    db_type: str,
    snapshot: list[dict[str, Any]],
    current: list[dict[str, Any]],
    table: PipelineTable,
) -> list[ColumnChange]:
    """So sánh snapshot vs current, trả về list[ColumnChange].

    Quy tắc severity:
      add_column       → additive (an toàn — sink chỉ thêm NULL cột mới)
      drop_column      → breaking (sink mất nguồn cho cột; nullable forever
                          hoặc row mất data)
      type_change      → breaking nếu canonical type khác. Widening cùng
                          family (int → int) coi như additive nếu code Type
                          mapping_to_canonical map về cùng giá trị.
      nullable_change  → additive nếu NOT NULL → NULL (relax); breaking nếu
                          NULL → NOT NULL (siết — có thể fail INSERT).

    Canonical type bridge để PG/MySQL aliases (varchar/text/character varying)
    không bị flag nhầm. Reuse map từ source_schema_reader.
    """
    snap_by_name = {c["name"]: c for c in snapshot}
    curr_by_name = {c["name"]: c for c in current}

    changes: list[ColumnChange] = []

    for name, cur in curr_by_name.items():
        if name not in snap_by_name:
            changes.append(
                ColumnChange(
                    table=table,
                    change_type="add_column",
                    column_name=name,
                    severity="additive",
                    to_type=str(cur.get("data_type") or ""),
                    message=f"Cột mới '{name}' ({cur.get('data_type')}) ở source.",
                )
            )

    for name, snap in snap_by_name.items():
        if name not in curr_by_name:
            changes.append(
                ColumnChange(
                    table=table,
                    change_type="drop_column",
                    column_name=name,
                    severity="breaking",
                    from_type=str(snap.get("data_type") or ""),
                    message=f"Cột '{name}' đã bị xoá khỏi source.",
                )
            )
            continue
        cur = curr_by_name[name]
        snap_canon = _canonical_type(db_type, snap.get("data_type"))
        cur_canon = _canonical_type(db_type, cur.get("data_type"))
        if snap_canon != cur_canon:
            changes.append(
                ColumnChange(
                    table=table,
                    change_type="type_change",
                    column_name=name,
                    severity="breaking",
                    from_type=str(snap.get("data_type") or ""),
                    to_type=str(cur.get("data_type") or ""),
                    message=(
                        f"Cột '{name}' đổi kiểu "
                        f"{snap.get('data_type')} → {cur.get('data_type')}."
                    ),
                )
            )
            continue
        if bool(snap.get("is_nullable")) != bool(cur.get("is_nullable")):
            # NOT NULL → NULL: relax, additive.
            # NULL → NOT NULL: siết, breaking (existing row có NULL → fail).
            tightening = snap.get("is_nullable") and not cur.get("is_nullable")
            changes.append(
                ColumnChange(
                    table=table,
                    change_type="nullable_change",
                    column_name=name,
                    severity="breaking" if tightening else "additive",
                    from_type="NULL" if snap.get("is_nullable") else "NOT NULL",
                    to_type="NULL" if cur.get("is_nullable") else "NOT NULL",
                    message=(
                        f"Cột '{name}' siết NOT NULL — row NULL hiện hữu "
                        "có thể fail."
                        if tightening
                        else f"Cột '{name}' nới sang NULL — không phá."
                    ),
                )
            )

    return changes


def _read_schema_policy(pipe: Pipeline) -> tuple[bool, str]:
    """Đọc mapping_rules.schema → (auto_update_schema, on_breaking_change)."""
    return read_schema_policy(pipe.mapping_rules)


# ─── Service ────────────────────────────────────────────────────────────

class BatchDriftService:
    def __init__(
        self,
        db: AsyncSession,
        audit: Optional[AuditService] = None,
    ):
        self.db = db
        self.audit = audit

    async def _pending_rows(self, pipeline_id: UUID) -> list[BatchSchemaDrift]:
        result = await self.db.execute(
            select(BatchSchemaDrift)
            .where(
                BatchSchemaDrift.pipeline_id == pipeline_id,
                BatchSchemaDrift.status == "detected",
                BatchSchemaDrift.resolution == "blocked",
            )
            .order_by(BatchSchemaDrift.detected_at.desc())
        )
        return list(result.scalars().all())

    @staticmethod
    def _table_key(
        source_schema: Optional[str], source_table: str, sink_table: str
    ) -> tuple[str, str, str]:
        return (
            (source_schema or "").casefold(),
            source_table.casefold(),
            sink_table.casefold(),
        )

    async def pending_review(
        self, pipe: Pipeline, tables: list[PipelineTable]
    ) -> BatchDriftReview:
        """Cheap inbox summary. Does not connect to the source database."""
        rows = await self._pending_rows(pipe.id)
        if not rows:
            return BatchDriftReview(
                has_pending=False,
                message="Không có thay đổi schema nào đang chờ xử lý.",
            )

        table_by_key = {
            self._table_key(t.source_schema, t.source_table, t.sink_table): t
            for t in tables
        }
        seen: set[tuple[str, str, str, str, str, str]] = set()
        changes: list[ColumnChange] = []
        for row in rows:
            table = table_by_key.get(
                self._table_key(row.source_schema, row.source_table, row.sink_table)
            )
            if table is None:
                continue
            dedupe = (
                str(table.id),
                row.change_type,
                row.column_name or "",
                row.from_type or "",
                row.to_type or "",
                row.message or "",
            )
            if dedupe in seen:
                continue
            seen.add(dedupe)
            changes.append(
                ColumnChange(
                    table=table,
                    change_type=row.change_type,
                    column_name=row.column_name or "",
                    severity=row.severity,
                    from_type=row.from_type,
                    to_type=row.to_type,
                    message=row.message or "",
                )
            )
        return BatchDriftReview(
            changes=changes,
            has_pending=bool(changes),
            can_accept=False,
            message=(
                "Cần kiểm tra lại schema nguồn trước khi có thể chấp nhận."
                if changes
                else "Không còn bảng cấu hình tương ứng với cảnh báo schema."
            ),
        )

    async def _fetch_review_columns(
        self,
        pipe: Pipeline,
        conn: Connection,
        tables: list[PipelineTable],
    ) -> dict[UUID, list[dict[str, Any]]]:
        async def _fetch(table: PipelineTable):
            return await self._fetch_current_columns(
                conn, table.source_schema, table.source_table
            )

        if conn.db_type == "oracle":
            fetched, _cache, _tokens, _cold_ids = await self._prepare_oracle_fetch(
                pipe, conn, tables
            )
            results: list[Any] = [
                error if error is not None else columns
                for columns, error in fetched
            ]
        else:
            results = list(
                await asyncio.gather(
                    *(_fetch(table) for table in tables), return_exceptions=True
                )
            )
        current: dict[UUID, list[dict[str, Any]]] = {}
        for table, result in zip(tables, results):
            if isinstance(result, BaseException):
                raise ValidationException(
                    "Không crawl lại được schema của bảng "
                    f"{table.source_schema or ''}.{table.source_table}; "
                    "pipeline vẫn được giữ tạm dừng.",
                    detail={"cause": str(result)[:300]},
                ) from result
            if not result:
                raise ValidationException(
                    "Nguồn trả về schema rỗng cho bảng "
                    f"{table.source_schema or ''}.{table.source_table}; "
                    "pipeline vẫn được giữ tạm dừng."
                )
            current[table.id] = [
                {key: value for key, value in column.items()
                 if key != "catalog_data_type"}
                for column in result
            ]
        return current

    @staticmethod
    def _review_fingerprint(
        tables: list[PipelineTable],
        current: dict[UUID, list[dict[str, Any]]],
    ) -> str:
        payload = [
            {
                "table_id": str(table.id),
                "columns": current.get(table.id, []),
            }
            for table in sorted(tables, key=lambda item: (item.ordinal, str(item.id)))
        ]
        raw = json.dumps(
            payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        ).encode("utf-8")
        return hashlib.sha256(raw).hexdigest()

    async def inspect_pending(
        self,
        pipe: Pipeline,
        conn: Connection,
        tables: list[PipelineTable],
    ) -> BatchDriftReview:
        """Re-crawl only affected tables and calculate the live diff."""
        pending = await self._pending_rows(pipe.id)
        if not pending:
            return BatchDriftReview(
                has_pending=False,
                message="Không có thay đổi schema nào đang chờ xử lý.",
            )
        keys = {
            self._table_key(row.source_schema, row.source_table, row.sink_table)
            for row in pending
        }
        affected = [
            table
            for table in tables
            if self._table_key(
                table.source_schema, table.source_table, table.sink_table
            ) in keys
        ]
        if not affected:
            return BatchDriftReview(
                has_pending=False,
                message="Các bảng từng cảnh báo không còn trong pipeline.",
            )

        current = await self._fetch_review_columns(pipe, conn, affected)
        changes: list[ColumnChange] = []
        blockers: list[str] = []
        versioned_targets: list[str] = []
        rebuild_table_ids: list[UUID] = []
        for table in affected:
            table_changes = diff_columns(
                conn.db_type,
                table.source_schema_snapshot or [],
                current[table.id],
                table,
            )
            changes.extend(table_changes)
            current_names = {
                str(column.get("name") or "").casefold()
                for column in current[table.id]
            }
            if table.sync_mode == "incremental" and (
                not table.watermark_column
                or table.watermark_column.casefold() not in current_names
            ):
                blockers.append(
                    f"{table.source_table}: cột nhận biết dữ liệu mới không còn "
                    "hợp lệ; hãy chọn lại cột này trước khi chấp nhận."
                )
            unsafe_incremental = any(
                change.change_type == "type_change"
                or (
                    change.change_type == "nullable_change"
                    and change.severity == "breaking"
                )
                for change in table_changes
            )
            has_breaking = any(
                change.severity == "breaking" for change in table_changes
            )
            if unsafe_incremental and table.sync_mode == "incremental":
                blockers.append(
                    f"{table.source_table}: thay đổi kiểu/NOT NULL trên bảng "
                    "nạp bù không thể tự tái tạo lịch sử an toàn. Hãy chuyển "
                    "bảng sang nạp lại toàn bộ hoặc tạo bảng đích mới."
                )
            elif has_breaking and table.sync_mode == "full_load":
                next_version = int(table.sink_version or 1) + 1
                versioned_targets.append(f"{table.sink_table}_v{next_version}")
                rebuild_table_ids.append(table.id)

        checked_at = datetime.now(timezone.utc)
        fingerprint = self._review_fingerprint(affected, current)
        return BatchDriftReview(
            changes=changes,
            current_columns=current,
            fingerprint=fingerprint,
            checked_at=checked_at,
            blockers=list(dict.fromkeys(blockers)),
            versioned_targets=list(dict.fromkeys(versioned_targets)),
            rebuild_table_ids=list(dict.fromkeys(rebuild_table_ids)),
            has_pending=bool(changes),
            can_accept=bool(changes) and not blockers,
            message=(
                "Schema nguồn vẫn khác snapshot đã lưu."
                if changes
                else "Schema nguồn đã trở về như cũ."
            ),
        )

    async def _resolve_pending_rows(
        self, pipeline_id: UUID, *, resolution: str, status: str = "resolved"
    ) -> None:
        for row in await self._pending_rows(pipeline_id):
            row.resolution = resolution
            row.status = status

    async def recheck_pending(
        self,
        pipe: Pipeline,
        conn: Connection,
        tables: list[PipelineTable],
    ) -> BatchDriftReview:
        """Refresh the pending review; resume automatically if source reverted."""
        review = await self.inspect_pending(pipe, conn, tables)
        if review.has_pending:
            return review
        await self._resolve_pending_rows(pipe.id, resolution="source_reverted")
        pipe.status = "active"
        review.message = (
            "Schema nguồn đã khớp lại. Pipeline được kích hoạt và sẽ chạy theo "
            "lịch hiện tại."
        )
        return review

    async def accept_pending(
        self,
        pipe: Pipeline,
        conn: Connection,
        tables: list[PipelineTable],
        *,
        expected_fingerprint: str,
        user_id: Optional[UUID] = None,
    ) -> BatchDriftReview:
        """Accept exactly the reviewed schema without deleting destination data."""
        review = await self.inspect_pending(pipe, conn, tables)
        if not review.has_pending:
            await self._resolve_pending_rows(pipe.id, resolution="source_reverted")
            pipe.status = "active"
            review.message = "Schema nguồn đã khớp lại; không có gì cần chấp nhận."
            return review
        if review.fingerprint != expected_fingerprint:
            raise ValidationException(
                "Schema nguồn đã thay đổi sau lần kiểm tra gần nhất. Hãy bấm "
                "‘Kiểm tra lại’ trước khi chấp nhận."
            )
        if review.blockers:
            raise ValidationException(
                "Chưa thể chấp nhận schema mới: " + " ".join(review.blockers)
            )

        changes_by_table: dict[UUID, list[ColumnChange]] = {}
        for change in review.changes:
            changes_by_table.setdefault(change.table.id, []).append(change)

        for table in tables:
            table_changes = changes_by_table.get(table.id)
            if not table_changes:
                continue
            # Every breaking full-load change is rebuilt into an isolated
            # physical candidate.  This includes a source DROP: an in-place
            # full refresh would TRUNCATE the only copy of the retired column's
            # historical values.  The guarded promotion retains that old
            # physical table as a rollback/audit backup instead.
            if table.sync_mode == "full_load" and any(
                c.severity == "breaking" for c in table_changes
            ):
                table.sink_version = int(table.sink_version or 1) + 1

            current = review.current_columns[table.id]
            current_names = {
                str(column.get("name") or "").casefold() for column in current
            }
            if table.field_mappings:
                table.field_mappings = [
                    mapping
                    for mapping in table.field_mappings
                    if str(mapping.get("source") or "").casefold() in current_names
                ]
                mapped_sources = {
                    str(mapping.get("source") or "").casefold()
                    for mapping in table.field_mappings
                }
                for change in table_changes:
                    if (
                        change.change_type == "add_column"
                        and change.column_name.casefold() not in mapped_sources
                    ):
                        table.field_mappings.append(
                            {
                                "source": change.column_name,
                                "sink": change.column_name,
                                "transform": "NONE",
                                "transform_config": None,
                            }
                        )
                        mapped_sources.add(change.column_name.casefold())
            table.source_schema_snapshot = current

        pending_rows = await self._pending_rows(pipe.id)
        pending_keys = {
            (
                self._table_key(row.source_schema, row.source_table, row.sink_table),
                row.change_type,
                row.column_name or "",
                row.from_type or "",
                row.to_type or "",
            )
            for row in pending_rows
        }
        for row in pending_rows:
            row.resolution = "accepted"
            row.status = "resolved"
        # Accept may be called without a preceding recheck. Preserve an exact
        # audit row for any newly observed change not represented by the old
        # blocked set.
        for change in review.changes:
            key = (
                self._table_key(
                    change.table.source_schema,
                    change.table.source_table,
                    change.table.sink_table,
                ),
                change.change_type,
                change.column_name,
                change.from_type or "",
                change.to_type or "",
            )
            if key in pending_keys:
                continue
            self.db.add(
                BatchSchemaDrift(
                    pipeline_id=pipe.id,
                    source_schema=change.table.source_schema,
                    source_table=change.table.source_table,
                    sink_table=change.table.sink_table,
                    change_type=change.change_type,
                    column_name=change.column_name,
                    from_type=change.from_type,
                    to_type=change.to_type,
                    severity=change.severity,
                    resolution="accepted",
                    status="resolved",
                    message=change.message,
                )
            )
        pipe.status = "active"
        if self.audit:
            try:
                await self.audit.log(
                    CreateAuditLog(
                        event_type="BATCH_DRIFT_ACCEPTED",
                        user_id=user_id,
                        resource_type="pipeline",
                        resource_id=str(pipe.id),
                        resource_name=pipe.name,
                        action="resolve",
                        status="success",
                        severity="warning",
                        message=(
                            f"Accepted {len(review.changes)} source schema changes"
                        ),
                        metadata={
                            "fingerprint": review.fingerprint,
                            "versioned_targets": review.versioned_targets,
                        },
                    )
                )
            except Exception as exc:  # audit must not invalidate resolution
                logger.warning("batch_drift_accept_audit_failed", error=str(exc))

        review.has_pending = False
        review.can_accept = False
        review.message = (
            "Đã chấp nhận schema mới. Pipeline được kích hoạt; dữ liệu và các "
            "cột lịch sử ở bảng đích không bị xóa."
        )
        return review

    async def _fetch_current_columns(
        self,
        conn: Connection,
        source_schema: Optional[str],
        source_table: str,
    ) -> list[dict[str, Any]]:
        """Wrap shared introspection — tolerate exceptions để trigger
        không bị chết khi source unreachable. Caller sẽ log + skip drift.
        """
        # _fetch_source_columns yêu cầu schema non-empty. Fallback theo db_type:
        #   MySQL  → schema = database.
        #   Oracle → owner = username (schema = chính user; KHÔNG có 'public').
        #   PG/khác→ 'public' default.
        if source_schema:
            schema = source_schema
        elif conn.db_type == "mysql":
            schema = conn.database_name
        elif conn.db_type == "oracle":
            schema = conn.username
        else:
            schema = "public"
        return await _fetch_source_columns(conn, schema, source_table)

    async def _fetch_oracle_columns_bulk(
        self,
        conn: Connection,
        tables: list[PipelineTable],
        *,
        include_partition_keys: bool,
    ) -> list[tuple[list[dict[str, Any]] | None, Exception | None]]:
        """Refresh detailed metadata for only token-changed Oracle tables.

        This is deliberately the cold path.  It uses one bounded source
        session and runs dictionary queries sequentially; the previous
        implementation opened two sessions concurrently and then fanned out
        into N per-table probes on error, which amplified load precisely when
        the Oracle dictionary was already slow.
        """
        from app.core.security import decrypt_password
        from app.services.catalog_crawler import _ora_type

        pairs = [
            ((t.source_schema or conn.username or "").upper(), t.source_table.upper())
            for t in tables
        ]

        def _connect(call_timeout_ms: int):
            import oracledb

            from app.core.oracle_client import ensure_thick_mode

            ensure_thick_mode()
            db = oracledb.connect(
                user=conn.username,
                password=decrypt_password(conn.encrypted_password, conn.password_iv),
                dsn=f"{conn.host}:{conn.port}/{conn.database_name}",
                tcp_connect_timeout=10,
            )
            db.call_timeout = max(1000, int(call_timeout_ms))
            try:
                db.client_identifier = "dataplatform-batch-schema-guard"
                db.module = "batch-trigger"
                db.action = "refresh-selected-table-metadata"
            except Exception:  # noqa: BLE001 - tracing is best effort
                pass
            return db

        def _chunks():
            for owner in sorted({owner for owner, _ in pairs}):
                table_names = sorted({tb for own, tb in pairs if own == owner})
                for start in range(0, len(table_names), 900):
                    chunk = table_names[start : start + 900]
                    binds: dict[str, Any] = {"owner": owner}
                    placeholders: list[str] = []
                    for idx, table_name in enumerate(chunk):
                        key = f"table_{idx}"
                        binds[key] = table_name
                        placeholders.append(f":{key}")
                    yield owner, binds, ", ".join(placeholders)

        def _fetch_all() -> dict[tuple[str, str], list[dict[str, Any]]]:
            db = _connect(settings.BATCH_ORACLE_SCHEMA_REFRESH_TIMEOUT_MS)
            try:
                cur = db.cursor()
                by_table: dict[tuple[str, str], list[dict[str, Any]]] = {}
                for owner, binds, in_clause in _chunks():
                    cur.execute(
                        f"""
                        SELECT table_name, column_name, data_type, data_length,
                               data_precision, data_scale, nullable
                        FROM all_tab_columns
                        WHERE owner=:owner AND table_name IN ({in_clause})
                        ORDER BY table_name, column_id
                        """,
                        binds,
                    )
                    for (
                        table_name,
                        name,
                        data_type,
                        data_length,
                        data_precision,
                        data_scale,
                        nullable,
                    ) in cur.fetchall():
                        by_table.setdefault((owner, str(table_name)), []).append(
                            {
                                "name": str(name),
                                "data_type": str(data_type),
                                # Rich catalog type is persisted separately;
                                # drift keeps the historical compact base type.
                                "catalog_data_type": _ora_type(
                                    data_type,
                                    data_length,
                                    data_precision,
                                    data_scale,
                                ),
                                "is_nullable": nullable == "Y",
                                "is_partition_key": False,
                            }
                        )
                if include_partition_keys:
                    keys: set[tuple[str, str, str]] = set()
                    for owner, binds, in_clause in _chunks():
                        cur.execute(
                            f"""
                            SELECT name, column_name
                            FROM all_part_key_columns
                            WHERE owner=:owner AND object_type='TABLE'
                              AND name IN ({in_clause})
                            """,
                            binds,
                        )
                        keys.update(
                            (owner, str(table_name), str(column_name))
                            for table_name, column_name in cur.fetchall()
                        )
                    for (owner, table_name), columns in by_table.items():
                        for column in columns:
                            column["is_partition_key"] = (
                                owner,
                                table_name,
                                str(column["name"]),
                            ) in keys
                cur.close()
                return by_table
            finally:
                db.close()

        try:
            result = await asyncio.to_thread(_fetch_all)
        except Exception as exc:  # noqa: BLE001 - fail closed by caller
            failure: Exception = exc
        else:
            return [(result.get(pair, []), None) for pair in pairs]
        if batch_drift_jdbc.needs_jdbc(failure):
            try:
                result = await batch_drift_jdbc.fetch_columns(
                    conn,
                    pairs,
                    include_partition_keys=include_partition_keys,
                    timeout_ms=settings.BATCH_ORACLE_SCHEMA_REFRESH_TIMEOUT_MS,
                )
                return [(result.get(pair, []), None) for pair in pairs]
            except Exception as exc:  # noqa: BLE001 - fail closed by caller
                failure = exc
        logger.warning(
            "batch_drift_oracle_bulk_failed",
            connection_id=str(conn.id),
            error=str(failure),
        )
        return [(None, failure) for _ in tables]

    @staticmethod
    def _oracle_pair(conn: Connection, table: PipelineTable) -> tuple[str, str]:
        return (
            (table.source_schema or conn.username or "").upper(),
            table.source_table.upper(),
        )

    @staticmethod
    def _oracle_token_time(value: datetime | None) -> datetime | None:
        """Normalize Oracle-naive and PostgreSQL-aware DDL times for equality."""
        if value is None:
            return None
        if value.tzinfo is not None:
            return value.astimezone(timezone.utc).replace(tzinfo=None)
        return value

    async def _load_oracle_cache(
        self, conn: Connection, tables: list[PipelineTable]
    ) -> dict[tuple[str, str], SourceTableCache]:
        pairs = [self._oracle_pair(conn, table) for table in tables]
        if not pairs:
            return {}
        rows = (
            await self.db.execute(
                select(SourceTableCache).where(
                    SourceTableCache.connection_id == conn.id,
                    tuple_(
                        SourceTableCache.schema_name,
                        SourceTableCache.table_name,
                    ).in_(pairs),
                )
            )
        ).scalars().all()
        return {
            (row.schema_name.upper(), row.table_name.upper()): row for row in rows
        }

    async def _fetch_oracle_ddl_tokens(
        self, conn: Connection, tables: list[PipelineTable]
    ) -> dict[tuple[str, str], OracleObjectToken]:
        """Read exact selected objects from ALL_OBJECTS with a hard timeout."""
        from app.core.security import decrypt_password

        pairs = [self._oracle_pair(conn, table) for table in tables]

        def _fetch() -> dict[tuple[str, str], OracleObjectToken]:
            import oracledb

            from app.core.oracle_client import ensure_thick_mode

            ensure_thick_mode()
            db = oracledb.connect(
                user=conn.username,
                password=decrypt_password(
                    conn.encrypted_password, conn.password_iv
                ),
                dsn=f"{conn.host}:{conn.port}/{conn.database_name}",
                tcp_connect_timeout=10,
            )
            db.call_timeout = max(
                1000, int(settings.BATCH_ORACLE_DDL_TOKEN_TIMEOUT_MS)
            )
            try:
                try:
                    db.client_identifier = "dataplatform-batch-schema-guard"
                    db.module = "batch-trigger"
                    db.action = "check-selected-object-token"
                except Exception:  # noqa: BLE001
                    pass
                cur = db.cursor()
                result: dict[tuple[str, str], OracleObjectToken] = {}
                try:
                    for owner in sorted({owner for owner, _ in pairs}):
                        names = sorted({name for own, name in pairs if own == owner})
                        for start in range(0, len(names), 900):
                            chunk = names[start : start + 900]
                            binds: dict[str, Any] = {"owner": owner}
                            placeholders: list[str] = []
                            for idx, name in enumerate(chunk):
                                key = f"table_{idx}"
                                binds[key] = name
                                placeholders.append(f":{key}")
                            # Batch JDBC can read both physical tables and
                            # Oracle views.  Restricting this guard to TABLE
                            # made a valid, selectable VIEW look missing and
                            # blocked the run before the safe pre-truncate
                            # boundary.  ALL_TAB_COLUMNS below already
                            # exposes columns for both object types, so the
                            # same OBJECT_ID/DDL/status token contract applies.
                            cur.execute(
                                "SELECT object_name, object_id, last_ddl_time, status, "
                                "object_type FROM all_objects "
                                "WHERE owner=:owner "
                                "AND object_type IN ('TABLE', 'VIEW') "
                                f"AND object_name IN ({', '.join(placeholders)})",
                                binds,
                            )
                            for name, object_id, ddl_at, status, obj_type in cur.fetchall():
                                result[(owner, str(name))] = OracleObjectToken(
                                    object_id=int(object_id),
                                    last_ddl_at=ddl_at,
                                    status=str(status or "").upper(),
                                    object_type=str(obj_type or "TABLE").upper(),
                                )
                    for pair, token in list(result.items()):
                        if token.status == "VALID":
                            continue
                        result[pair] = replace(
                            token, probe_error=_probe_oracle_object(db, cur, *pair)
                        )
                finally:
                    cur.close()
                return result
            finally:
                db.close()

        try:
            return await asyncio.to_thread(_fetch)
        except Exception as exc:  # noqa: BLE001 - correctness gate
            failure: Exception = exc
        if batch_drift_jdbc.needs_jdbc(failure):
            # Instant Client cannot open this server (billing 11.2.0.4 answers
            # ORA-28547) while SeaTunnel reads it fine over JDBC: ask the same
            # dictionary questions that way instead of refusing every run.
            try:
                return await batch_drift_jdbc.fetch_object_tokens(
                    conn,
                    pairs,
                    timeout_ms=settings.BATCH_ORACLE_DDL_TOKEN_TIMEOUT_MS,
                    probe_timeout_ms=settings.BATCH_ORACLE_OBJECT_PROBE_TIMEOUT_MS,
                )
            except Exception as exc:  # noqa: BLE001 - correctness gate
                failure = exc
        logger.warning(
            "batch_drift_oracle_token_failed",
            connection_id=str(conn.id),
            tables=len(tables),
            error=str(failure),
        )
        error_cls = (
            SourceDictionarySlow if _is_oracle_timeout(failure) else ValidationException
        )
        raise error_cls(
            "Không xác nhận được schema Oracle trong thời gian an toàn; "
            "pipeline chưa chạy và bảng đích chưa bị động tới. "
            "Hãy thử lại khi DB nguồn bớt tải.",
            detail={"source": "oracle", "cause": str(failure)[:300]},
        ) from failure

    @staticmethod
    def _snapshot_matches_cache(table: PipelineTable, cache: SourceTableCache) -> bool:
        """Whether the snapshot still describes the columns the cache holds.

        The nightly crawl refreshes the cache — its columns and the DDL token —
        without touching the snapshot, so a token matching the cache proved
        nothing on its own: a DDL made before the crawl never became a drift
        (CSDH TBL_HT003_DETAIL ID_TTS NUMBER → NVARCHAR2 at 18:35 02/11, crawled
        06:01, the 07:00 run saw no change).
        """
        cached = {str(c.get("name")): c for c in cache.columns or []}
        snapshot = {str(c.get("name")): c for c in table.source_schema_snapshot or []}
        if cached.keys() != snapshot.keys():
            return False
        for name, snap in snapshot.items():
            current = cached[name]
            if _canonical_type("oracle", snap.get("data_type")) != _canonical_type(
                "oracle", current.get("data_type")
            ):
                return False
            if "nullable" in current and bool(snap.get("is_nullable")) != bool(
                current.get("nullable")
            ):
                return False
        return True

    @staticmethod
    def _snapshot_with_cached_layout(
        table: PipelineTable, cache: SourceTableCache
    ) -> list[dict[str, Any]]:
        cached_by_name = {
            str(column.get("name")): column for column in (cache.columns or [])
        }
        current: list[dict[str, Any]] = []
        for source in table.source_schema_snapshot or []:
            column = dict(source)
            layout = cached_by_name.get(str(column.get("name")), {})
            for flag in ("is_primary_key", "is_indexed", "is_partition_key"):
                if layout.get(flag):
                    column[flag] = True
            current.append(column)
        return current

    async def _prepare_oracle_fetch(
        self,
        pipe: Pipeline,
        conn: Connection,
        tables: list[PipelineTable],
    ) -> tuple[
        list[tuple[list[dict[str, Any]] | None, Exception | None]],
        dict[tuple[str, str], SourceTableCache],
        dict[tuple[str, str], OracleObjectToken],
        set[UUID],
    ]:
        """Return cached hot-path metadata and cold-refresh only mismatches."""
        cache_by_pair = await self._load_oracle_cache(conn, tables)
        tokens = await self._fetch_oracle_ddl_tokens(conn, tables)
        include_partition_keys = max(1, int(pipe.parallelism or 1)) > 1

        missing = [
            f"{owner}.{name}"
            for owner, name in (self._oracle_pair(conn, table) for table in tables)
            if (owner, name) not in tokens
        ]
        unreadable = [
            f"{owner}.{name} ({tokens[(owner, name)].status}): "
            f"{tokens[(owner, name)].probe_error}"
            for owner, name in (self._oracle_pair(conn, table) for table in tables)
            if (owner, name) in tokens and tokens[(owner, name)].probe_error
        ]
        if missing or unreadable:
            # The run keeps only the message, not `detail`: without the object
            # names here the operator sees "a view is invalid" and cannot tell
            # the DBA which one (24/09: every BSS views run said only that).
            named = [f"không thấy {name}" for name in missing] + [
                " ".join(item.split())[:150] for item in unreadable
            ]
            shown = "; ".join(named[:5])
            if len(named) > 5:
                shown += f"; và {len(named) - 5} đối tượng khác"
            objects: dict[tuple[str, str], str] = {}
            for table in tables:
                pair = self._oracle_pair(conn, table)
                token = tokens.get(pair)
                if token is None:
                    objects[pair] = f"Oracle không thấy {pair[0]}.{pair[1]}"
                elif token.probe_error:
                    objects[pair] = (
                        f"Oracle không đọc được {pair[0]}.{pair[1]} ({token.status}): "
                        + " ".join(token.probe_error.split())[:300]
                    )
            raise SourceObjectsUnreadable(
                "Oracle không xác nhận được bảng/view nguồn hợp lệ; pipeline chưa "
                f"chạy và bảng đích chưa bị động tới. {shown}",
                objects,
                detail={"missing": missing, "unreadable": unreadable},
            )

        fetched_by_id: dict[
            UUID, tuple[list[dict[str, Any]] | None, Exception | None]
        ] = {}
        cold_tables: list[PipelineTable] = []
        for table in tables:
            pair = self._oracle_pair(conn, table)
            token = tokens[pair]
            cache = cache_by_pair.get(pair)
            token_matches = bool(
                cache
                and cache.source_object_id == token.object_id
                and self._oracle_token_time(cache.last_ddl_at)
                == self._oracle_token_time(token.last_ddl_at)
                and (cache.source_object_status or "").upper() == token.status
            )
            layout_ready = bool(
                not include_partition_keys
                or (cache and cache.oracle_partition_metadata_loaded)
            )
            if (
                token_matches
                and layout_ready
                and cache
                and cache.columns
                and table.source_schema_snapshot
                and self._snapshot_matches_cache(table, cache)
            ):
                fetched_by_id[table.id] = (
                    self._snapshot_with_cached_layout(table, cache),
                    None,
                )
            else:
                cold_tables.append(table)

        cold_ids = {table.id for table in cold_tables}
        if cold_tables:
            cold_results = await self._fetch_oracle_columns_bulk(
                conn,
                cold_tables,
                include_partition_keys=include_partition_keys,
            )
            for table, item in zip(cold_tables, cold_results):
                columns, error = item
                if error is not None:
                    raise ValidationException(
                        "Không đọc được metadata chi tiết Oracle sau khi phát "
                        "hiện schema mới/đổi; pipeline chưa chạy và bảng đích "
                        "chưa bị TRUNCATE.",
                        detail={
                            "table": ".".join(self._oracle_pair(conn, table)),
                            "cause": str(error)[:300],
                        },
                    ) from error
                if not columns:
                    raise ValidationException(
                        "Oracle trả về schema cột rỗng cho bảng nguồn; dừng an "
                        "toàn trước TRUNCATE.",
                        detail={"table": ".".join(self._oracle_pair(conn, table))},
                    )
                fetched_by_id[table.id] = (columns, None)

        logger.info(
            "batch_drift_oracle_guard",
            pipeline_id=str(pipe.id),
            tables=len(tables),
            cache_hits=len(tables) - len(cold_tables),
            detailed_refreshes=len(cold_tables),
            partition_metadata=include_partition_keys,
        )
        return (
            [fetched_by_id[table.id] for table in tables],
            cache_by_pair,
            tokens,
            cold_ids,
        )

    async def _persist_oracle_guard_cache(
        self,
        conn: Connection,
        table: PipelineTable,
        raw_columns: list[dict[str, Any]],
        cache: SourceTableCache | None,
        token: OracleObjectToken,
        *,
        partition_metadata_loaded: bool,
    ) -> None:
        """Persist rich cold-path columns and the exact token atomically."""
        from app.services.catalog_schema_diff import compute_fingerprint

        old_by_name = {
            str(column.get("name")): column for column in (cache.columns if cache else [])
        }
        columns: list[dict[str, Any]] = []
        for raw in raw_columns:
            name = str(raw.get("name"))
            previous = dict(old_by_name.get(name, {}))
            cached_ddl = cache.last_ddl_at if cache else None
            if cached_ddl != token.last_ddl_at:
                previous.update(index_health="unknown", index_checked_at=None)
            if raw.get("catalog_data_type") and raw["catalog_data_type"] != previous.get("data_type"):
                for stale in ("num_distinct", "num_nulls", "low_value", "high_value"):
                    previous.pop(stale, None)
            columns.append(
                {
                    **previous,
                    "name": name,
                    "data_type": raw.get("catalog_data_type")
                    or previous.get("data_type")
                    or raw.get("data_type"),
                    "nullable": bool(raw.get("is_nullable")),
                    "is_primary_key": bool(previous.get("is_primary_key")),
                    "is_indexed": bool(previous.get("is_indexed")),
                    "is_partition_key": bool(raw.get("is_partition_key")),
                }
            )
        pair = self._oracle_pair(conn, table)
        ddl_at = token.last_ddl_at
        if ddl_at.tzinfo is None:
            ddl_at = ddl_at.replace(tzinfo=timezone.utc)
        layout_loaded = bool(
            partition_metadata_loaded
            or (cache and cache.oracle_partition_metadata_loaded)
        )
        stmt = pg_insert(SourceTableCache).values(
            connection_id=conn.id,
            schema_name=pair[0],
            table_name=pair[1],
            columns=columns,
            schema_fingerprint=compute_fingerprint(columns),
            last_ddl_at=ddl_at,
            source_object_id=token.object_id,
            source_object_status=token.status,
            object_type=token.object_type,
            oracle_partition_metadata_loaded=layout_loaded,
        )
        stmt = stmt.on_conflict_do_update(
            constraint="uq_source_table_cache",
            set_={
                "columns": stmt.excluded.columns,
                "schema_fingerprint": stmt.excluded.schema_fingerprint,
                "last_ddl_at": stmt.excluded.last_ddl_at,
                "source_object_id": stmt.excluded.source_object_id,
                "source_object_status": stmt.excluded.source_object_status,
                "object_type": stmt.excluded.object_type,
                "oracle_partition_metadata_loaded": (
                    stmt.excluded.oracle_partition_metadata_loaded
                ),
            },
        )
        await self.db.execute(stmt)

    async def detect_for_pipeline(
        self,
        pipe: Pipeline,
        source_conn: Connection,
        tables: list[PipelineTable],
        *,
        run_id: Optional[UUID] = None,
        user_id: Optional[UUID] = None,
    ) -> DriftReport:
        """Snapshot/diff/decision cho mỗi table trong pipeline.

        Side effect (db write):
          - INSERT BatchSchemaDrift cho mỗi ColumnChange (audit lịch sử).
          - UPDATE pipeline_tables.sink_version (nếu policy=version + breaking).
          - UPDATE pipeline_tables.source_schema_snapshot (sau khi xử xong;
            nếu pause+block → KHÔNG cập nhật để retry vẫn thấy drift).
          - INSERT audit_logs (BATCH_DRIFT_*).
        """
        auto_update, on_break = _read_schema_policy(pipe)
        report = DriftReport()

        # Non-Oracle metadata calls remain independent. Oracle uses an exact
        # DDL-token guard first and opens at most one detailed metadata session.
        async def _fetch_one(t: PipelineTable):
            try:
                return await self._fetch_current_columns(
                    source_conn, t.source_schema, t.source_table
                ), None
            except Exception as e:  # noqa: BLE001 — fail-open contract below
                return None, e

        oracle_cache: dict[tuple[str, str], SourceTableCache] = {}
        oracle_tokens: dict[tuple[str, str], OracleObjectToken] = {}
        oracle_cold_ids: set[UUID] = set()
        if source_conn.db_type == "oracle" and tables:
            (
                fetched,
                oracle_cache,
                oracle_tokens,
                oracle_cold_ids,
            ) = await self._prepare_oracle_fetch(
                pipe, source_conn, tables
            )
        else:
            fetched = await asyncio.gather(*(_fetch_one(t) for t in tables))

        # A change still waiting for review is recorded once, not on every run
        # that skips its table again.
        pending_keys = {
            self._drift_key(row.source_schema, row.source_table, row.sink_table,
                            row.change_type, row.column_name, row.from_type, row.to_type)
            for row in await self._pending_rows(pipe.id)
        }
        new_blocked: list[DriftDecision] = []
        oracle_raw_columns: dict[UUID, list[dict[str, Any]]] = {}
        for t, (current, fetch_error) in zip(tables, fetched):
            if fetch_error is not None:
                # Không có quyền hoặc source down → log + skip drift cho
                # bảng này. Pipeline vẫn chạy với HOCON cũ; user thấy lỗi
                # thực ở Dagster nếu source thật sự không reachable.
                logger.warning(
                    "batch_drift_fetch_failed",
                    pipeline_id=str(pipe.id),
                    source_table=t.source_table,
                    error=str(fetch_error),
                )
                continue
            raw_current = current or []
            if t.id in oracle_cold_ids:
                oracle_raw_columns[t.id] = raw_current
            # Internal rich type belongs to source_table_cache, not the drift
            # snapshot contract (which historically stores Oracle base types).
            current = [
                {key: value for key, value in column.items()
                 if key != "catalog_data_type"}
                for column in raw_current
            ]
            report.current_columns[t.id] = current

            snapshot = t.source_schema_snapshot
            if not snapshot:
                # First-time → chỉ capture, không drift.
                t.source_schema_snapshot = current
                report.fresh_snapshots[t.id] = current
                logger.info(
                    "batch_drift_first_snapshot",
                    pipeline_id=str(pipe.id),
                    source_table=t.source_table,
                    cols=len(current),
                )
                continue

            changes = diff_columns(
                source_conn.db_type, snapshot, current, t
            )
            if not changes:
                continue

            # Áp policy + persist drift rows.
            for change in changes:
                resolution = self._apply_policy(
                    change=change,
                    auto_update=auto_update,
                    on_break=on_break,
                    full_load=(t.sync_mode or pipe.sync_mode) == "full_load",
                    report=report,
                )
                decision = DriftDecision(change=change, resolution=resolution)
                report.decisions.append(decision)
                if resolution == "blocked":
                    key = self._drift_key(
                        change.table.source_schema, change.table.source_table,
                        change.table.sink_table, change.change_type,
                        change.column_name, change.from_type, change.to_type,
                    )
                    if key in pending_keys:
                        continue
                    pending_keys.add(key)
                    new_blocked.append(decision)
                # Audit row (1 row per change).
                self.db.add(
                    BatchSchemaDrift(
                        pipeline_id=pipe.id,
                        pipeline_run_id=run_id,
                        source_schema=change.table.source_schema,
                        source_table=change.table.source_table,
                        sink_table=change.table.sink_table,
                        change_type=change.change_type,
                        column_name=change.column_name,
                        from_type=change.from_type,
                        to_type=change.to_type,
                        severity=change.severity,
                        resolution=resolution,
                        status="detected",
                        message=change.message,
                    )
                )

            # Cập nhật snapshot sau khi xử xong — chỉ khi không bị block.
            # Nếu pause + có breaking → giữ snapshot cũ; user retry sẽ
            # thấy drift cho tới khi họ chấp nhận đổi policy.
            table_has_block = any(
                d.change.table.id == t.id and d.resolution == "blocked"
                for d in report.decisions
            )
            if not table_has_block:
                # Explicit column mappings are a projection. Without adding
                # identity mappings here, an "auto-applied" source column
                # would be present in the snapshot but silently excluded from
                # codegen and the sink preflight.
                auto_added = [
                    d.change.column_name
                    for d in report.decisions
                    if d.change.table.id == t.id
                    and d.change.change_type == "add_column"
                    and d.resolution == "auto_applied"
                ]
                if t.field_mappings and auto_added:
                    updated_mappings = list(t.field_mappings)
                    mapped = {
                        str(mapping.get("source") or "").casefold()
                        for mapping in updated_mappings
                    }
                    for name in auto_added:
                        if name.casefold() in mapped:
                            continue
                        updated_mappings.append(
                            {
                                "source": name,
                                "sink": name,
                                "transform": "NONE",
                                "transform_config": None,
                            }
                        )
                        mapped.add(name.casefold())
                    t.field_mappings = updated_mappings
                t.source_schema_snapshot = current
                report.fresh_snapshots[t.id] = current

        # Cache a cold refresh only after policy resolution.  A blocked schema
        # change deliberately leaves the old token in place so every retry
        # re-validates and cannot silently accept a breaking change.
        if source_conn.db_type == "oracle" and oracle_cold_ids:
            blocked_ids = {
                decision.change.table.id
                for decision in report.decisions
                if decision.resolution == "blocked"
            }
            partition_loaded = max(1, int(pipe.parallelism or 1)) > 1
            for table in tables:
                if table.id not in oracle_cold_ids or table.id in blocked_ids:
                    continue
                pair = self._oracle_pair(source_conn, table)
                await self._persist_oracle_guard_cache(
                    source_conn,
                    table,
                    oracle_raw_columns[table.id],
                    oracle_cache.get(pair),
                    oracle_tokens[pair],
                    partition_metadata_loaded=partition_loaded,
                )

        # A blocked table keeps its previous snapshot, so the same change stays
        # visible on the next run, and only that table waits: the run skips it
        # with this reason and loads the others (one table's source change
        # used to pause the whole pipeline).
        for t in tables:
            messages = [
                d.change.message
                for d in report.decisions
                if d.resolution == "blocked" and d.change.table.id == t.id
            ]
            if messages:
                report.blocked_tables[t.id] = (
                    "Chờ duyệt thay đổi schema nguồn: " + "; ".join(messages[:5])
                    + (f" (+{len(messages) - 5})" if len(messages) > 5 else "")
                    + " Mở pipeline → Xử lý thay đổi schema; bảng đích chưa bị động tới."
                )
        if report.blocked_tables:
            report.has_breaking_blocked = True
            report.pause_message = (
                "Mọi bảng của lần chạy này đang chờ duyệt thay đổi schema nguồn; "
                "chưa tạo lần chạy mới. Chi tiết: "
                + "; ".join(
                    d.change.message for d in report.decisions if d.resolution == "blocked"
                )
            )

        # Audit events (1 BATCH_DRIFT_DETECTED summary + per-resolution).
        await self._emit_audit(pipe, report, run_id=run_id, user_id=user_id)
        if new_blocked:
            await self._emit_blocked_notification(pipe, new_blocked)
        await self._emit_columns_added_notification(pipe, report)

        return report

    @classmethod
    def _drift_key(
        cls, source_schema: Optional[str], source_table: str, sink_table: str,
        change_type: str, column_name: Optional[str], from_type: Optional[str],
        to_type: Optional[str],
    ) -> tuple:
        return (
            cls._table_key(source_schema, source_table, sink_table),
            change_type, column_name or "", from_type or "", to_type or "",
        )

    def _apply_policy(
        self,
        *,
        change: ColumnChange,
        auto_update: bool,
        on_break: str,
        full_load: bool,
        report: DriftReport,
    ) -> str:
        """Quyết định resolution cho 1 ColumnChange. Trả về 1 trong:
        'warn' | 'auto_applied' | 'blocked' | 'version_bumped'.

        Side effect: nếu on_break=version + breaking → bump
        change.table.sink_version (in-place) + ghi report.bumped_tables.
        """
        if change.severity == "additive":
            return "auto_applied" if auto_update else "blocked"
        # breaking
        if on_break == "version" and full_load:
            t = change.table
            # Tăng version 1 lần per table — nhiều breaking change cùng
            # table chỉ bump 1.
            if t.id not in report.bumped_tables:
                t.sink_version = (t.sink_version or 1) + 1
                report.bumped_tables[t.id] = t.sink_version
            return "version_bumped"
        if full_load and auto_update:
            # A full load rewrites its target from the source on every run,
            # and its preflight makes the target hold what is read (a rebuilt
            # candidate, or `source_columns._align_lake_targets` on the lake):
            # there is no history to protect by waiting.
            return "auto_applied"
        return "blocked"

    async def _emit_blocked_notification(
        self,
        pipe: Pipeline,
        blocked: list[DriftDecision],
    ) -> None:
        """Notify the changes newly held for review; never mask the block."""
        try:
            from app.modules.notifications.emit import emit_event
            from app.modules.notifications.schemas import NotificationEvent

            tables = sorted({item.change.table.source_table for item in blocked})
            sample = "; ".join(
                f"{item.change.table.source_table}.{item.change.column_name}: "
                f"{item.change.change_type}"
                for item in blocked[:5]
            )
            await emit_event(
                self.db,
                NotificationEvent(
                    event_type="SCHEMA_CHANGE",
                    severity="warning",
                    resource_type="pipeline",
                    resource_id=str(pipe.id),
                    resource_name=pipe.name,
                    owner_user_id=pipe.created_by,
                    title=(
                        f"Pipeline '{pipe.name}': {', '.join(tables[:3])}"
                        + (f" (+{len(tables) - 3})" if len(tables) > 3 else "")
                        + " chờ duyệt thay đổi schema nguồn"
                    ),
                    body=(
                        f"Phát hiện {len(blocked)} thay đổi cần xác nhận: {sample}. "
                        "Các bảng này được bỏ qua tới khi duyệt; các bảng khác vẫn chạy."
                    ),
                    action_url=f"/pipelines/{pipe.id}",
                    event_metadata={
                        "kind": "batch_schema_drift_blocked",
                        "count": len(blocked),
                    },
                ),
            )
        except Exception as exc:  # notification must never weaken fail-closed
            logger.warning(
                "batch_drift_notification_failed",
                pipeline_id=str(pipe.id),
                error=str(exc),
            )

    async def _emit_columns_added_notification(
        self,
        pipe: Pipeline,
        report: DriftReport,
    ) -> None:
        """Tell the owner which changes were applied on their own.

        Only for tables not held back: a blocked table keeps its snapshot, so
        the next run would announce the same columns twice. Incremental tables
        get the backfill hint — rows loaded before this run hold NULL there.
        A full load's other changes are listed too: its target followed them.
        """
        applied = [
            decision.change
            for decision in report.decisions
            if decision.resolution == "auto_applied"
            and decision.change.table.id not in report.blocked_tables
        ]
        added = [change for change in applied if change.change_type == "add_column"]
        followed = [change for change in applied if change.severity == "breaking"]
        if not added and not followed:
            return
        try:
            from app.modules.notifications.emit import emit_event
            from app.modules.notifications.schemas import NotificationEvent

            columns = ", ".join(
                f"{change.table.source_table}.{change.column_name}"
                for change in added[:8]
            )
            if len(added) > 8:
                columns += f" (+{len(added) - 8})"
            changed = "; ".join(change.message for change in followed[:5])
            if len(followed) > 5:
                changed += f" (+{len(followed) - 5})"
            incremental = sorted(
                {
                    change.table.source_table
                    for change in added
                    if change.table.sync_mode == "incremental"
                }
            )
            body = (
                f"Đã tự thêm {len(added)} cột mới vào bảng đích: {columns}." if added else ""
            )
            if followed:
                body += (
                    (" " if body else "")
                    + f"Bảng nạp đầy đủ đã tự căn theo nguồn ({len(followed)} thay đổi): {changed}"
                )
            if incremental:
                body += (
                    " Bảng chỉ lấy dữ liệu mới ("
                    + ", ".join(incremental[:5])
                    + ") có cột mới từ lần chạy này; các dòng nạp trước đó để "
                    "trống. Cần dữ liệu cũ thì chạy Nạp lại dữ liệu."
                )
            await emit_event(
                self.db,
                NotificationEvent(
                    event_type="SCHEMA_CHANGE",
                    severity="info",
                    resource_type="pipeline",
                    resource_id=str(pipe.id),
                    resource_name=pipe.name,
                    owner_user_id=pipe.created_by,
                    title=(
                        f"Pipeline '{pipe.name}' đã tự thêm cột mới từ nguồn"
                        if not followed
                        else f"Pipeline '{pipe.name}' đã tự áp thay đổi schema nguồn"
                    ),
                    body=body,
                    action_url=(
                        f"/pipelines/{pipe.id}?tab=operations"
                        if incremental
                        else f"/pipelines/{pipe.id}"
                    ),
                    event_metadata={
                        "kind": "batch_schema_columns_added",
                        "count": len(added),
                        "followed": len(followed),
                        "incremental_tables": incremental,
                    },
                ),
            )
        except Exception as exc:  # a lost notice must never fail the run
            logger.warning(
                "batch_drift_added_notification_failed",
                pipeline_id=str(pipe.id),
                error=str(exc),
            )

    async def _emit_audit(
        self,
        pipe: Pipeline,
        report: DriftReport,
        *,
        run_id: Optional[UUID],
        user_id: Optional[UUID],
    ) -> None:
        if not self.audit or not report.has_changes:
            return
        counts = {"warn": 0, "auto_applied": 0, "blocked": 0, "version_bumped": 0}
        for d in report.decisions:
            counts[d.resolution] = counts.get(d.resolution, 0) + 1

        # Summary event.
        try:
            await self.audit.log(
                CreateAuditLog(
                    event_type="BATCH_DRIFT_DETECTED",
                    user_id=user_id,
                    resource_type="pipeline",
                    resource_id=str(pipe.id),
                    resource_name=pipe.name,
                    action="detect",
                    status="success",
                    severity="warning",
                    message=(
                        f"Drift detected for pipeline '{pipe.name}': "
                        f"warn={counts['warn']} auto={counts['auto_applied']} "
                        f"blocked={counts['blocked']} versioned={counts['version_bumped']}"
                    ),
                    metadata={
                        "run_id": str(run_id) if run_id else None,
                        "counts": counts,
                        "changes": [
                            {
                                "table": d.change.table.source_table,
                                "column": d.change.column_name,
                                "change_type": d.change.change_type,
                                "severity": d.change.severity,
                                "resolution": d.resolution,
                            }
                            for d in report.decisions[:50]
                        ],
                    },
                )
            )
        except Exception as e:  # audit never blocks pipeline
            logger.warning("batch_drift_audit_failed", error=str(e))

        # Per-resolution events (compact — 1 mỗi loại nếu có).
        async def _emit(event_type: str, severity: str, count: int) -> None:
            if not count:
                return
            try:
                await self.audit.log(
                    CreateAuditLog(
                        event_type=event_type,
                        user_id=user_id,
                        resource_type="pipeline",
                        resource_id=str(pipe.id),
                        resource_name=pipe.name,
                        action="resolve",
                        status="success",
                        severity=severity,
                        message=f"{event_type} count={count}",
                        metadata={"run_id": str(run_id) if run_id else None},
                    )
                )
            except Exception as e:
                logger.warning(
                    "batch_drift_audit_failed",
                    event_type=event_type,
                    error=str(e),
                )

        await _emit("BATCH_DRIFT_AUTO_APPLIED", "info", counts["auto_applied"])
        await _emit("BATCH_DRIFT_BLOCKED", "warning", counts["blocked"])
        await _emit(
            "BATCH_DRIFT_VERSION_BUMPED", "warning", counts["version_bumped"]
        )


def raise_if_blocked(report: DriftReport) -> None:
    """Tiện ích cho caller: nếu có blocked → raise ValidationException."""
    if report.has_breaking_blocked:
        raise ValidationException(report.pause_message)
