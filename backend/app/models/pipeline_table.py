"""PipelineTable + PipelineTableRun models — D-028 Phase 3.5.

Multi-table pipeline: 1 pipeline (group) → N tables (children).
- `pipeline_tables`: config từng bảng (source/sink/mapping/filter/watermark)
- `pipeline_table_runs`: kết quả per-table mỗi run (rows/bytes/duration)
  + snapshot source_table/sink_table tại thời điểm run (display vẫn đúng
  khi config thay đổi sau).
"""
import uuid
from datetime import datetime
from typing import Any, Optional

from sqlalchemy import (
    BigInteger,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.core.database import Base


class PipelineTable(Base):
    __tablename__ = "pipeline_tables"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    pipeline_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("pipelines.id", ondelete="CASCADE"),
        nullable=False,
    )
    source_schema: Mapped[Optional[str]] = mapped_column(String(255))
    source_table: Mapped[str] = mapped_column(String(255), nullable=False)
    sink_table: Mapped[str] = mapped_column(String(255), nullable=False)
    field_mappings: Mapped[list[dict[str, Any]]] = mapped_column(
        JSONB, nullable=False, default=list, server_default="[]"
    )
    where_filter: Mapped[Optional[str]] = mapped_column(Text)
    # Per-table JDBC split override.  Multi-table pipelines often mix cheap
    # views with one expensive view, so a pipeline-wide partition key/readers
    # setting either overloads the source or leaves the heavy view serialized.
    partition_column: Mapped[Optional[str]] = mapped_column(String(255))
    reader_parallelism: Mapped[Optional[int]] = mapped_column(Integer)
    # Number of queued range slices, independent from live JDBC readers.
    # Spark-style tuning uses many small slices consumed by a small executor
    # pool, preventing skew without opening one source session per slice.
    partition_splits: Mapped[Optional[int]] = mapped_column(Integer)
    # Optional operator-supplied bounds avoid an expensive MIN/MAX over a
    # complex view before SeaTunnel can create its readers. Stored as decimal
    # text to preserve values beyond JavaScript/SQL BIGINT precision.
    partition_lower_bound: Mapped[Optional[str]] = mapped_column(String(100))
    partition_upper_bound: Mapped[Optional[str]] = mapped_column(String(100))
    # Discrete partition-key domain for sources a range split cannot read.
    # Either a literal list (`1,2,5-67`) or a discovery `SELECT` run against
    # the source at trigger time. Codegen turns each bucket of values into its
    # own reader whose predicate sits INSIDE the source query, so the source
    # optimizer can push it down; range splitting cannot do that because
    # SeaTunnel wraps the query in `SELECT * FROM (...) WHERE col BETWEEN ?`.
    partition_values: Mapped[Optional[str]] = mapped_column(Text)
    # Read split policy (migration 121). NULL = automatic: the platform picks the
    # read method for the source type (Oracle: a physical segment that would hold
    # up the run, or a plain table read by one reader, is cut into ROWID ranges).
    # 'off' keeps the existing read.
    read_split_mode: Mapped[Optional[str]] = mapped_column(String(16))
    # `{partition value: seconds}` measured from the source. Readers are packed
    # by these instead of dealt round-robin: on a heavy view the per-value cost
    # spans 50x and does not track row count, so an equal-cost assumption puts
    # two expensive values on one reader and that reader sets the makespan.
    # NULL = not measured yet; the packer falls back to round-robin.
    partition_value_costs: Mapped[Optional[dict[str, Any]]] = mapped_column(
        JSONB, nullable=True
    )
    watermark_column: Mapped[Optional[str]] = mapped_column(String(255))
    # [2026-06-11] Mốc bắt đầu (initial watermark floor) — INTENT do user đặt,
    # TÁCH khỏi tiến độ (pipelines.last_sync_state). Lần chạy ĐẦU (chưa có run
    # watermark) + có giá trị này → WHERE `wm_col >= initial` (inclusive) thay
    # vì `1=1` full. Dùng để: chặn kéo full bảng khổng lồ (chỉ lấy từ mốc),
    # và chuyển full_load→incremental không nhân đôi (đặt = MAX hiện tại ở đích).
    # NULL = giữ hành vi cũ (full load lần đầu). Re-save KHÔNG reset tiến độ.
    watermark_initial: Mapped[Optional[str]] = mapped_column(String(255))
    # Cách diễn giải giá trị watermark do operator xác nhận trong wizard.
    # Dùng cho UI type-aware (date picker / numeric input / preset kỳ chạy),
    # không thay đổi checkpoint semantics ở runtime. NULL giữ tương thích với
    # pipeline cũ và cho phép UI suy luận lại từ metadata đã crawl.
    watermark_value_kind: Mapped[Optional[str]] = mapped_column(String(32))
    # [D-056 / 2026-05-14] Per-table sync_mode. Default 'full_load' để
    # pipeline cũ không vỡ. Codegen multi-table đọc field này, KHÔNG còn fall
    # back về pipelines.sync_mode nữa.
    sync_mode: Mapped[str] = mapped_column(
        String(20), nullable=False, default="full_load", server_default="full_load"
    )
    # [D-056 Phase 2 / 2026-05-14] Per-row DELETE handling.
    # 'none' (default) | 'soft' (propagate is_deleted/deleted_at flag) | 'hard'
    # (DELETE statement ở sink — CHƯA implement codegen, validator BE từ chối).
    delete_handling: Mapped[str] = mapped_column(
        String(20), nullable=False, default="none", server_default="none"
    )
    ordinal: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    # [2026-05-28 batch schema drift] Snapshot columns source mới nhất —
    # list[{name, data_type, is_nullable}]. Null = chưa từng snapshot
    # (run đầu sẽ capture, không so sánh). Service drift dùng để diff
    # mỗi lần trigger.
    source_schema_snapshot: Mapped[Optional[list[dict[str, Any]]]] = mapped_column(
        JSONB, nullable=True
    )
    # [2026-05-28 batch schema drift] Số lần bump sink_table khi
    # `on_breaking_change='version'` áp dụng. n=1 (default) → sink_table
    # giữ nguyên. n>1 → HOCON render `<sink_table>_v<n>`.
    sink_version: Mapped[int] = mapped_column(
        Integer, nullable=False, default=1, server_default="1"
    )
    # [086 / 2026-06-11 numeric fidelity] Derived decimal type per bare-NUMBER
    # column — {"columns": {COL: {"p", "s", "origin", ...}}, "checked_at"}.
    # NULL = chưa profile (trigger kế tự tính). Xem codegen/numeric_profile.py.
    numeric_profile: Mapped[Optional[dict[str, Any]]] = mapped_column(
        JSONB, nullable=True
    )
    # [118 / OpenSpec 011] One target fed by a set of source tables: the
    # province tables CCS_<X>.DANHBA_DDS_<MMYYYY>, or one table whose name
    # carries the month. NULL = an ordinary one-table source. See
    # app/services/source_set/config.py for the shape.
    # none_as_null: an ordinary table stores SQL NULL, not JSON null, so
    # `source_set IS NULL` in SQL means what Python's None means.
    source_set: Mapped[Optional[dict[str, Any]]] = mapped_column(
        JSONB(none_as_null=True), nullable=True
    )
    # What running the set taught: each period's loads and whether two loads
    # in a row came out identical (then it is final and is not read again).
    source_set_state: Mapped[Optional[dict[str, Any]]] = mapped_column(
        JSONB(none_as_null=True), nullable=True
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    # Table-level freshness. Pipeline status hides one sticky-broken table
    # inside eleven healthy ones; this is what the UI shows so the operator
    # sees which specific tables are stale and by how much.
    last_success_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    last_success_run_id: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True), nullable=True
    )
    # [123 / 2026-09-18] Whether the CDC target actually holds this table's
    # history, and from which source position. A stream into an empty target is
    # a legitimate configuration, but it is not a complete replica, and until
    # this column existed no surface could tell the two apart: the live DB60
    # pipeline reported `phase=stream` with `conditions: []` while every target
    # table was missing its entire pre-cutover baseline.
    #
    # States follow Google Datastream's per-object backfill job states, which
    # AWS DMS mirrors as its per-table load states:
    #   not_applicable — not a CDC table
    #   not_started    — changes-only; the target never received history
    #   pending        — history requested, not started yet
    #   active         — history loading now
    #   completed      — history loaded up to `backfill_source_position`
    #   failed         — history load failed; the target is short
    #   unsupported    — the table cannot be backfilled on this source
    #   target_changed — loaded into a different target than the one resolved
    #                    now, so the recorded completeness no longer applies
    backfill_state: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
        default="not_applicable",
        server_default="not_applicable",
    )
    backfill_state_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    backfill_source_position: Mapped[Optional[dict[str, Any]]] = mapped_column(
        JSONB, nullable=True
    )
    backfill_target_fingerprint: Mapped[Optional[str]] = mapped_column(
        String(32), nullable=True
    )
    # [125 / 2026-09-18] An operator accepting that this table is deliberately
    # changes-only. The state stays `not_started` and the per-table column
    # still says the target holds no history; the waiver only stops it
    # counting toward the pipeline-level `target_incomplete` condition, so a
    # permanent, known gap cannot drown out a new one.
    backfill_waived_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    backfill_waived_by: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True), nullable=True
    )
    backfill_waived_reason: Mapped[Optional[str]] = mapped_column(Text)


class PipelineTableRun(Base):
    __tablename__ = "pipeline_table_runs"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    run_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("pipeline_runs.id", ondelete="CASCADE"),
        nullable=False,
    )
    # SET NULL khi pipeline_tables bị replace/delete → run history vẫn còn.
    pipeline_table_id: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("pipeline_tables.id", ondelete="SET NULL"),
        nullable=True,
    )

    # Snapshot — không đổi khi pipeline_tables update sau.
    source_schema: Mapped[Optional[str]] = mapped_column(String(255))
    source_table: Mapped[str] = mapped_column(String(255), nullable=False)
    sink_table: Mapped[str] = mapped_column(String(255), nullable=False)
    ordinal: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )

    status: Mapped[str] = mapped_column(
        String(20), nullable=False, default="pending", server_default="pending"
    )
    rows_read: Mapped[int] = mapped_column(
        BigInteger, default=0, server_default="0"
    )
    rows_written: Mapped[int] = mapped_column(
        BigInteger, default=0, server_default="0"
    )
    rows_errored: Mapped[int] = mapped_column(
        BigInteger, default=0, server_default="0"
    )
    bytes_read: Mapped[Optional[int]] = mapped_column(BigInteger)
    bytes_written: Mapped[Optional[int]] = mapped_column(BigInteger)
    duration_seconds: Mapped[Optional[int]] = mapped_column(Integer)
    started_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    finished_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    error_message: Mapped[Optional[str]] = mapped_column(Text)
    # [Proposal 002 / mig 076] Which SeaTunnel job produced this row's output.
    # Post-mortem service uses it to fetch root-cause errorMsg from
    # `/job-info/{id}` when a table fails. NULL on legacy runs predating
    # mig 076 or on rows pre-created before the SeaTunnel submit returns.
    seatunnel_job_id: Mapped[Optional[str]] = mapped_column(String(100))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class BatchTableRefreshState(Base):
    """Operational availability of a physical SingleStore batch target.

    The key is the physical table name, not ``pipeline_table_id``: two
    pipelines targeting the same table must contend on the same lock before
    either one is allowed to TRUNCATE it.
    """

    __tablename__ = "batch_table_refresh_states"

    target_table: Mapped[str] = mapped_column(String(255), primary_key=True)
    state: Mapped[str] = mapped_column(
        String(20), nullable=False, default="ready", server_default="ready"
    )
    active_run_id: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("pipeline_runs.id", ondelete="SET NULL"),
        nullable=True,
    )
    last_ready_run_id: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("pipeline_runs.id", ondelete="SET NULL"),
        nullable=True,
    )
    state_changed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    maintenance_started_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True)
    )
    truncate_started_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True)
    )
    truncated_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True)
    )
    error_message: Mapped[Optional[str]] = mapped_column(Text)


class BatchPublishIntent(Base):
    """A batch publish in progress (Alembic 111).

    On the Iceberg lake: written before a run forks the staging branch of a
    serving table and closed when that branch is published (``main`` moved
    onto it) or dropped, so a run that dies in between leaves a record the
    healer (`orchestration.assets._iceberg_publish_heal.heal_intents`)
    settles from the catalog. See the migration for the column mapping.
    """

    __tablename__ = "batch_publish_intents"
    __table_args__ = (
        Index(
            "uq_batch_publish_intent_open",
            "database_name",
            "base_table",
            unique=True,
            postgresql_where=text("phase IN ('pending', 'base_moved', 'published')"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, server_default=func.gen_random_uuid()
    )
    pipeline_table_id: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("pipeline_tables.id", ondelete="CASCADE"),
        nullable=True,
    )
    run_id: Mapped[Optional[uuid.UUID]] = mapped_column(UUID(as_uuid=True))
    table_run_id: Mapped[Optional[uuid.UUID]] = mapped_column(UUID(as_uuid=True))
    database_name: Mapped[str] = mapped_column(String(128), nullable=False)
    base_table: Mapped[str] = mapped_column(String(128), nullable=False)
    candidate_table: Mapped[str] = mapped_column(String(128), nullable=False)
    backup_table: Mapped[str] = mapped_column(String(128), nullable=False)
    candidate_version: Mapped[int] = mapped_column(Integer, nullable=False)
    phase: Mapped[str] = mapped_column(
        String(16), nullable=False, default="pending", server_default="pending"
    )
    validated_rows: Mapped[Optional[int]] = mapped_column(BigInteger)
    detail: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, default=dict, server_default="{}"
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    resolved_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
