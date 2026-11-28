"""Pipeline model — M2 Ingestion.

Schema theo docs/02_DATABASE_SCHEMA.md mục pipelines.
sync_mode: full_load | incremental | cdc (CDC defer v2.0 — D-022)
status:    draft | active | inactive
"""
import uuid
from datetime import datetime
from typing import Any, Optional

from sqlalchemy import Boolean, DateTime, ForeignKey, Integer, String, Text, func, text
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.core.database import Base


class Pipeline(Base):
    __tablename__ = "pipelines"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    name: Mapped[str] = mapped_column(String(200), nullable=False, unique=True)
    description: Mapped[Optional[str]] = mapped_column(Text)

    # Source
    # [Module3 P0-1 2026-05-19] Explicit ON DELETE RESTRICT — service layer
    # raises ConflictException with VI-friendly message before this fires,
    # but DB-level RESTRICT is a backstop against bypass paths.
    source_connection_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("connections.id", ondelete="RESTRICT"),
        nullable=False,
    )
    source_schema: Mapped[Optional[str]] = mapped_column(String(255))
    # [D-033 Phase 3.6.1] Nullable khi source_selector.mode != 'explicit'
    # (pattern/schema_all không có "single source table" — expand tại trigger).
    source_table: Mapped[Optional[str]] = mapped_column(String(255))

    # Sink
    sink_database: Mapped[str] = mapped_column(
        String(255), nullable=False, default="raw", server_default="raw"
    )
    sink_schema: Mapped[str] = mapped_column(
        String(255), nullable=False, default="raw", server_default="raw"
    )
    sink_table: Mapped[Optional[str]] = mapped_column(String(255))

    # Sync
    sync_mode: Mapped[str] = mapped_column(
        String(20), nullable=False, default="full_load", server_default="full_load"
    )
    watermark_column: Mapped[Optional[str]] = mapped_column(String(255))

    # Field mapping + filter
    field_mappings: Mapped[list[dict[str, Any]]] = mapped_column(
        JSONB, nullable=False, default=list, server_default="[]"
    )
    where_filter: Mapped[Optional[str]] = mapped_column(Text)
    batch_size: Mapped[int] = mapped_column(
        Integer, nullable=False, default=10000, server_default="10000"
    )
    partition_column: Mapped[Optional[str]] = mapped_column(String(255))
    # [2026-09-02 source policy] Default 8. The hard connection/job cap is
    # settings.BATCH_SOURCE_MAX_READER_BUDGET (10 in SS production).
    # (3.78B rows, DAY_KEY native partition key) showed parallelism=2 capped
    # throughput at ~11-16k rows/s while codegen's tier-based split allowed
    # 8 shards. New pipelines therefore default to eight readers; the
    # connection/job cap remains ten and existing rows are not silently raised.
    # See _PARALLELISM_TIERS in seatunnel_generator.py.
    parallelism: Mapped[int] = mapped_column(
        Integer, nullable=False, default=8, server_default="8"
    )
    error_handling: Mapped[str] = mapped_column(
        String(20), nullable=False, default="abort_job", server_default="abort_job"
    )

    # Schedule
    schedule_type: Mapped[str] = mapped_column(
        String(20), nullable=False, default="manual", server_default="manual"
    )
    cron_expression: Mapped[Optional[str]] = mapped_column(String(100))
    # [Mig 062 / 2026-05-22] Watermark for pipeline_scheduler sensor.
    # NULL = sensor never initialized this row (computes next fire WITHOUT
    # firing on first observation — avoids catchup blast). Sensor advances
    # this with optimistic CAS (UPDATE ... WHERE next_run_at=:expected) so
    # two parallel ticks can't double-fire the same cron tick. Banks
    # interpret cron in APP_TIMEZONE (VN) — sensor uses tz-aware croniter
    # base, value stored in PG as `timestamptz` (UTC instant).
    next_run_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    depends_on_pipeline_id: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True), ForeignKey("pipelines.id")
    )
    # [117 / 2026-09-03] At-most-once watermark for `schedule_type='event'`:
    # the upstream `pipeline_runs.id` this pipeline has already reacted to.
    # NULL = not initialized; the scheduler adopts the upstream's current
    # success without firing, so turning a chain on never replays an old run.
    # Advanced by the same optimistic CAS pattern as `next_run_at`.
    last_event_run_id: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True), nullable=True
    )
    retry_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    retry_interval_minutes: Mapped[int] = mapped_column(
        Integer, nullable=False, default=5, server_default="5"
    )

    # Generated artifacts
    dbt_model_name: Mapped[Optional[str]] = mapped_column(String(255))
    seatunnel_job_config: Mapped[Optional[str]] = mapped_column(Text)
    seatunnel_job_id: Mapped[Optional[str]] = mapped_column(String(100))
    # [CDC 2-tầng qua Kafka — mig 080 / 2026-06-04] Job B (Kafka→Iceberg) chỉ
    # populate khi cdc_config.via_kafka=True. NULL = pipeline 1-job (legacy
    # CDC trực tiếp hoặc batch).
    seatunnel_job_id_b: Mapped[Optional[str]] = mapped_column(String(100))
    seatunnel_job_config_b: Mapped[Optional[str]] = mapped_column(Text)

    # [FIX-3] Incremental sync state
    last_sync_state: Mapped[Optional[dict[str, Any]]] = mapped_column(
        JSONB, default=dict, server_default="{}"
    )

    # [D-038 Phase 3.7b] Wizard v2 mapping config — schema automation policy
    # (auto_add_tables / auto_update_schema / on_breaking_change) + table-name
    # rules (strip_prefix/add_suffix/lowercase/replace_regex) + optional
    # sink_schema override. Nullable để pipeline cũ (wizard v1) đọc được.
    mapping_rules: Mapped[Optional[dict[str, Any]]] = mapped_column(
        JSONB, nullable=True, default=dict, server_default="{}"
    )

    # Timestamp-folder SSH source. Non-NULL selects the dedicated direct
    # lifecycle: worker .97 reads the configured source and publishes to the
    # per-pipeline database/source-code namespace; stores observations only.
    # none_as_null: None is SQL NULL, never JSON null — SQL telling snapshot
    # pipelines apart by `IS NOT NULL` took a JSON null for one (06/11/2026).
    snapshot_config: Mapped[Optional[dict[str, Any]]] = mapped_column(
        JSONB(none_as_null=True), nullable=True
    )

    # [D-033] Lazy source selector — expand tại trigger thay vì create.
    # Shape: {"mode": "explicit"|"pattern"|"schema_all", "schema_name"?: str,
    #         "pattern"?: str, "exclude"?: [str]}.
    # `explicit` (default) = legacy multi-table path (dùng `pipeline_tables`).
    source_selector: Mapped[dict[str, Any]] = mapped_column(
        JSONB,
        nullable=False,
        default=lambda: {"mode": "explicit"},
        server_default=text("""'{"mode": "explicit"}'::jsonb"""),
    )

    # [M1 POC / D-121] CDC support — type discriminator + cdc-only config blob.
    # cdc_config JSONB shape (when pipeline_type='cdc'):
    # {
    #   "capture_method": "binlog"|"wal"|"logminer",
    #   "server_id": int,                  -- MySQL only
    #   "replication_slot": str,           -- PG only
    #   "snapshot_mode": "initial"|"schema_only"|"never",
    #   "snapshot_parallel": int,
    #   "commit_interval_ms": int,
    #   "iceberg_format_version": 2,
    #   "delete_handling": "soft"|"hard",
    #   "schema_drift_policy": "manual"|"auto_additive"|"ignore",
    #   "checkpoint_state": { ... runtime, updated by SeaTunnel }
    # }
    pipeline_type: Mapped[str] = mapped_column(
        String(16), nullable=False, default="batch", server_default="batch"
    )
    cdc_config: Mapped[Optional[dict[str, Any]]] = mapped_column(
        JSONB, nullable=True
    )

    # [Proposal 004 / mig 091] Bulk-snapshot AS-OF SCN runtime state.
    # NULL = pipeline KHÔNG dùng `bulk_then_cdc` strategy (legacy initial /
    # no_data). Khi populated, state machine driven bởi BulkSnapshotService.
    # Shape: xem migration 091 docstring.
    bulk_state: Mapped[Optional[dict[str, Any]]] = mapped_column(
        JSONB, nullable=True
    )

    # [I2 Ingest Reconciliation v1.1 — mig 048] Camp B (verify) opt-in
    # reconciliation config. All fields independently NULL-safe: pipeline
    # without `reconciliation_enabled=True` ignores the rest.
    # - count_source_sql: SELECT COUNT(*) FROM <src> WHERE <count_condition>
    #   (parameterized with :ngay bind, validated through sqlglot at save)
    # - count_condition: text appended to dest count query
    # - reconciliation_cron: separate cadence from ingest schedule (e.g.
    #   T+1 reconciliation of yesterday's ingest)
    # - cdc_tolerance_seconds: only meaningful for pipeline_type='cdc';
    #   diff_count <= tolerance still classified MATCH (CDC eventual
    #   consistency window).
    reconciliation_enabled: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default="false"
    )
    count_source_sql: Mapped[Optional[str]] = mapped_column(Text)
    count_condition: Mapped[Optional[str]] = mapped_column(Text)
    reconciliation_cron: Mapped[Optional[str]] = mapped_column(String(100))
    cdc_tolerance_seconds: Mapped[Optional[int]] = mapped_column(Integer)
    # [Mig 055 / 2026-05-20] Last successful reconciliation timestamp.
    # NULL = never reconciled. Updated by `cdc_reconciliation_schedule_sensor`
    # after each tick that runs reconciliation for this pipeline. Used as
    # watermark to decide "is this CDC pipeline due for reconciliation?"
    # (default cadence 24h). Batch pipelines don't read this — they are
    # event-driven from pipeline_runs.status='success'.
    last_reconciled_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    # Status
    status: Mapped[str] = mapped_column(
        String(20), nullable=False, default="draft", server_default="draft"
    )
    version: Mapped[int] = mapped_column(
        Integer, nullable=False, default=1, server_default="1"
    )
    created_by: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id")
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )


class PipelineReadinessCheck(Base):
    """Source readiness check — Phase M1a (mig 057).

    Khai báo điều kiện SQL phải pass trước khi pipeline batch pull dữ liệu.
    AND-only: nhiều check enabled → tất cả phải return ≥1 row (RC-1).
    Chỉ batch (RC-4) — CDC ẩn UI tab này hoàn toàn.
    """

    __tablename__ = "pipeline_readiness_checks"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
    )
    pipeline_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("pipelines.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    # NULL = global pipeline-level gate. Non-NULL = applies only when this
    # pipeline table is included in the run subset.
    pipeline_table_id: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("pipeline_tables.id", ondelete="CASCADE"),
        nullable=True,
        index=True,
    )
    name: Mapped[str] = mapped_column(String(128), nullable=False)
    connection_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("connections.id"),
        nullable=False,
    )
    check_sql: Mapped[str] = mapped_column(Text, nullable=False)
    poll_interval_seconds: Mapped[int] = mapped_column(
        Integer, nullable=False, default=60, server_default="60"
    )
    timeout_seconds: Mapped[int] = mapped_column(
        Integer, nullable=False, default=7200, server_default="7200"
    )
    enabled: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default="true"
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )
