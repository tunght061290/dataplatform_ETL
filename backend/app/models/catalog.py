"""Source metadata catalog models — Phase 3.6 (D-032, D-035).

- `SourceTableCache`: snapshot metadata bảng nguồn per-connection (read-only
  view qua UI/picker; populated bởi Dagster `catalog_sync_job`).
- `CatalogCrawlRun`: tracking crawl history (giống `pipeline_runs`).
"""
import uuid
from datetime import datetime
from typing import Any, Optional

from sqlalchemy import (
    BigInteger,
    Boolean,
    DateTime,
    ForeignKey,
    Integer,
    String,
    Text,
    UniqueConstraint,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.core.database import Base


class SourceTableCache(Base):
    __tablename__ = "source_table_cache"
    # Khớp migration 007 — repository upsert ON CONFLICT tham chiếu constraint
    # theo TÊN, nên model phải khai báo để DB tạo bằng metadata.create_all
    # (test) có cùng constraint với DB alembic (prod).
    __table_args__ = (
        UniqueConstraint(
            "connection_id", "schema_name", "table_name",
            name="uq_source_table_cache",
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    connection_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("connections.id", ondelete="CASCADE"),
        nullable=False,
    )
    schema_name: Mapped[str] = mapped_column(String(255), nullable=False)
    table_name: Mapped[str] = mapped_column(String(255), nullable=False)
    # D-036: reltuples estimate, KHÔNG COUNT(*)
    row_count_est: Mapped[Optional[int]] = mapped_column(BigInteger)
    size_bytes_est: Mapped[Optional[int]] = mapped_column(BigInteger)
    columns: Mapped[list[dict[str, Any]]] = mapped_column(
        JSONB, nullable=False, default=list, server_default="[]"
    )
    # [2026-06-04] sha256 của canonical-JSON columns list — crawler skip
    # write + diff khi fingerprint khớp. NULL = legacy row, fill ở crawl kế.
    schema_fingerprint: Mapped[Optional[str]] = mapped_column(String(64))
    last_crawled_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    # [2026-06-11] ALL_OBJECTS.LAST_DDL_TIME từ nguồn (chỉ Oracle hiện tại).
    # Crawler probe nhẹ rồi diff: ddl_at == cache → skip ALL_TAB_COLUMNS heavy.
    # NULL = chưa có baseline (lần đầu sau migration 085) → mismatch → full fetch.
    last_ddl_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    # Exact Oracle object token used by the batch trigger's cheap schema
    # guard.  OBJECT_ID closes the drop/recreate hole of LAST_DDL_TIME alone;
    # STATUS prevents a run from reading an invalid object.
    source_object_id: Mapped[Optional[int]] = mapped_column(BigInteger)
    source_object_status: Mapped[Optional[str]] = mapped_column(String(16))
    # TABLE or VIEW (migration 116). Views come from the Oracle crawler when
    # `crawl_filter.include_views` is on, or from a single-object lookup.
    object_type: Mapped[str] = mapped_column(
        String(16), nullable=False, default="TABLE", server_default="TABLE"
    )
    # Distinguish a legitimately non-partitioned table from legacy cache rows
    # that have simply never probed ALL_PART_KEY_COLUMNS.
    oracle_partition_metadata_loaded: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default="false"
    )
    # LIST / RANGE / HASH, or '' for an unpartitioned table. NULL means the
    # dictionary has not been probed yet, which the read planner treats as
    # "no fan-out offer" rather than "no partitions".
    partition_strategy: Mapped[Optional[str]] = mapped_column(String(16))
    partition_count: Mapped[Optional[int]] = mapped_column(Integer)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class CatalogCrawlRun(Base):
    __tablename__ = "catalog_crawl_runs"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    connection_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("connections.id", ondelete="CASCADE"),
        nullable=False,
    )
    # pending | running | success | failed
    status: Mapped[str] = mapped_column(
        String(20), nullable=False, default="pending", server_default="pending"
    )
    # manual | scheduled
    trigger_source: Mapped[str] = mapped_column(
        String(20), nullable=False, default="manual", server_default="manual"
    )
    tables_crawled: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    tables_skipped: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    started_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    finished_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    error_message: Mapped[Optional[str]] = mapped_column(Text)
    dagster_run_id: Mapped[Optional[str]] = mapped_column(String(64))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
