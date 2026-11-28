"""Persistent per-source-table state consumed by the batch planner.

Combines two FINAL_BATCH concerns that share the same (source_slug,
source_schema, source_table) key so we don't split tiny tables:

  Section 18 — bytes-based chunk sizing needs an EWMA of throughput.
  Section 21+64 — adaptive DOP controller needs the current step + a
    running count of healthy samples to trigger promotion / demotion.

One row per source table; repository upserts on every completed run.
"""
from __future__ import annotations

import uuid
from datetime import datetime
from typing import Optional

from sqlalchemy import (
    BigInteger,
    DateTime,
    Float,
    Integer,
    String,
    UniqueConstraint,
    func,
)
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.core.database import Base


class BatchIngestState(Base):
    __tablename__ = "batch_ingest_state"
    __table_args__ = (
        UniqueConstraint(
            "source_slug",
            "source_schema",
            "source_table",
            name="uq_batch_ingest_state_source",
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )

    # Canonical source identity — matches how planner + audit refer to
    # a table.  `source_slug` is Connection.slug so the row survives a
    # connection rename.
    source_slug: Mapped[str] = mapped_column(String(255), nullable=False)
    source_schema: Mapped[str] = mapped_column(String(255), nullable=False)
    source_table: Mapped[str] = mapped_column(String(255), nullable=False)

    # ── Section 18 — chunk sizing EWMA ──────────────────────────────
    ewma_bytes_per_sec: Mapped[float] = mapped_column(
        Float, nullable=False, default=0.0
    )
    ewma_avg_row_width: Mapped[Optional[float]] = mapped_column(Float)
    lifetime_bytes: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0
    )
    lifetime_rows: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0
    )
    sample_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0
    )

    # ── Section 21+64 — adaptive DOP controller ─────────────────────
    # Current parallelism the planner should use on the NEXT run.  Read
    # by the codegen; the controller writes here after each run using
    # the promotion / demotion rules.
    current_dop: Mapped[int] = mapped_column(
        Integer, nullable=False, default=1
    )
    # Consecutive samples that met the "healthy" bar since the last DOP
    # change.  Resets to 0 when we demote or when a bad sample lands.
    healthy_samples: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0
    )
    # Timestamp of the last change to `current_dop` — used as the
    # cooldown floor so a single bad sample can't yo-yo the setting.
    last_dop_change_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True)
    )
    # Percentage gain from the previous step — populated when the
    # controller promotes so future runs can compare.
    last_gain_pct: Mapped[Optional[float]] = mapped_column(Float)

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )
