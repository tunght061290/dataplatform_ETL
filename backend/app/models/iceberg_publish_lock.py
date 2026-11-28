"""FINAL_BATCH Section 67.2 — publish fencing token.

One row per logical Iceberg table.  Acquired via
`IcebergPublishLockService.acquire()` at the start of a publish
sequence and re-checked on every subsequent state transition.  The
monotonic `fencing_token` bumps on every acquire; a process that lost
its lease writes the older token and gets rejected.

Serves the executable control sequence in Section 67.3:
  1. acquire fenced table lock  ← this row
  2. read main head S0            ← base_main_snapshot_id
  ...
  14. release + retain rollback tag
"""
from __future__ import annotations

import uuid
from datetime import datetime
from typing import Optional

from sqlalchemy import BigInteger, DateTime, String, func
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.core.database import Base


class IcebergPublishLock(Base):
    __tablename__ = "iceberg_publish_locks"

    # Logical table identity — `<namespace>.<table>` on the Iceberg
    # catalog side (e.g. `raw.orders`).  PK because a table has exactly
    # one lock row at any time; new attempts UPDATE the same row with a
    # bumped `fencing_token`.
    logical_table: Mapped[str] = mapped_column(
        String(512), primary_key=True
    )

    # Who currently owns the lease.  Typically the PipelineRun UUID —
    # nullable because the row exists between attempts with expired
    # lease + no owner.
    lock_owner: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True)
    )

    # Monotonically increasing.  Bumps on every successful acquire.
    # BIGINT so we don't roll over in the operational lifetime of the
    # cluster.  Reads MUST be strict-> check `token == lock_row.fencing_token`.
    fencing_token: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0
    )

    # Iceberg snapshot ID of `main` at the moment of acquire.  The
    # control sequence re-reads `main` before fast-forward and requires
    # the value to match; if not, someone else committed to main and
    # the publish must abort.
    base_main_snapshot_id: Mapped[Optional[int]] = mapped_column(BigInteger)

    # When the current lease expires.  A process that misses a heartbeat
    # and comes back after this timestamp cannot publish — the next
    # acquire will win.
    lease_expires_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True)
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
