"""Read-only observability endpoint for FINAL_BATCH planner state.

Surfaces per-(source_slug, source_schema, source_table) EWMA throughput
+ adaptive-DOP controller state that `finalize_hooks.record_run_samples`
writes after each successful pipeline_table_run.

Read-only + admin-gated — planner state is operational metadata, not
user-editable business data.  Ops can watch this table over time to
verify the controller is promoting DOP when source has headroom.
"""
from __future__ import annotations

from datetime import datetime
from typing import Optional

from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.permissions import require_roles
from app.models.ingest_throughput import BatchIngestState
from app.models.user import User


router = APIRouter(tags=["batch-planner"])


class BatchIngestStateOut(BaseModel):
    source_slug: str
    source_schema: str
    source_table: str
    # Section 18 — throughput EWMA
    ewma_bytes_per_sec: float
    ewma_avg_row_width: Optional[float]
    lifetime_bytes: int
    lifetime_rows: int
    sample_count: int
    # Section 21+64 — adaptive DOP
    current_dop: int
    healthy_samples: int
    last_dop_change_at: Optional[datetime]
    last_gain_pct: Optional[float]
    updated_at: datetime

    model_config = {"from_attributes": True}


@router.get(
    "/batch/planner-state",
    response_model=list[BatchIngestStateOut],
    summary="Per-source-table planner EWMA + DOP state (FINAL_BATCH 18+21+64)",
)
async def list_batch_planner_state(
    source_slug: Optional[str] = Query(
        None, description="Filter to one source (Connection.slug)"
    ),
    limit: int = Query(200, ge=1, le=1000),
    _user: User = Depends(require_roles("admin")),
    db: AsyncSession = Depends(get_db),
):
    """Return newest-first planner state rows.  Empty list means no
    successful runs have fed the planner yet (or Batch A finalize hook
    is disabled)."""
    stmt = select(BatchIngestState)
    if source_slug:
        stmt = stmt.where(BatchIngestState.source_slug == source_slug)
    stmt = stmt.order_by(BatchIngestState.updated_at.desc()).limit(limit)
    rows = (await db.execute(stmt)).scalars().all()
    return [BatchIngestStateOut.model_validate(r) for r in rows]


class BatchPlannerSummaryOut(BaseModel):
    total_tables: int = Field(..., description="Rows in batch_ingest_state")
    total_samples: int = Field(..., description="Sum of sample_count across rows")
    total_bytes_observed: int
    dop_histogram: dict[str, int] = Field(
        default_factory=dict,
        description="Count of tables at each current_dop value",
    )


@router.get(
    "/batch/planner-state/summary",
    response_model=BatchPlannerSummaryOut,
    summary="Aggregate rollup of planner state — one row for the ops dashboard",
)
async def batch_planner_summary(
    _user: User = Depends(require_roles("admin")),
    db: AsyncSession = Depends(get_db),
):
    rows = (
        (await db.execute(select(BatchIngestState))).scalars().all()
    )
    hist: dict[str, int] = {}
    for r in rows:
        key = str(r.current_dop)
        hist[key] = hist.get(key, 0) + 1
    return BatchPlannerSummaryOut(
        total_tables=len(rows),
        total_samples=sum(r.sample_count for r in rows),
        total_bytes_observed=sum(r.lifetime_bytes for r in rows),
        dop_histogram=hist,
    )
