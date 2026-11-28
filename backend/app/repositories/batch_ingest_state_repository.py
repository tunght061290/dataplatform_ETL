"""Repository for `batch_ingest_state` — planner-facing access layer.

Two callers:
- `chunk_sizer` planner reads `ewma_bytes_per_sec` before generating
  HOCON for the next attempt.
- `adaptive_dop` controller reads `current_dop` for the same reason
  and writes back promotion / demotion decisions after each run.

Repository stays intentionally thin: get-or-none, upsert, record-sample.
Business logic lives in the caller.
"""
from __future__ import annotations

from typing import Optional

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.ingest_throughput import BatchIngestState


class BatchIngestStateRepository:
    def __init__(self, session: AsyncSession):
        self.session = session

    async def get(
        self,
        *,
        source_slug: str,
        source_schema: str,
        source_table: str,
    ) -> Optional[BatchIngestState]:
        stmt = select(BatchIngestState).where(
            BatchIngestState.source_slug == source_slug,
            BatchIngestState.source_schema == source_schema,
            BatchIngestState.source_table == source_table,
        )
        result = await self.session.execute(stmt)
        return result.scalar_one_or_none()

    async def upsert_throughput(
        self,
        *,
        source_slug: str,
        source_schema: str,
        source_table: str,
        new_ewma_bytes_per_sec: float,
        new_ewma_avg_row_width: Optional[float],
        observed_bytes: int,
        observed_rows: int,
    ) -> None:
        """Idempotent upsert of throughput fields — INSERT if new, else
        UPDATE the EWMA + lifetime totals.  Uses PG's ON CONFLICT so a
        concurrent finaliser writing the same row does not deadlock."""
        stmt = pg_insert(BatchIngestState).values(
            source_slug=source_slug,
            source_schema=source_schema,
            source_table=source_table,
            ewma_bytes_per_sec=new_ewma_bytes_per_sec,
            ewma_avg_row_width=new_ewma_avg_row_width,
            lifetime_bytes=observed_bytes,
            lifetime_rows=observed_rows,
            sample_count=1,
        )
        stmt = stmt.on_conflict_do_update(
            constraint="uq_batch_ingest_state_source",
            set_={
                "ewma_bytes_per_sec": new_ewma_bytes_per_sec,
                "ewma_avg_row_width": new_ewma_avg_row_width,
                "lifetime_bytes": (
                    BatchIngestState.lifetime_bytes + observed_bytes
                ),
                "lifetime_rows": (
                    BatchIngestState.lifetime_rows + observed_rows
                ),
                "sample_count": BatchIngestState.sample_count + 1,
            },
        )
        await self.session.execute(stmt)

    async def update_dop(
        self,
        *,
        source_slug: str,
        source_schema: str,
        source_table: str,
        new_dop: int,
        healthy_samples: int,
        last_gain_pct: Optional[float],
    ) -> None:
        """UPDATE the DOP controller state.  Row must already exist —
        the throughput upsert path is what creates it; DOP planning
        runs after the first sample lands."""
        row = await self.get(
            source_slug=source_slug,
            source_schema=source_schema,
            source_table=source_table,
        )
        if row is None:
            # Defensive: caller should have upserted first.
            raise ValueError(
                f"batch_ingest_state row missing for "
                f"{source_slug}.{source_schema}.{source_table}"
            )
        row.current_dop = new_dop
        row.healthy_samples = healthy_samples
        row.last_gain_pct = last_gain_pct
        # updated_at auto-updated via onupdate=func.now()
        await self.session.flush()
