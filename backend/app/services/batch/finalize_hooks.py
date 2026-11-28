"""Finalize-time hooks that fold each pipeline_table_run's observed
throughput + parallelism outcome back into `batch_ingest_state`.

Called from `orchestration/assets/_pipeline_run_db.finalize_table_runs`
AFTER per-table outcomes are set — so we only train the EWMA + DOP
controller on samples that reached terminal success (failures don't
teach the planner because the truncation may be arbitrary).

Kept out of `_pipeline_run_db.py` so unit tests can exercise the
sampling logic without spinning up the whole finalize path.
"""
from __future__ import annotations

from typing import Optional

import structlog
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.ext.asyncio import create_async_engine

from app.core.config import settings
from app.models.connection import Connection
from app.models.pipeline import Pipeline
from app.models.pipeline_table import PipelineTableRun
from app.repositories.batch_ingest_state_repository import (
    BatchIngestStateRepository,
)
from app.services.batch.adaptive_dop import (
    AdaptiveDopPolicy,
    HealthObservation,
    next_dop,
)
from app.services.batch.chunk_sizer import (
    ChunkSizePolicy,
    observed_bytes_per_sec,
    update_ewma,
)

logger = structlog.get_logger(__name__)


async def record_run_samples(
    *,
    pipeline_id: str,
    run_id: str,
    session_factory: Optional[async_sessionmaker[AsyncSession]] = None,
) -> int:
    """Fold every successful PipelineTableRun of this run into the
    planner state row for its source table.

    Returns the number of samples that landed (>= 0).  Never raises —
    finalize path shouldn't fail because the diagnostic layer glitched.
    """
    factory = session_factory or _default_session_factory()
    landed = 0
    try:
        async with factory() as session:
            # Resolve pipeline + source connection slug once.
            pipe = (
                await session.execute(
                    select(Pipeline).where(Pipeline.id == pipeline_id)
                )
            ).scalar_one_or_none()
            if pipe is None:
                logger.warning("record_run_samples_missing_pipeline",
                               pipeline_id=pipeline_id)
                return 0
            src = (
                await session.execute(
                    select(Connection).where(
                        Connection.id == pipe.source_connection_id
                    )
                )
            ).scalar_one_or_none()
            if src is None or not src.slug:
                logger.warning("record_run_samples_missing_source",
                               pipeline_id=pipeline_id)
                return 0

            rows = (
                (
                    await session.execute(
                        select(PipelineTableRun).where(
                            PipelineTableRun.run_id == run_id,
                            PipelineTableRun.status == "success",
                        )
                    )
                )
                .scalars()
                .all()
            )

            repo = BatchIngestStateRepository(session)
            chunk_policy = _chunk_policy_from_settings()
            dop_policy = _dop_policy_from_settings()

            for row in rows:
                if not row.bytes_written or not row.duration_seconds:
                    # No throughput signal — skip so EWMA isn't polluted
                    # by success-with-0-rows (empty table) samples.
                    continue
                sample = observed_bytes_per_sec(
                    row.bytes_written, float(row.duration_seconds)
                )
                current = await repo.get(
                    source_slug=src.slug,
                    source_schema=row.source_schema or "",
                    source_table=row.source_table,
                )
                prev_ewma = (
                    current.ewma_bytes_per_sec if current else None
                )
                new_ewma = update_ewma(
                    prev_ewma, sample, alpha=chunk_policy.ewma_alpha
                )
                # Row width estimate — bytes_written / max(rows_written, 1)
                new_width = (
                    float(row.bytes_written) / max(row.rows_written, 1)
                    if row.rows_written
                    else None
                )
                await repo.upsert_throughput(
                    source_slug=src.slug,
                    source_schema=row.source_schema or "",
                    source_table=row.source_table,
                    new_ewma_bytes_per_sec=new_ewma,
                    new_ewma_avg_row_width=new_width,
                    observed_bytes=row.bytes_written,
                    observed_rows=row.rows_written or 0,
                )
                landed += 1

                # Adaptive DOP — until real telemetry pipes health flags
                # into the finalise call, use an all-green observation
                # gated ONLY on the throughput-gain check (comparing this
                # sample against prior EWMA).  Never demote from a green
                # observation.  Ops can wire richer health later.
                if current is not None and prev_ewma and prev_ewma > 0:
                    gain_pct = (
                        (sample - prev_ewma) / prev_ewma * 100.0
                    )
                else:
                    gain_pct = None
                obs = HealthObservation(gain_pct_vs_previous_step=gain_pct)
                decision = next_dop(
                    current_dop=current.current_dop if current else dop_policy.initial_dop,
                    healthy_samples=current.healthy_samples if current else 0,
                    last_change_at=current.last_dop_change_at if current else None,
                    observation=obs,
                    policy=dop_policy,
                )
                if decision.changed or (
                    current
                    and decision.healthy_samples != current.healthy_samples
                ):
                    await repo.update_dop(
                        source_slug=src.slug,
                        source_schema=row.source_schema or "",
                        source_table=row.source_table,
                        new_dop=decision.new_dop,
                        healthy_samples=decision.healthy_samples,
                        last_gain_pct=decision.last_gain_pct,
                    )
                    logger.info(
                        "adaptive_dop_decision",
                        run_id=run_id,
                        source=src.slug,
                        table=row.source_table,
                        new_dop=decision.new_dop,
                        healthy_samples=decision.healthy_samples,
                        reason=decision.reason,
                    )

            await session.commit()
    except Exception as exc:  # noqa: BLE001 — diagnostic must not break finalize
        logger.warning(
            "record_run_samples_failed",
            run_id=run_id,
            error=str(exc),
        )
    return landed


def _chunk_policy_from_settings() -> ChunkSizePolicy:
    """Read overrides from settings if the operator has tuned them,
    otherwise fall back to Section 18 defaults.  Wrapped so tests can
    inject custom policy without mutating the singleton settings."""
    return ChunkSizePolicy()


def _dop_policy_from_settings() -> AdaptiveDopPolicy:
    return AdaptiveDopPolicy()


_default_engine = None


def _default_session_factory() -> async_sessionmaker[AsyncSession]:
    """Cache one engine + factory per process — Dagster spawns fresh
    processes per run so this is cheap + safe."""
    global _default_engine
    if _default_engine is None:
        _default_engine = create_async_engine(
            str(settings.DATABASE_URL),
            pool_pre_ping=True,
            pool_recycle=1800,
        )
    return async_sessionmaker(
        _default_engine, expire_on_commit=False,
    )
