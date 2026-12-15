"""Pipeline cron scheduler sensor — Migration 062 / 2026-05-22.

Why this exists
---------------
Before mig 062, `pipelines.schedule_type='cron'` was effectively dead:
the UI computed `next_run_at` on-the-fly via croniter for *display*, but
no Dagster sensor watched the table to actually trigger
`dataplatform_pipeline_job`. Result: scheduled batch pipelines never
ran without manual intervention.

This sensor polls the pipelines table:

1. Poll every 30s for `pipelines WHERE schedule_type='cron' AND
   status='active' AND cron_expression IS NOT NULL`.
2. First-time init (`next_run_at IS NULL`): compute next fire time
   WITHOUT firing. Avoids catchup blast on first deploy across N
   existing pipelines that have been "scheduled" only on paper.
3. Due rows (`next_run_at <= now`): CAS-advance the watermark, then emit a
   lightweight `RunRequest` to `pipeline_trigger_job` with a deterministic
   run key. The queued job calls the same `PipelineRunService` used by the
   manual endpoint, so HOCON/secret/source work is not done in the sensor.

Why a separate trigger job
--------------------------
`dataplatform_pipeline_job` still requires fully-resolved HOCON. The small
trigger job is the compatibility bridge: Dagster owns scheduling, run-key
dedupe and retries, while `PipelineRunService.trigger()` remains the single
preparation implementation and launches the existing ingestion job.

The dagster-daemon container has the backend Python source bind-mounted
(same as the API), so in-process import works. We construct a fresh
service per pipeline so the AsyncSession owned by repositories stays
scoped to one trigger.

QUY TẮC (memory: feedback_dagster_sensor_engine_per_tick.md)
-------------------------------------------------------------
- KHÔNG `from __future__ import annotations` — Dagster 1.8 strict
  context-hint validator rejects stringified `SensorEvaluationContext`.
- Fresh engine + dispose per tick — global pool dies on Dagster sensor
  re-evaluations because the daemon recycles its asyncio loop.
- Per-pipeline failure: log + continue, never raise out of evaluate.
"""
import asyncio
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID, uuid5, NAMESPACE_URL
from zoneinfo import ZoneInfo

import structlog
from croniter import croniter
from dagster import (
    DefaultSensorStatus,
    RunRequest,
    SensorEvaluationContext,
    SkipReason,
    sensor,
)
from sqlalchemy import text, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.config import settings
from orchestration.jobs.pipeline_trigger import pipeline_trigger_job
from orchestration.sensors.readiness_schedule_gate import hold_unready, occurrence_at

logger = structlog.get_logger(__name__)


async def _persist_scheduled_envelope(
    session, pipeline_id, run_key, triggered_by, reason, *,
    table_ordinals=None, table_ids=None, occurrence=None,
):
    from app.models.pipeline_run import PipelineRun
    from app.repositories.pipeline_run_repository import PipelineRunRepository
    repo = PipelineRunRepository(session)
    rid = uuid5(NAMESPACE_URL, run_key)
    number = await repo.next_run_number(pipeline_id)
    existing = await repo.get_scoped(pipeline_id, rid)
    if existing is not None:
        served = (existing.run_metadata or {}).get('scheduled_occurrence')
        if occurrence is not None and served != occurrence:
            # The key is already another occurrence's run: this one would
            # be lost without a word.
            logger.error(
                'pipeline_scheduler_envelope_key_taken', pipeline_id=str(pipeline_id),
                run_key=run_key, occurrence=occurrence, existing_run_id=str(existing.id),
                existing_occurrence=served,
            )
    if existing is None:
        metadata = {
            'source_claimed': False, 'scheduler_run_key': run_key,
            'trigger_request': {'triggered_by': triggered_by, 'reason': reason},
        }
        if occurrence is not None:
            # The cron time this run serves; its date is the run date even
            # when the run only starts after midnight.
            metadata['scheduled_occurrence'] = occurrence
        if table_ordinals is not None:
            metadata['trigger_request']['table_ordinals'] = sorted(table_ordinals)
            metadata['scheduled_readiness'] = {
                'occurrence': occurrence,
                'table_ids': sorted(str(t) for t in table_ids),
            }
        await repo.create(PipelineRun(
            id=rid, pipeline_id=pipeline_id, run_number=number, status='queued',
            triggered_by=triggered_by,
            run_metadata=metadata,
        ))


async def _unstarted_scheduled_run(session, pipeline_id, occurrence: str):
    """The pipeline's scheduled run that has not started reading the source
    yet and loads the same day as ``occurrence``, if there is one.

    Such a run starts after this occurrence's time, so it already brings the
    data this occurrence would: a second run is the same work again. Without
    this, a pipeline on a 15-minute schedule whose run was held up added a
    run, and a dispatch waiting in a Dagster slot, every 15 minutes; on
    11/12/2026 four of them filled every slot.

    Only a whole-pipeline run of the schedule's own: a table subset, a retry,
    a catch-up, a backfill or a person's run serves something else. Only the
    same day (APP_TIMEZONE), because the run date — the slice of a windowed
    load — is the occurrence's date. A plain read, no lock: a dispatch can
    hold the run's row while it prepares, and the scheduler must not wait on
    it.
    """
    rows = (await session.execute(text(
        """
        SELECT id, run_number, metadata->>'scheduled_occurrence' AS occurrence
        FROM pipeline_runs
        WHERE pipeline_id = :pid
          AND status IN ('queued', 'pending')
          AND data_started_at IS NULL
          AND triggered_by = 'schedule'
          AND parent_run_id IS NULL
          AND NOT is_retry
          AND metadata->'scheduler_run_key' IS NOT NULL
          AND metadata->'scheduled_occurrence' IS NOT NULL
          AND metadata->'scheduled_readiness' IS NULL
          AND metadata->'backfill_campaign_id' IS NULL
          AND metadata->'trigger_request'->'table_ordinals' IS NULL
          AND metadata->'trigger_request'->'table_ids' IS NULL
        ORDER BY created_at DESC
        """
    ), {'pid': pipeline_id})).mappings().all()
    tz = ZoneInfo(settings.APP_TIMEZONE)
    day = datetime.fromisoformat(occurrence).astimezone(tz).date()
    for row in rows:
        try:
            if datetime.fromisoformat(row['occurrence']).astimezone(tz).date() == day:
                return row
        except (TypeError, ValueError):
            continue
    return None


async def _pending_scheduler_requests(session):
    from app.models.pipeline_run import PipelineRun
    rows = (await session.scalars(select(PipelineRun).where(
        PipelineRun.status == 'queued',
        PipelineRun.run_metadata['scheduler_run_key'].astext.is_not(None),
    ).order_by(PipelineRun.created_at).limit(100))).all()
    return [RunRequest(
        run_key=row.run_metadata['scheduler_run_key'],
        run_config={'ops': {'dispatch_pipeline_trigger': {'config': {
            'pipeline_id': str(row.pipeline_id), 'pipeline_run_id': str(row.id),
            'triggered_by': row.triggered_by,
            'reason': row.run_metadata['trigger_request']['reason'],
        }}}}, tags={'pipeline_id': str(row.pipeline_id), 'trigger_kind': row.triggered_by},
    ) for row in rows]


def _is_transient_trigger_error(exc: Exception) -> bool:
    """Retry infrastructure/contention failures, but consume bad config."""
    from app.integrations.dagster_client import DagsterClientError
    from app.services.pipeline_run_service import SourceConnectionBusyException

    if isinstance(exc, SourceConnectionBusyException):
        return True
    if isinstance(exc, (TimeoutError, ConnectionError, OSError)):
        return True
    if isinstance(exc, DagsterClientError):
        message = str(exc).lower()
        return not any(marker in message for marker in (
            "run config invalid",
            "invalid step",
            "unexpected typename",
            "graphql errors",
        ))
    return False


async def _defer_cron(
    session_factory, pipeline_id: UUID, advanced: datetime, retry_at: datetime
) -> bool:
    async with session_factory() as session:
        upd = await session.execute(
            text(
                "UPDATE pipelines SET next_run_at=:retry_at "
                "WHERE id=:id AND next_run_at=:advanced"
            ),
            {"retry_at": retry_at, "id": pipeline_id, "advanced": advanced},
        )
        await session.commit()
    return upd.rowcount == 1


async def _defer_event(
    session_factory,
    pipeline_id: UUID,
    upstream_run_id: UUID,
    previous_run_id: UUID,
    retry_at: datetime,
) -> bool:
    """Release exactly our event claim and impose a retry cooldown."""
    async with session_factory() as session:
        upd = await session.execute(
            text(
                "UPDATE pipelines "
                "SET last_event_run_id=:previous, next_run_at=:retry_at "
                "WHERE id=:id AND last_event_run_id=:upstream"
            ),
            {
                "previous": previous_run_id,
                "retry_at": retry_at,
                "id": pipeline_id,
                "upstream": upstream_run_id,
            },
        )
        await session.commit()
    return upd.rowcount == 1


def _now_app_tz() -> datetime:
    """Tz-aware now() in APP_TIMEZONE. Banks nhập cron `0 8 * * *` expect
    08:00 giờ VN — croniter honour tzinfo của base, so storing the
    result in PG `timestamptz` keeps the instant correct across tz.
    Fallback UTC khi config sai (defensive)."""
    try:
        return datetime.now(ZoneInfo(settings.APP_TIMEZONE))
    except Exception:  # noqa: BLE001
        return datetime.now(timezone.utc)


async def _trigger_one(session_factory, pipeline_id: UUID) -> str:
    """Invoke PipelineRunService.trigger() with its own session scope.

    Returns the dagster_run_id (or "" if launch failed but row was
    persisted). Raises on hard config errors so caller logs + skips.

    Construct service per-pipeline so each trigger commits / rolls back
    independently — one broken pipeline doesn't poison the next.
    """
    # Late import — these modules pull in FastAPI/Pydantic which Dagster
    # daemon doesn't need at module-import time. Lazy import keeps sensor
    # registration cheap.
    from app.repositories.connection_repository import ConnectionRepository
    from app.repositories.pipeline_repository import PipelineRepository
    from app.repositories.pipeline_run_repository import (
        PipelineRunRepository,
    )
    from app.repositories.pipeline_table_repository import (
        PipelineTableRepository,
    )
    from app.repositories.pipeline_table_repository import (
        PipelineTableRunRepository,
    )
    from app.repositories.catalog_repository import (
        SourceTableCacheRepository,
    )
    from app.services.pipeline_run_service import PipelineRunService

    async with session_factory() as session:
        svc = PipelineRunService(
            PipelineRunRepository(session),
            PipelineRepository(session),
            ConnectionRepository(session),
            table_repo=PipelineTableRepository(session),
            table_run_repo=PipelineTableRunRepository(session),
            cache_repo=SourceTableCacheRepository(session),
        )
        try:
            run = await svc.trigger(
                pipeline_id=pipeline_id,
                user_id=None,
                reason="scheduled run",
                triggered_by="schedule",
            )
            # PipelineRunService.trigger() KHÔNG commit ở happy path — relies on
            # FastAPI `get_db` dependency to commit at end-of-request. Sensor
            # path không có `get_db`, nên session đóng KHÔNG flush, INSERT
            # pipeline_runs (+ pipeline_table_runs) bị rollback im lặng. Dagster
            # job vẫn submit thành công (Dagster client gọi qua HTTP, không
            # share session), nhưng audit trail trong PG biến mất → UI hiển
            # thị "0 runs" mãi mãi. Banking/healthcare từ chối run không có
            # audit row. Fix: commit explicit ở đây.
            await session.commit()
            return str(run.id)
        finally:
            await svc.aclose()


async def _collect_due_and_fire(
    native_requests: list[RunRequest] | None = None,
) -> dict[str, int]:
    """Find due cron pipelines, advance watermark with CAS, trigger.

    Returns summary counts for context.log.info.
    """
    summary = {
        "scanned": 0,
        "initialized": 0,
        "due": 0,
        "triggered": 0,
        "deferred_source": 0,
        "deferred_transient": 0,
        "race_skip": 0,
        "coalesced": 0,
        "errors": 0,
        "event_due": 0,
        "event_initialized": 0,
        "held_readiness": 0,
    }
    now = _now_app_tz()

    engine = create_async_engine(
        settings.DATABASE_URL,
        pool_size=2,
        max_overflow=0,
        pool_pre_ping=True,
    )
    Session = async_sessionmaker(engine, expire_on_commit=False)

    try:
        # ── Phase 0: queue ready tables and retain the waiting subset ──
        # Native envelopes preserve table scope and the original occurrence.
        # A planning failure must never fall through to a whole-pipeline run.
        try:
            summary["held_readiness"] = len(await hold_unready(
                Session, now,
                enqueue_ready=(
                    _persist_scheduled_envelope if native_requests is not None else None
                ),
            ))
        except Exception as exc:  # noqa: BLE001
            logger.warning("pipeline_scheduler_readiness_hold_failed", error=str(exc)[:300])
            # A failed readiness plan must never fall through to a full run
            # containing tables that the gate meant to hold.
            summary['errors'] += 1
            return summary

        # ── Phase 1: scan + advance + collect due IDs ────────────────
        # Keep DB session scoped tight; release before re-acquiring per
        # trigger so PipelineRunService gets its own session.
        # Keep the CAS-advanced value with each id.  If the source is busy we
        # only replace that exact value with a short retry deadline; this
        # avoids clobbering a concurrent schedule edit or another sensor tick.
        due_items: list[tuple[UUID, datetime]] = []
        event_items: list[tuple[UUID, UUID, UUID]] = []
        async with Session() as session:
            rows = (
                await session.execute(
                    text(
                        """
                        SELECT id, cron_expression, next_run_at
                        FROM pipelines
                        WHERE schedule_type = 'cron'
                          AND status = 'active'
                          AND cron_expression IS NOT NULL
                        """
                    )
                )
            ).mappings().all()
            summary["scanned"] = len(rows)

            for row in rows:
                pipeline_id: UUID = row["id"]
                cron_expr: str = row["cron_expression"]
                next_run_at = row["next_run_at"]

                # First-time init: compute next fire WITHOUT firing.
                # Choice = "Skip past missed ticks" — user confirmed in
                # scope table. Means if a pipeline existed for hours
                # before this migration deployed, we don't backfill
                # those missed ticks; sensor starts firing from the
                # NEXT future cron tick.
                if next_run_at is None:
                    try:
                        nxt = croniter(cron_expr, now).get_next(datetime)
                    except Exception as exc:  # noqa: BLE001
                        summary["errors"] += 1
                        logger.warning(
                            "pipeline_scheduler_cron_parse_failed",
                            pipeline_id=str(pipeline_id),
                            cron=cron_expr,
                            error=str(exc),
                        )
                        continue
                    await session.execute(
                        text(
                            "UPDATE pipelines SET next_run_at=:n "
                            "WHERE id=:id"
                        ),
                        {"n": nxt, "id": pipeline_id},
                    )
                    summary["initialized"] += 1
                    continue

                if next_run_at > now:
                    continue

                summary["due"] += 1

                # Compute the next fire BEFORE the trigger so two
                # overlapping ticks can't both win. CAS:
                #   UPDATE ... WHERE next_run_at = :expected
                # If another tick beat us, rowcount=0 → race_skip.
                try:
                    nxt = croniter(cron_expr, now).get_next(datetime)
                except Exception as exc:  # noqa: BLE001
                    summary["errors"] += 1
                    logger.warning(
                        "pipeline_scheduler_cron_parse_failed",
                        pipeline_id=str(pipeline_id),
                        cron=cron_expr,
                        error=str(exc),
                    )
                    continue

                # One savepoint per pipeline: every due pipeline used to share
                # this tick's single transaction, so one pipeline whose
                # envelope failed to insert rolled back the advance of every
                # other one — and if the failure repeated, no scheduled
                # pipeline ran at all. Now only that pipeline waits for the
                # next tick.
                try:
                    async with session.begin_nested():
                        upd = await session.execute(
                            text(
                                "UPDATE pipelines SET next_run_at=:n "
                                "WHERE id=:id AND next_run_at=:expected"
                            ),
                            {
                                "n": nxt,
                                "id": pipeline_id,
                                "expected": next_run_at,
                            },
                        )
                        if upd.rowcount == 0:
                            summary["race_skip"] += 1
                            logger.info(
                                "pipeline_scheduler_race_skip",
                                pipeline_id=str(pipeline_id),
                            )
                            continue
                        if native_requests is not None:
                            # A readiness hold keeps the occurrence for up to
                            # nine hours; the run date is that cron time, not
                            # the day the hold let it go.
                            fired = occurrence_at(cron_expr, now).astimezone(timezone.utc).isoformat()
                            waiting = await _unstarted_scheduled_run(session, pipeline_id, fired)
                            if waiting is not None:
                                # The watermark has advanced; the run already
                                # queued serves this occurrence too.
                                summary["coalesced"] += 1
                                logger.info(
                                    "pipeline_scheduler_coalesced",
                                    pipeline_id=str(pipeline_id),
                                    occurrence=fired,
                                    into_run_id=str(waiting['id']),
                                    into_run_number=waiting['run_number'],
                                    into_occurrence=waiting['occurrence'],
                                )
                                continue
                            # Keyed by the time that fired. The key used to
                            # name the next time instead, which an edited cron
                            # can share with an older occurrence: `0 18 2,10`
                            # → `0 18 1,2,10` on 28/10/2026 gave 01/11 18:00
                            # the key of 10/10 18:00 (next: 02/11 18:00), and
                            # its run was never created. A new prefix, since
                            # an old key names a time that will fire.
                            await _persist_scheduled_envelope(
                                session, pipeline_id, f'pipeline-cron-at-{pipeline_id}-{fired}',
                                'schedule', 'scheduled run', occurrence=fired,
                            )
                except Exception as exc:  # noqa: BLE001 — this pipeline only
                    summary["errors"] += 1
                    logger.error(
                        "pipeline_scheduler_envelope_failed",
                        pipeline_id=str(pipeline_id),
                        error=str(exc)[:300],
                    )
                    continue
                due_items.append((pipeline_id, nxt))
            # Persist all watermark advances atomically before firing
            # any triggers. If commit fails we drop everything and let
            # the next tick retry — safer than half-fired.
            await session.commit()

        # ── Phase 1b: event-chained pipelines ───────────────────────
        # `schedule_type='event'` fires once per successful upstream run.
        # `last_event_run_id` is the claim watermark: without it a
        # downstream would re-fire every tick for as long as the upstream's
        # newest run stayed successful. Transient failures release the exact
        # claim with a cooldown; invalid configuration remains consumed.
        async with Session() as session:
            chain_rows = (
                await session.execute(
                    text(
                        """
                        SELECT d.id AS pipeline_id,
                               d.last_event_run_id,
                               u.run_id AS upstream_run_id
                        FROM pipelines d
                        JOIN LATERAL (
                            SELECT pr.id AS run_id
                            FROM pipeline_runs pr
                            WHERE pr.pipeline_id = d.depends_on_pipeline_id
                              AND pr.status = 'success'
                            ORDER BY pr.finished_at DESC NULLS LAST
                            LIMIT 1
                        ) u ON TRUE
                        WHERE d.schedule_type = 'event'
                          AND d.status = 'active'
                          AND d.depends_on_pipeline_id IS NOT NULL
                          AND (d.next_run_at IS NULL OR d.next_run_at <= now())
                          AND d.last_event_run_id IS DISTINCT FROM u.run_id
                        """
                    )
                )
            ).mappings().all()

            for row in chain_rows:
                pipeline_id = row["pipeline_id"]
                upstream_run_id = row["upstream_run_id"]
                # Same isolation as the cron path: one downstream's failure
                # must not roll back the others' claims.
                try:
                    async with session.begin_nested():
                        # Claim this upstream run for this downstream. Losing
                        # the CAS means a concurrent tick already took it.
                        upd = await session.execute(
                            text(
                                "UPDATE pipelines SET last_event_run_id=:u "
                                "WHERE id=:id AND last_event_run_id IS DISTINCT FROM :u"
                            ),
                            {"u": upstream_run_id, "id": pipeline_id},
                        )
                        if upd.rowcount == 0:
                            summary["race_skip"] += 1
                            continue
                        # First observation adopts the current upstream success
                        # without firing, mirroring the cron path's "skip past
                        # missed ticks". Enabling a chain must not replay
                        # yesterday's run.
                        if row["last_event_run_id"] is None:
                            summary["event_initialized"] += 1
                            logger.info(
                                "pipeline_scheduler_event_initialized",
                                pipeline_id=str(pipeline_id),
                                upstream_run_id=str(upstream_run_id),
                            )
                            continue
                        if native_requests is not None:
                            await _persist_scheduled_envelope(session, pipeline_id, f'pipeline-event-{pipeline_id}-{upstream_run_id}', 'event', f'upstream pipeline run {upstream_run_id} succeeded')
                except Exception as exc:  # noqa: BLE001 — this pipeline only
                    summary["errors"] += 1
                    logger.error(
                        "pipeline_scheduler_event_envelope_failed",
                        pipeline_id=str(pipeline_id),
                        error=str(exc)[:300],
                    )
                    continue
                summary["event_due"] += 1
                event_items.append(
                    (pipeline_id, upstream_run_id, row["last_event_run_id"])
                )
            await session.commit()

        # ── Phase 2: fire each due trigger in its own session ────────
        # Per-pipeline isolation: one bad config doesn't poison the rest.
        # Late import preserves the cheap module-import behavior documented at
        # the top of this sensor while still letting source contention follow
        # a retry path distinct from malformed pipeline configuration.
        from app.services.pipeline_run_service import SourceConnectionBusyException

        for pipeline_id, advanced_next_run_at in due_items:
            if native_requests is not None:
                summary["triggered"] += 1
                continue
            try:
                run_id = await _trigger_one(Session, pipeline_id)
                summary["triggered"] += 1
                logger.info(
                    "pipeline_scheduler_triggered",
                    pipeline_id=str(pipeline_id),
                    pipeline_run_id=run_id,
                )
            except SourceConnectionBusyException as exc:
                # Advancing the cron watermark before trigger is required for
                # at-most-once firing, but a protected/busy source is not a
                # broken schedule.  Defer briefly instead of silently losing
                # this occurrence.  CAS ensures we never overwrite a newer
                # operator/sensor update.
                retry_at = _now_app_tz() + timedelta(minutes=5)
                if await _defer_cron(
                    Session, pipeline_id, advanced_next_run_at, retry_at
                ):
                    summary["deferred_source"] += 1
                    logger.info(
                        "pipeline_scheduler_source_busy_deferred",
                        pipeline_id=str(pipeline_id),
                        retry_at=retry_at.isoformat(),
                        reason=str(exc),
                    )
                else:
                    summary["race_skip"] += 1
                    logger.info(
                        "pipeline_scheduler_source_busy_defer_race",
                        pipeline_id=str(pipeline_id),
                    )
            except Exception as exc:  # noqa: BLE001
                if _is_transient_trigger_error(exc):
                    retry_at = _now_app_tz() + timedelta(minutes=5)
                    if await _defer_cron(
                        Session, pipeline_id, advanced_next_run_at, retry_at
                    ):
                        summary["deferred_transient"] += 1
                        logger.warning(
                            "pipeline_scheduler_transient_deferred",
                            pipeline_id=str(pipeline_id),
                            retry_at=retry_at.isoformat(),
                            error=str(exc),
                        )
                        continue
                    summary["race_skip"] += 1
                    continue
                summary["errors"] += 1
                logger.error(
                    "pipeline_scheduler_trigger_failed",
                    pipeline_id=str(pipeline_id),
                    error=str(exc),
                )

        # ── Phase 2b: fire event-chained pipelines ───────────────────
        # Transient failures release exactly our claim with a five-minute
        # cooldown. Validation/config failures remain consumed to avoid an
        # infinite retry storm.
        for pipeline_id, upstream_run_id, previous_run_id in event_items:
            if native_requests is not None:
                summary["triggered"] += 1
                continue
            try:
                run_id = await _trigger_one(Session, pipeline_id)
                summary["triggered"] += 1
                logger.info(
                    "pipeline_scheduler_event_triggered",
                    pipeline_id=str(pipeline_id),
                    pipeline_run_id=run_id,
                )
            except Exception as exc:  # noqa: BLE001
                if _is_transient_trigger_error(exc):
                    retry_at = _now_app_tz() + timedelta(minutes=5)
                    if await _defer_event(
                        Session,
                        pipeline_id,
                        upstream_run_id,
                        previous_run_id,
                        retry_at,
                    ):
                        summary["deferred_transient"] += 1
                        logger.warning(
                            "pipeline_scheduler_event_transient_deferred",
                            pipeline_id=str(pipeline_id),
                            upstream_run_id=str(upstream_run_id),
                            retry_at=retry_at.isoformat(),
                            error=str(exc),
                        )
                        continue
                    summary["race_skip"] += 1
                    continue
                summary["errors"] += 1
                logger.error(
                    "pipeline_scheduler_event_trigger_failed",
                    pipeline_id=str(pipeline_id),
                    error=str(exc),
                )
        if native_requests is not None:
            # Re-read durable envelopes, including those committed by an
            # earlier tick that crashed before Dagster accepted its requests.
            async with Session() as session:
                native_requests[:] = await _pending_scheduler_requests(session)
    finally:
        await engine.dispose()
    return summary


@sensor(
    job=pipeline_trigger_job,
    minimum_interval_seconds=30,
    default_status=DefaultSensorStatus.RUNNING,
    name="pipeline_scheduler",
)
def pipeline_scheduler(context: SensorEvaluationContext):
    """Fire scheduled batch pipelines that are due.

    Emits lightweight, deterministic RunRequests. Expensive preparation runs
    in ``pipeline_trigger_job`` and can be queued/retried independently from
    this polling evaluation.
    """
    try:
        requests: list[RunRequest] = []
        summary: dict[str, Any] = asyncio.run(
            _collect_due_and_fire(native_requests=requests)
        )
    except Exception as exc:  # noqa: BLE001
        context.log.error(f"pipeline_scheduler fatal: {exc}")
        return SkipReason(f"poll error: {exc}")

    context.log.info(
        f"pipeline_scheduler scanned={summary['scanned']} "
        f"due={summary['due']} triggered={summary['triggered']} "
        f"deferred_source={summary['deferred_source']} "
        f"held_readiness={summary['held_readiness']} "
        f"readiness_scope=table "
        f"initialized={summary['initialized']} "
        f"event_due={summary['event_due']} "
        f"event_initialized={summary['event_initialized']} "
        f"race_skip={summary['race_skip']} coalesced={summary['coalesced']} "
        f"errors={summary['errors']}"
    )
    if requests:
        return requests
    return SkipReason(
        f"scanned={summary['scanned']} triggered={summary['triggered']} "
        f"initialized={summary['initialized']}"
    )
