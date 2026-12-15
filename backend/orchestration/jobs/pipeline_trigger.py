"""Lightweight Dagster dispatch job for scheduled/event batch triggers.

The scheduler emits only identifiers.  Expensive source metadata, schema
drift, numeric profiling and HOCON/secret resolution stay in the existing
``PipelineRunService`` and execute inside this queued Dagster job.  The
service then launches the normal ingestion job, preserving one preparation
implementation for manual and scheduled runs.

Do not enable postponed annotations here: Dagster 1.8 inspects Config type
hints at code-location load time.
"""
import asyncio
import contextlib
import time
from typing import Optional
from uuid import UUID, uuid5, NAMESPACE_URL

from dagster import Config, Failure, OpExecutionContext, RetryRequested, job, op
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.config import settings
from app.core.exceptions import ValidationException
from app.integrations.dagster_client import DagsterClientError
from app.repositories.catalog_repository import SourceTableCacheRepository
from app.repositories.connection_repository import ConnectionRepository
from app.repositories.pipeline_repository import PipelineRepository
from app.repositories.pipeline_run_repository import PipelineRunRepository
from app.models.pipeline_run import PipelineRun
from app.repositories.pipeline_table_repository import (
    PipelineTableRepository,
    PipelineTableRunRepository,
)
from app.services.batch_drift_service import SourceDictionarySlow
from app.services.batch_retry_scope import RetryAlreadyHealed
from app.services.source_set.planner import SourceSetNothingDue
from app.services.pipeline_run_service import (
    PipelineRunService,
    SourceConnectionBusyException,
)

# How long a trigger waits for another pipeline to release the source.
# Runs on one connection are serialised, so a pipeline scheduled behind a
# long load has to outlast it: the nightly BSS read holds its source for
# 35-45 minutes, and a load that fails into the auto-retry chain holds it for
# longer still. Ninety minutes covers a full load plus one retry. Beyond that
# the wait stops being a queue and starts hiding a problem, so it fails and
# alerts instead.
_SOURCE_BUSY_MAX_RETRIES = 45
_SOURCE_BUSY_WAIT_SECONDS = 120

# How long a trigger waits for a slow Oracle dictionary. BSS stops
# answering dictionary queries within the call timeout for minutes at a time
# around 01:00-01:30: BSS_DAILY_FULLLOAD(_LARGE) lost 6 of 8 nightly runs
# 12-18/10/2026 to it (schema guard, LIST partition lookup), and nothing
# re-ran them. Ported from the SS fork, where it has run since 03/10. Kept
# short and few: every timed-out check can leave a session behind on the
# source.
_SLOW_DICTIONARY_MAX_ATTEMPTS = 5
_SLOW_DICTIONARY_WAIT_SECONDS = 300


class PipelineTriggerConfig(Config):
    pipeline_id: str
    pipeline_run_id: Optional[str] = None
    triggered_by: str = "schedule"
    reason: str = "scheduled run"
    table_ordinals: Optional[list[int]] = None


def _validate_campaign_dispatch(campaign, pipe):
    if campaign is None or campaign.status in {'canceled', 'completed'} or pipe is None or pipe.version != campaign.pipeline_version:
        raise ValidationException('Đợt backfill đã kết thúc hoặc cấu hình đã thay đổi. Hãy kiểm tra lại kế hoạch trước khi chạy.')
    if campaign.status != 'running' or pipe.status != 'active':
        raise SourceConnectionBusyException('Đợt backfill hoặc pipeline đang tạm dừng; chưa được phép nạp phần kế tiếp.')


async def _dispatch(cfg: PipelineTriggerConfig, dispatch_id: str | None = None, worker_dispatch_id: str | None = None) -> str:
    engine = create_async_engine(
        settings.DATABASE_URL,
        pool_size=2,
        max_overflow=0,
        pool_pre_ping=True,
        # [2026-09-28] The trigger keeps its transaction open while it probes
        # the source (schema drift, partition metadata, numeric profile). The
        # server default of 30 s killed first runs of wide BI/BSS pipelines
        # ("connection is closed"); use the 300 s the API engine already uses.
        connect_args={"server_settings": {
            "idle_in_transaction_session_timeout": "300000",
            "application_name": "dataplatform-pipeline-trigger",
        }},
    )
    Session = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with _session_keeping_error(Session) as session:
            service = PipelineRunService(
                PipelineRunRepository(session),
                PipelineRepository(session),
                ConnectionRepository(session),
                table_repo=PipelineTableRepository(session),
                table_run_repo=PipelineTableRunRepository(session),
                cache_repo=SourceTableCacheRepository(session),
            )
            try:
                request = {}
                existing_run_id = (
                    UUID(cfg.pipeline_run_id) if cfg.pipeline_run_id else None
                )
                if dispatch_id:
                    # One durable business run per Dagster dispatch, including
                    # failed preparation. Retries reuse the same identity.
                    existing_run_id = uuid5(NAMESPACE_URL, f"batch-dispatch:{dispatch_id}")
                    run_number = await service.run_repo.next_run_number(UUID(cfg.pipeline_id))
                    envelope = await service.run_repo.get_scoped(UUID(cfg.pipeline_id), existing_run_id)
                    if envelope is None:
                        envelope = await service.run_repo.create(PipelineRun(
                            id=existing_run_id, pipeline_id=UUID(cfg.pipeline_id),
                            run_number=run_number, status="queued",
                            triggered_by=cfg.triggered_by, dagster_run_id=dispatch_id,
                            run_metadata={"dispatch_dagster_run_id": dispatch_id, "source_claimed": False},
                        ))
                    await session.commit()
                if existing_run_id is not None:
                    envelope = await service.run_repo.get_scoped(
                        UUID(cfg.pipeline_id), existing_run_id
                    )
                    if envelope is None:
                        raise ValidationException(
                            f"Run envelope {existing_run_id} không tồn tại"
                        )
                    if envelope.status not in {"queued", "pending"}:
                        return str(envelope.id)
                    if worker_dispatch_id:
                        envelope.dagster_run_id = worker_dispatch_id
                        envelope.run_metadata = {**(envelope.run_metadata or {}), "dispatch_dagster_run_id": worker_dispatch_id}
                        await session.commit()
                    request = dict(
                        (envelope.run_metadata or {}).get("trigger_request") or {}
                    )
                    campaign_id = (envelope.run_metadata or {}).get('backfill_campaign_id')
                    if campaign_id:
                        from app.models.pipeline_operations import BatchBackfill
                        campaign = await session.get(BatchBackfill, UUID(campaign_id))
                        pipe = await service.pipe_repo.get_by_id(UUID(cfg.pipeline_id))
                        _validate_campaign_dispatch(campaign, pipe)
                run = await service.trigger(
                    pipeline_id=UUID(cfg.pipeline_id),
                    user_id=(
                        UUID(request["user_id"])
                        if request.get("user_id") else None
                    ),
                    reason=request.get("reason") or cfg.reason,
                    triggered_by=request.get("triggered_by") or cfg.triggered_by,
                    # An explicit `[]` stays empty: it is refused, never run
                    # as the whole pipeline.
                    table_ordinals=(
                        request["table_ordinals"]
                        if request.get("table_ordinals") is not None
                        else cfg.table_ordinals
                    ),
                    retry_table_ids=request.get("retry_table_ids"),
                    table_ids=request.get("table_ids"),
                    parent_run_id=(
                        UUID(request["parent_run_id"])
                        if request.get("parent_run_id") else None
                    ),
                    backfill_from=request.get("backfill_from"),
                    backfill_to=request.get("backfill_to"),
                    backfill_tables=request.get("backfill_tables"),
                    _existing_run_id=existing_run_id,
                )
                await session.commit()
                return str(run.id)
            finally:
                await service.aclose()
    finally:
        await engine.dispose()


@contextlib.asynccontextmanager
async def _session_keeping_error(Session):
    """A session whose failure to close never hides why the work failed."""
    session = Session()
    try:
        yield session
    except BaseException:
        with contextlib.suppress(Exception):
            await session.close()
        raise
    await session.close()


async def _mark_waiting_for_source(
    run_id: Optional[str],
    attempt: int,
    message: str,
    max_attempts: int = _SOURCE_BUSY_MAX_RETRIES,
    *,
    release_reader: bool = False,
    reader_wait: bool = False,
    reader_need: Optional[int] = None,
) -> None:
    """Say the queued run is alive and why it has not started.

    The orphan sweeper reaps a queued run after 30 minutes unless its
    heartbeat is fresh; waiting for a source can legitimately take 90. The
    reason is kept on the run so the UI can say "waiting for the source" rather
    than showing a run that is simply stuck.

    A run turned away for want of readers gives back the one it holds while it
    plans (`release_reader`); its next attempt takes it again. Kept, it counted
    against every other waiter: on 05/11/2026 five runs of one source each held
    one and each needed eight of ten, so none could ever start.

    A wait for readers (`reader_wait`) keeps the readers the run needs, or
    the ones it last asked for when this refusal came before it knew them:
    runs queued after it leave it its turn (`source_reader_pool.turns_ahead`).
    Any other wait clears them, so a run that cannot start for another reason
    holds nobody back.
    """
    if not run_id:
        return
    import asyncpg

    dsn = settings.DATABASE_URL.replace("postgresql+asyncpg://", "postgresql://", 1)
    conn = await asyncpg.connect(dsn)
    try:
        await conn.execute(
            """
            UPDATE pipeline_runs
            SET heartbeat_at = NOW(),
                metadata = COALESCE(metadata, '{}'::jsonb) || jsonb_build_object(
                    'awaiting_source', jsonb_build_object(
                        'since', COALESCE(metadata->'awaiting_source'->>'since', NOW()::text),
                        'attempt', $2::int,
                        'max_attempts', $4::int,
                        'reason', $3::text,
                        'need', CASE
                            WHEN $6::boolean AND $7::int IS NOT NULL THEN to_jsonb($7::int)
                            WHEN $6::boolean AND jsonb_typeof(
                                metadata->'awaiting_source'->'need') = 'number'
                            THEN metadata->'awaiting_source'->'need'
                            ELSE 'null'::jsonb END
                    )
                ) || CASE WHEN $5::boolean
                          THEN jsonb_build_object('source_claimed', false)
                          ELSE '{}'::jsonb END
            WHERE id = $1::uuid AND status IN ('queued', 'pending')
            """,
            run_id,
            attempt,
            message[:500],
            max_attempts,
            release_reader,
            reader_wait,
            reader_need,
        )
    finally:
        await conn.close()


async def _fail_envelope(
    run_id: Optional[str], message: str, status: str = "failed"
) -> None:
    if not run_id:
        return
    import asyncpg

    dsn = settings.DATABASE_URL.replace(
        "postgresql+asyncpg://", "postgresql://", 1
    )
    conn = await asyncpg.connect(dsn)
    try:
        pipeline_id = await conn.fetchval(
            "UPDATE pipeline_runs SET status=$3, finished_at=NOW(), "
            "error_message=$1 WHERE id=$2::uuid AND status IN ('queued','pending') "
            "RETURNING pipeline_id::text",
            message[:1000],
            run_id,
            status,
        )
    finally:
        await conn.close()
    if pipeline_id and status == "failed":
        # A run that fails while being prepared never reaches the ingest op's
        # terminal hook. Its catch-up attempts count, and the team is told
        # only once they are spent — so the last one has to say so
        # (BSS_MONTHLY_FULLLOAD 01/11/2026: slow Oracle dictionary).
        from orchestration.assets import _pipeline_run_db as run_db

        try:
            await run_db.mark_telegram_pending(run_id)
            await run_db._emit_pipeline_terminal_event(
                pipeline_id=pipeline_id, run_id=run_id, status="failed",
                rows_written=0, error_message=message,
            )
        except Exception:  # noqa: BLE001 — the run is already failed either way
            import structlog

            structlog.get_logger(__name__).exception(
                "pipeline_trigger_failure_notice_failed", run_id=run_id)


async def _drop_envelope(run_id: Optional[str], message: str) -> None:
    """Remove a queued scheduled run that turned out to have nothing to load.

    A source-set pipeline runs every evening of the first week of the month
    and loads only on the evening something is owed; the other evenings
    leave no run behind (OpenSpec 011). A run something asked for — a
    catch-up, a retry, a person — is closed as canceled with the reason
    instead. Dropped without a trace, a catch-up never counted as an attempt
    and was asked again every tick: SS 03-04/11/2026, BILLING and
    CCBS_MONTHLY_TONGHOP, about 360 dispatches a day.
    """
    if not run_id:
        return
    import asyncpg

    dsn = settings.DATABASE_URL.replace(
        "postgresql+asyncpg://", "postgresql://", 1
    )
    conn = await asyncpg.connect(dsn)
    try:
        dropped = await conn.fetchval(
            "DELETE FROM pipeline_runs WHERE id=$1::uuid AND status IN ('queued','pending') "
            "AND triggered_by IN ('schedule', 'event') "
            "AND NOT EXISTS (SELECT 1 FROM pipeline_table_runs WHERE run_id=$1::uuid) "
            "RETURNING id",
            run_id,
        )
    finally:
        await conn.close()
    if dropped is None:
        await _fail_envelope(run_id, message, status="canceled")


def _wait_out_slow_dictionary(context: OpExecutionContext, run_id: Optional[str], dispatch) -> str:
    """Run ``dispatch``, asking again while the Oracle dictionary is too slow.

    The wait happens inside the op rather than through a Dagster retry so it
    has its own small budget instead of sharing the source-busy one.
    """
    for attempt in range(1, _SLOW_DICTIONARY_MAX_ATTEMPTS + 1):
        try:
            return dispatch()
        except SourceDictionarySlow as exc:
            if attempt == _SLOW_DICTIONARY_MAX_ATTEMPTS:
                waited = (_SLOW_DICTIONARY_MAX_ATTEMPTS - 1) * _SLOW_DICTIONARY_WAIT_SECONDS // 60
                raise SourceDictionarySlow(
                    f"{exc.message} Đã hỏi lại {attempt} lần trong khoảng {waited} phút. "
                    f"Chi tiết: {exc.detail.get('cause', '')}",
                    detail=exc.detail,
                ) from exc
            context.log.warning(
                f"Từ điển Oracle chậm, hỏi lại sau {_SLOW_DICTIONARY_WAIT_SECONDS // 60} phút "
                f"({attempt}/{_SLOW_DICTIONARY_MAX_ATTEMPTS}): {exc.detail.get('cause', exc)}"
            )
            try:
                asyncio.run(_mark_waiting_for_source(
                    run_id, attempt, str(exc), max_attempts=_SLOW_DICTIONARY_MAX_ATTEMPTS,
                ))
            except Exception as touch_exc:  # noqa: BLE001 — the wait matters more
                context.log.warning(f"Không ghi được trạng thái chờ nguồn: {touch_exc}")
            time.sleep(_SLOW_DICTIONARY_WAIT_SECONDS)
    raise AssertionError("unreachable")


@op(name="dispatch_pipeline_trigger")
def dispatch_pipeline_trigger(
    context: OpExecutionContext, config: PipelineTriggerConfig
) -> str:
    try:
        # Copy avoids mutating Dagster's frozen Config. Populate the stable
        # ID before dispatch so every failure handler can finalize it.
        if not config.pipeline_run_id:
            config = config.model_copy(update={
                "pipeline_run_id": str(uuid5(NAMESPACE_URL, f"batch-dispatch:{context.run_id}"))
            })
            # Envelope creation is keyed by dispatch_id, not by the caller's
            # optional pre-existing HTTP envelope.
            def dispatch():
                return asyncio.run(_dispatch(config, context.run_id))
        else:
            def dispatch():
                return asyncio.run(_dispatch(config, worker_dispatch_id=context.run_id))
        run_id = _wait_out_slow_dictionary(context, config.pipeline_run_id, dispatch)
    except SourceConnectionBusyException as exc:
        # Waiting out the run that holds the source, not a brief blip. The
        # previous eight minutes were sized for a queue hiccup; a real batch
        # load holds its source for the length of the load — BSS reads run
        # 35-45 minutes — so a pipeline scheduled behind one gave up long
        # before its turn came. The scheduler has already advanced
        # `next_run_at` by the time this runs, so giving up here does not
        # reschedule: that day's load is simply lost, silently.
        if context.retry_number >= _SOURCE_BUSY_MAX_RETRIES - 1:
            asyncio.run(_fail_envelope(config.pipeline_run_id, str(exc)))
            raise Failure(description=str(exc)) from exc
        context.log.warning(
            f"Nguồn đang bận, chờ tới lượt "
            f"({context.retry_number + 1}/{_SOURCE_BUSY_MAX_RETRIES}): {exc}"
        )
        detail = getattr(exc, "detail", None) or {}
        try:
            asyncio.run(_mark_waiting_for_source(
                config.pipeline_run_id, context.retry_number + 1, str(exc),
                release_reader=True,
                reader_wait=bool(detail.get("reader_wait")),
                reader_need=detail.get("reader_need"),
            ))
        except Exception as touch_exc:  # noqa: BLE001 — the retry matters more
            context.log.warning(f"Không ghi được trạng thái chờ nguồn: {touch_exc}")
        raise RetryRequested(
            max_retries=_SOURCE_BUSY_MAX_RETRIES,
            seconds_to_wait=_SOURCE_BUSY_WAIT_SECONDS,
        ) from exc
    except (DagsterClientError, TimeoutError, ConnectionError, OSError) as exc:
        if context.retry_number >= 7:
            asyncio.run(_fail_envelope(config.pipeline_run_id, str(exc)))
            raise Failure(description=str(exc)) from exc
        context.log.warning(f"Trigger tạm thời lỗi, Dagster sẽ retry: {exc}")
        raise RetryRequested(max_retries=8, seconds_to_wait=60) from exc
    except SourceSetNothingDue as exc:
        # Nothing owed this evening (or the source is not ready yet): the next
        # evening's schedule tries again with the same months.
        if exc.quiet:
            asyncio.run(_drop_envelope(config.pipeline_run_id, str(exc)))
        else:
            asyncio.run(_fail_envelope(config.pipeline_run_id, str(exc), status="canceled"))
        context.log.info(str(exc))
        return config.pipeline_run_id
    except RetryAlreadyHealed as exc:
        # Nothing left to load is not a failure: close the queued retry quietly.
        asyncio.run(_fail_envelope(config.pipeline_run_id, str(exc), status="canceled"))
        context.log.info(str(exc))
        return config.pipeline_run_id
    except ValidationException as exc:
        asyncio.run(_fail_envelope(config.pipeline_run_id, str(exc)))
        raise Failure(description=str(exc)) from exc
    except Exception as exc:  # noqa: BLE001
        asyncio.run(_fail_envelope(config.pipeline_run_id, str(exc)))
        raise
    context.log.info(f"Pipeline business run queued: {run_id}")
    return run_id


# A dispatch waits for its turn inside its run (RetryRequested keeps the run
# STARTED), so it holds a Dagster slot while it waits. In a shared pool,
# waiting dispatches can take every slot while the loads they wait for never
# start. Its own pool (`dp/slot`, dagster.yaml) means a load never waits
# behind a dispatch.
@job(name="pipeline_trigger_job", tags={"dp/slot": "dispatch"})
def pipeline_trigger_job():
    dispatch_pipeline_trigger()
