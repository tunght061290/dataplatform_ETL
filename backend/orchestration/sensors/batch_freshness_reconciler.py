"""Drive every scheduled batch table to the data its schedule promised.

The auto-retry sensor reacts to *errors*: it reads a failed run's message and
decides, from a hand-maintained list of signatures, whether to try again. That
list is the problem. Three nights running, a load was lost to something not on
it — ORA-02391, then ORA-00028, then an Oracle metadata probe that timed out at
dispatch and took the whole day's slot with it — and each was only noticed
after the business read stale data. Every fix made the list longer and the next
unknown error just as costly.

This sensor asks a different question, and it is the question that actually
matters: **is every table carrying data from its most recent scheduled run?**
It never inspects an error message, so it cannot be defeated by a new one. It
covers, with no special case for any of them:

* a slot lost before a run row ever existed (the dispatch died, the source was
  busy, the schema probe timed out),
* a run that died mid-flight without writing a terminal status,
* a table whose transport succeeded but whose promote never ran,
* a failure whose error text nobody has seen before.

It also declines to act where the error-driven sensor would have got it wrong:
when a run is marked failed but the data actually landed — the shape of the
14/09 and 15/09 nights — there is nothing behind, so nothing is reloaded.

Bounded deliberately:

* Only cron pipelines. A manual pipeline has no schedule to be measured against.
* Freshness is judged against the previous cron occurrence, not the calendar
  day, so a pipeline that runs on the 2nd and 4th of the month is not reported
  behind for the rest of it.
* A grace period after that occurrence, so a run that is simply still going, or
  about to be started by the scheduler, is left alone.
* A cap on attempts per occurrence: past it the sensor stops and the gap stands
  as a real alert rather than an endless loop against a broken source.
* Attempts spaced out, longer each time, so a short outage on the source
  cannot use up the whole budget within minutes.
* Source-busy and in-flight refusals defer without consuming an attempt.
* The lake catalog down is not the pipeline's fault: a reload started while
  the Iceberg REST catalog does not answer cannot write anything, and a few
  of them spend an occurrence's whole budget before it is back, so every gap
  then has to be started by hand. No reload starts while the catalog does
  not answer; when it answers again, every gap is reloaded at the next tick
  with its budget intact, and the run pools space them out.
* A table whose start condition (readiness check) still fails is not reloaded:
  the run would wait out its check and fail, as three blind catch-ups did for
  every late BI flag (01/11/2026). The condition is probed every
  `_SOURCE_POLL` instead, without spending an attempt, and the tables go as
  soon as it passes — so "runs when the source is ready" is true. A sensor
  that times out does not retry in Airflow either.
* A table whose slice the schedule loads more than once is the schedule's to
  catch up: while a later occurrence loads the same slice it is left to it,
  and once the last one's start-condition wait is over the scheduler has said
  the slice was missed (BI_MONTHLY_INCREMENTAL, 9-15 of the month, 06/11/2026:
  this sensor asked BI for its flags every 30 minutes, day and night, between
  the evenings that ask anyway). A failure inside that last wait is retried.

Dagster 1.8 note: do not enable future annotations in sensor modules.
"""
import asyncio
import json
from datetime import datetime, timedelta, timezone
from typing import Any, Optional
from uuid import UUID
from zoneinfo import ZoneInfo

import asyncpg
import structlog
from croniter import croniter
from dagster import DefaultSensorStatus, SensorEvaluationContext, SkipReason, sensor

from app.core.config import settings
from app.core.database import AsyncSessionLocal
from app.core.exceptions import ValidationException
from app.repositories.connection_repository import ConnectionRepository
from app.repositories.pipeline_repository import PipelineRepository
from app.repositories.pipeline_run_repository import PipelineRunRepository
from app.repositories.pipeline_table_repository import (
    PipelineTableRepository,
    PipelineTableRunRepository,
)
from app.services.batch_schedule import previous_occurrence
from app.services.pipeline_run_service import (
    PipelineRunService,
    SourceConnectionBusyException,
)
from orchestration.assets import _pipeline_run_db as run_db

logger = structlog.get_logger(__name__)

# Fits `pipeline_runs.triggered_by`, which is varchar(20).
_TRIGGERED_BY = "reconcile"

# How often a catch-up re-reads a start condition that has not passed. The
# scheduler's gate polls every few minutes for its first hours; past it the
# source is late by hours and a half-hourly look is plenty.
_SOURCE_POLL = timedelta(minutes=30)
_SOURCE_PROBE_PREFIX = "dp:reconcile:source-probe:"
_PROBE_TIMEOUT_SEC = 30.0

_START_CONDITIONS_SQL = """
SELECT t.id AS table_id, t.ordinal, COALESCE(t.sync_mode, p.sync_mode) AS sync_mode,
       t.watermark_initial, c.name AS check_name, c.check_sql, c.connection_id
FROM pipelines p
JOIN pipeline_tables t ON t.pipeline_id = p.id
JOIN pipeline_readiness_checks c ON c.pipeline_id = p.id AND c.enabled
  AND (c.pipeline_table_id IS NULL OR c.pipeline_table_id = t.id)
WHERE p.id = $1::uuid AND t.ordinal = ANY($2::int[])
"""


async def _fetch_schedules() -> list[dict[str, Any]]:
    """Active cron batch pipelines with their tables' last successful load."""
    conn = await asyncpg.connect(run_db.asyncpg_dsn())
    try:
        owed = await _ledger_owed(conn)
        return [{**dict(row), "ledger_owed": row["table_id"] in owed} for row in await conn.fetch(
            """
            SELECT p.id::text          AS pipeline_id,
                   p.name              AS name,
                   p.cron_expression   AS cron,
                   p.next_run_at       AS next_run_at,
                   p.created_by        AS created_by,
                   pt.id::text         AS table_id,
                   pt.ordinal          AS ordinal,
                   pt.source_table     AS source_table,
                   pt.source_set IS NOT NULL AS source_set,
                   COALESCE(pt.sink_version, 1) AS sink_version,
                   COALESCE(pt.sync_mode, p.sync_mode) AS sync_mode,
                   pt.watermark_initial AS watermark_initial,
                   (SELECT max(ptr.created_at)
                      FROM pipeline_table_runs ptr
                     WHERE ptr.pipeline_table_id = pt.id) AS last_attempt_at,
                   (SELECT max(ptr.finished_at)
                      FROM pipeline_table_runs ptr
                     WHERE ptr.pipeline_table_id = pt.id
                       AND ptr.status = 'success') AS last_success_at,
                   -- A success nobody started by hand — or a re-run by hand
                   -- of a run the schedule started (its parent chain reaches
                   -- a schedule/event/reconcile run of this pipeline), which
                   -- loads that run's own work. A reload of history
                   -- (backfill_from) never counts.
                   (SELECT max(ptr.finished_at)
                      FROM pipeline_table_runs ptr
                      JOIN pipeline_runs r ON r.id = ptr.run_id
                     WHERE ptr.pipeline_table_id = pt.id
                       AND ptr.status = 'success'
                       AND (r.triggered_by <> 'manual'
                            OR (r.parent_run_id IS NOT NULL
                                AND COALESCE(r.metadata->'trigger_request'->>'backfill_from', '') = ''
                                AND EXISTS (
                                    WITH RECURSIVE chain AS (
                                        SELECT a.id, a.parent_run_id, a.pipeline_id, a.triggered_by, 1 AS depth
                                          FROM pipeline_runs a
                                         WHERE a.id = r.parent_run_id
                                        UNION ALL
                                        SELECT b.id, b.parent_run_id, b.pipeline_id, b.triggered_by, c.depth + 1
                                          FROM pipeline_runs b
                                          JOIN chain c ON b.id = c.parent_run_id
                                         WHERE c.depth < 10
                                    )
                                    SELECT 1 FROM chain
                                     WHERE chain.pipeline_id = r.pipeline_id
                                       AND chain.triggered_by IN ('schedule', 'event', 'reconcile')
                                )))) AS automatic_success_at,
                   pt.created_at       AS joined_at,
                   (SELECT count(*) FROM pipeline_runs r
                     WHERE r.pipeline_id = p.id
                       AND r.status IN ('running','pending','queued')) AS in_flight,
                   (SELECT jsonb_agg(jsonb_build_object(
                               'at', pr.created_at,
                               'cron', pr.config->>'cron_expression',
                               'schedule_type', pr.config->>'schedule_type')
                             ORDER BY pr.version)
                      FROM pipeline_revisions pr
                     WHERE pr.pipeline_id = p.id) AS schedule_history
            FROM pipelines p
            JOIN pipeline_tables pt ON pt.pipeline_id = p.id
            WHERE p.status = 'active'
              AND p.pipeline_type = 'batch'
              AND p.schedule_type = 'cron'
              AND COALESCE(p.cron_expression, '') <> ''
            ORDER BY p.name, pt.ordinal
            """
        )]
    finally:
        await conn.close()


async def _ledger_owed(conn) -> set[str]:
    """Tables with periods the period ledger owes (OpenSpec 013).

    Their source was not ready when the scheduler's wait ran out; the period
    audit loads them when it is. Reloading them here would only wait for the
    same start condition and time out, three times.
    """
    from app.modules.period_audit.ledger import OWED_TABLES_SQL

    # A database without migration 133 has no ledger.
    if not await conn.fetchval("SELECT to_regclass('batch_period_audits') IS NOT NULL"):
        return set()
    return {row[0] for row in await conn.fetch(OWED_TABLES_SQL)}


def _parse_history(raw: Any) -> list[tuple[datetime, Optional[str]]]:
    """``[(took effect at, cron or None when not cron-scheduled)]`` by version."""
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except ValueError:
            return []
    periods: list[tuple[datetime, Optional[str]]] = []
    for entry in raw if isinstance(raw, list) else []:
        if not isinstance(entry, dict) or not entry.get("at"):
            continue
        at = entry["at"]
        if isinstance(at, str):
            try:
                at = datetime.fromisoformat(at)
            except ValueError:
                continue
        if at.tzinfo is None:
            at = at.replace(tzinfo=timezone.utc)
        cron = str(entry.get("cron") or "").strip() or None
        if entry.get("schedule_type") not in (None, "cron"):
            cron = None
        periods.append((at, cron))
    return periods


def owed_occurrence(
    current_cron: str, history: Any, now: datetime,
) -> Optional[datetime]:
    """The latest slot that was actually on the schedule when it came around.

    Asking the *current* cron for its previous occurrence invents slots that
    never existed. On 28/09 BSS_MONTHLY's cron went from days 2,4 to
    2,3,4,5,10; the new cron's previous occurrence was 10/09 — a day the
    pipeline was never scheduled to run — so every one of its 21 tables looked
    a slot behind, and a single successful run would have had this sensor
    reload a month of 480 million rows the old loader had already delivered.

    Each configuration version is judged by the cron it carried while it was
    in force. A slot missed under an old schedule is still owed after the
    schedule changes; only slots the old schedule never had are dropped.
    Without recorded history this is the previous occurrence of the current
    cron, as before.
    """
    periods = _parse_history(history)
    if not periods:
        return previous_occurrence(current_cron, now)
    owed: Optional[datetime] = None
    for index, (start, cron) in enumerate(periods):
        if cron is None:
            continue
        end = periods[index + 1][0] if index + 1 < len(periods) else now
        end = min(end, now)
        if end <= start:
            continue
        slot = previous_occurrence(cron, end)
        if slot >= start and (owed is None or slot > owed):
            owed = slot
    return owed


def _automatic_success(row: dict[str, Any]) -> Optional[datetime]:
    """Latest success from a run nobody started by hand, or from a re-run by
    hand of a run the schedule started. A pipeline whose first scheduled runs
    all failed on a sink incident, and whose catch-ups were re-runs by hand,
    was otherwise never caught up by this sensor.

    Rows built without the column (older callers, tests of other rules) fall
    back to any success, which is what the check used before.
    """
    if "automatic_success_at" in row:
        return row["automatic_success_at"]
    return row["last_success_at"]


def _was_scheduled_at(row: dict[str, Any], slot: datetime) -> bool:
    """Whether this table was part of the pipeline when the slot came round.

    A table added afterwards could not have missed it. Treating it as behind
    turns "add these tables" into "reload them at once", which is how data
    another loader had already delivered was about to be pulled a second
    time. A new table loads at its first scheduled run, or when someone runs
    it.
    """
    joined = row.get("joined_at")
    if joined is None:
        return True
    if isinstance(joined, str):
        try:
            joined = datetime.fromisoformat(joined)
        except ValueError:
            return True
    if joined.tzinfo is None:
        joined = joined.replace(tzinfo=timezone.utc)
    return joined <= slot


def _left_to_schedule(row: dict[str, Any], cron: str, due_at: datetime, now: datetime) -> bool:
    """Whether the schedule itself still loads, or has given up, this table's slice.

    A later occurrence loading the same slice will load it; reloading now
    only asks the source sooner. The last occurrence of a shared slice has
    the scheduler's start-condition wait; past it with no attempt at the table
    since, the scheduler reported the slice missed rather than fire a run into
    a timeout. A load that did start and failed is retried as any other.
    """
    from types import SimpleNamespace

    from app.modules.pipeline.readiness_template import shared_period

    earlier, later = shared_period(
        SimpleNamespace(sync_mode=row.get("sync_mode"), watermark_initial=row.get("watermark_initial")),
        cron, due_at.astimezone(ZoneInfo(settings.APP_TIMEZONE)),
    )
    if later:
        return True
    wait = timedelta(minutes=settings.BATCH_READINESS_SCHEDULE_WAIT_MINUTES)
    attempted = row.get("last_attempt_at")
    if attempted is not None and attempted.tzinfo is None:
        attempted = attempted.replace(tzinfo=timezone.utc)
    return earlier and now >= due_at + wait and (attempted is None or attempted < due_at)


def _behind(rows: list[dict[str, Any]], now: datetime) -> list[dict[str, Any]]:
    """Group rows per pipeline and keep the ones with tables behind schedule."""
    grace = timedelta(minutes=settings.BATCH_FRESHNESS_GRACE_MIN)
    by_pipeline: dict[str, dict[str, Any]] = {}
    for row in rows:
        by_pipeline.setdefault(row["pipeline_id"], {"rows": [], "meta": row})
        by_pipeline[row["pipeline_id"]]["rows"].append(row)

    out: list[dict[str, Any]] = []
    for pipeline_id, group in by_pipeline.items():
        meta = group["meta"]
        if int(meta["in_flight"] or 0) > 0:
            continue
        try:
            due_at = owed_occurrence(
                str(meta["cron"]), meta.get("schedule_history"), now,
            )
        except Exception:  # noqa: BLE001 — a bad cron is the scheduler's problem
            continue
        if due_at is None:
            continue
        # A next_run_at between cron occurrences is the scheduler's retained
        # occurrence (readiness/source deferral). Let it dispatch ready table
        # subsets without a second sensor spending retries on the waiting ones.
        next_at = meta.get('next_run_at')
        if next_at is not None and due_at < next_at < croniter(str(meta['cron']), due_at).get_next(datetime):
            continue
        if now - due_at < grace:
            continue
        # This sensor restores a working pipeline to freshness; it does not
        # bootstrap one that has never run. A pipeline with no successful load
        # anywhere in its history is a configuration problem for a person —
        # reloading it on a schedule would neither fix that nor be expected.
        # One such pipeline is live now, eleven days past its due date and
        # never once loaded.
        #
        # Only automatic loads prove the pipeline works on its own. Counting a
        # manual run let an operator's one-table fix switch this sensor on for
        # every sibling: on 28/09 running two BSS tables by hand would have
        # had it reload a month of the other nineteen. What a person runs by
        # hand concerns the tables they chose and nothing else.
        if all(_automatic_success(row) is None for row in group["rows"]):
            continue
        # A full-load table still pointing at a build revision with nothing in
        # flight was loaded but never published: the process died after the
        # table run was marked success and before promotion began, so no
        # publish intent exists for the healer to finish. Its "last success"
        # is a transport time, not what readers see — the serving table is
        # the previous load.
        # A source-set table (OpenSpec 011) is owed only the months its planner
        # finds: its schedule runs every evening of a window and most evenings
        # load nothing, by design. A catch-up there found nothing either, and
        # was asked again every tick (SS 03-04/11/2026). Its own schedule and
        # the auto-retry of a failed load are what bring it up to date.
        stale = [
            row for row in group["rows"]
            if not row.get("ledger_owed") and not row.get("source_set") and (
                (
                    _was_scheduled_at(row, due_at)
                    and (row["last_success_at"] is None or row["last_success_at"] < due_at)
                )
                or (
                    row.get("sync_mode") == "full_load"
                    and int(row.get("sink_version") or 1) > 1
                )
            )
        ]
        stale = [row for row in stale if not _left_to_schedule(row, str(meta["cron"]), due_at, now)]
        if not stale:
            continue
        out.append({
            "pipeline_id": pipeline_id,
            "name": meta["name"],
            "created_by": meta["created_by"],
            "due_at": due_at,
            "occurrence": due_at.isoformat(),
            "ordinals": sorted(int(row["ordinal"]) for row in stale),
            "tables": [str(row["source_table"]) for row in stale],
            "total_tables": len(group["rows"]),
        })
    return out


async def _attempts_since(pipeline_id: str, due_at: datetime) -> int:
    """How many reconcile runs this pipeline has already had for this occurrence.

    Counted from the runs themselves rather than from a stamp on the pipeline:
    the runs are the thing that actually happened, they cannot drift out of
    step with it, and a new scheduled time resets the count for free because
    the window moves with it.
    """
    conn = await asyncpg.connect(run_db.asyncpg_dsn())
    try:
        return int(await conn.fetchval(
            """
            SELECT count(*) FROM pipeline_runs
            WHERE pipeline_id = $1::uuid
              AND triggered_by = $2
              AND created_at >= $3
            """,
            pipeline_id, _TRIGGERED_BY, due_at,
        ) or 0)
    finally:
        await conn.close()


async def _catalog_ready() -> tuple[bool, str]:
    """Whether the Iceberg REST catalog every load writes through answers.

    Any answer below 500 counts: a refused token or a missing warehouse is a
    configuration problem the runs will report, not an outage to wait out.
    No answer within the timeout, a closed connection or a 5xx means down.
    pyiceberg's REST client has no timeout, so the probe calls the catalog's
    config endpoint itself.
    """
    import httpx

    url = f"{settings.ICEBERG_REST_URI.rstrip('/')}/v1/config"
    headers = (
        {"Authorization": f"Bearer {settings.ICEBERG_REST_TOKEN}"}
        if settings.ICEBERG_REST_TOKEN else {}
    )
    try:
        async with httpx.AsyncClient(timeout=_PROBE_TIMEOUT_SEC) as client:
            resp = await client.get(
                url, params={"warehouse": settings.ICEBERG_REST_WAREHOUSE},
                headers=headers,
            )
    except httpx.TimeoutException:
        return False, f"không trả lời trong {int(_PROBE_TIMEOUT_SEC)} giây"
    except httpx.HTTPError as exc:
        return False, str(exc)[:200] or type(exc).__name__
    if resp.status_code >= 500:
        return False, f"HTTP {resp.status_code}"
    return True, ""


async def _last_attempt_at(pipeline_id: str, due_at: datetime) -> Optional[datetime]:
    """When this occurrence's latest reconcile run ended (or started, if live)."""
    conn = await asyncpg.connect(run_db.asyncpg_dsn())
    try:
        return await conn.fetchval(
            """
            SELECT MAX(COALESCE(finished_at, created_at)) FROM pipeline_runs
            WHERE pipeline_id = $1::uuid
              AND triggered_by = $2
              AND created_at >= $3
            """,
            pipeline_id, _TRIGGERED_BY, due_at,
        )
    finally:
        await conn.close()


def _backoff_remaining(
    attempts: int, last_at: Optional[datetime], now: datetime,
) -> timedelta:
    """How long to wait before the next attempt; zero when it may go now.

    Attempts used to follow each other at every tick (5 minutes): on 24/09 the
    three reloads of BSS_QLSC_VIEWS were spent in ten minutes, so a source
    that is unhealthy for a quarter of an hour cost the whole day. Attempt N+1
    now waits N x BATCH_FRESHNESS_RETRY_BACKOFF_MIN after attempt N ended.
    """
    if attempts <= 0 or last_at is None:
        return timedelta(0)
    wait = timedelta(minutes=settings.BATCH_FRESHNESS_RETRY_BACKOFF_MIN * attempts)
    return max(timedelta(0), last_at + wait - now)


async def _start_conditions(candidate: dict[str, Any]) -> list[dict[str, Any]]:
    """The enabled start conditions covering the tables this catch-up owes."""
    conn = await asyncpg.connect(run_db.asyncpg_dsn())
    try:
        return [dict(row) for row in await conn.fetch(
            _START_CONDITIONS_SQL, candidate["pipeline_id"], candidate["ordinals"],
        )]
    finally:
        await conn.close()


async def _claim_source_probe(candidate: dict[str, Any]) -> bool:
    """True at most once per `_SOURCE_POLL` for one pipeline and occurrence.

    Redis being down probes every tick: a few extra queries on the source flag
    table cost less than a catch-up that never notices the source arrived.
    """
    try:
        import redis.asyncio as aioredis

        client = aioredis.from_url(str(settings.REDIS_URL), decode_responses=True)
        try:
            return bool(await client.set(
                f"{_SOURCE_PROBE_PREFIX}{candidate['pipeline_id']}:{candidate['occurrence']}",
                "1", ex=int(_SOURCE_POLL.total_seconds()), nx=True,
            ))
        finally:
            await client.aclose()
    except Exception:  # noqa: BLE001
        return True


async def _unready_ordinals(
    candidate: dict[str, Any], conditions: list[dict[str, Any]],
) -> tuple[set[int], list[str]]:
    """Which owed tables still fail a start condition, rendered for the owed
    occurrence exactly as the scheduler's gate renders it, and the names of
    the conditions that failed. A condition that cannot be rendered or probed
    counts as not passed; the run's own check would report it."""
    from sqlalchemy import select
    from types import SimpleNamespace

    from app.models.connection import Connection
    from app.modules.pipeline.readiness_service import _probe_check
    from app.modules.pipeline.readiness_template import render_check_sql, window_of_table
    from app.templating.sql_render import SqlRenderError

    run_date = candidate["due_at"].astimezone(ZoneInfo(settings.APP_TIMEZONE)).date()
    async with AsyncSessionLocal() as db:
        ids = {row["connection_id"] for row in conditions}
        conns = {c.id: c for c in (
            await db.execute(select(Connection).where(Connection.id.in_(ids)))
        ).scalars().all()}
    sql_of: dict[int, str] = {}
    for index, row in enumerate(conditions):
        try:
            window = window_of_table(SimpleNamespace(**row), run_date=run_date)
            sql_of[index] = render_check_sql(row["check_sql"], run_date=run_date, window=window)
        except (ValueError, SqlRenderError) as exc:
            logger.warning("freshness_reconcile_check_unresolvable",
                           pipeline=candidate["name"], check=row["check_name"], error=str(exc)[:200])
    probes = sorted({(row["connection_id"], sql_of[i]) for i, row in enumerate(conditions)
                     if i in sql_of and row["connection_id"] in conns}, key=str)
    results = await asyncio.gather(*(_probe_check(conns[cid], sql) for cid, sql in probes))
    passed = {key for key, (count, _err) in zip(probes, results) if count}
    blocked: set[int] = set()
    names: list[str] = []
    for index, row in enumerate(conditions):
        if index in sql_of and (row["connection_id"], sql_of[index]) in passed:
            continue
        blocked.add(int(row["ordinal"]))
        if row["check_name"] not in names:
            names.append(row["check_name"])
    return blocked, names


async def _enqueue(candidate: dict[str, Any]) -> str:
    async with AsyncSessionLocal() as db:
        svc = PipelineRunService(
            run_repo=PipelineRunRepository(db),
            pipe_repo=PipelineRepository(db),
            conn_repo=ConnectionRepository(db),
            table_repo=PipelineTableRepository(db),
            table_run_repo=PipelineTableRunRepository(db),
        )
        try:
            # Reload only what is behind. A pipeline whose other tables landed
            # must not pay for them again.
            subset = (
                candidate["ordinals"]
                if len(candidate["ordinals"]) < candidate["total_tables"]
                else None
            )
            run = await svc.enqueue(
                UUID(candidate["pipeline_id"]),
                UUID(str(candidate["created_by"])) if candidate["created_by"] else None,
                reason=(
                    f"đối soát dữ liệu (lần {candidate['attempt']}): "
                    f"{len(candidate['ordinals'])} bảng chưa có dữ liệu của "
                    f"lần chạy {candidate['occurrence'][:16]}"
                ),
                triggered_by=_TRIGGERED_BY,
                table_ordinals=subset,
                # The slice that occurrence owed, not the one today's date
                # would cut: a catch-up after midnight reloads yesterday's.
                scheduled_occurrence=candidate["occurrence"],
            )
            await db.commit()
            return str(run.id)
        finally:
            await svc.aclose()


async def _run() -> dict[str, int]:
    summary = {"behind": 0, "launched": 0, "deferred": 0, "errors": 0}
    if not settings.BATCH_FRESHNESS_RECONCILE_ENABLED:
        return summary
    now = datetime.now(ZoneInfo(settings.APP_TIMEZONE))
    candidates = _behind(await _fetch_schedules(), now)
    summary["behind"] = len(candidates)
    if candidates:
        ready, why = await _catalog_ready()
        if not ready:
            # Nothing would load; try again next tick without spending an
            # attempt, and go the moment it answers.
            summary["deferred"] += len(candidates)
            logger.warning(
                "freshness_reconcile_lake_catalog_down",
                behind=len(candidates), reason=why,
                pipelines=[candidate["name"] for candidate in candidates][:12],
            )
            return summary
    for candidate in candidates:
        attempts = await _attempts_since(
            candidate["pipeline_id"], candidate["due_at"]
        )
        if attempts >= settings.BATCH_FRESHNESS_MAX_ATTEMPTS:
            # Out of budget for this occurrence. Stop rather than loop: a gap
            # that survives this many reloads is a real problem and should
            # stand as one.
            logger.error(
                "freshness_reconcile_exhausted",
                pipeline=candidate["name"],
                attempts=attempts,
                tables=candidate["tables"][:12],
            )
            continue
        remaining = _backoff_remaining(
            attempts,
            await _last_attempt_at(candidate["pipeline_id"], candidate["due_at"]),
            now,
        )
        if remaining > timedelta(0):
            summary["deferred"] += 1
            logger.info(
                "freshness_reconcile_backoff",
                pipeline=candidate["name"],
                attempts=attempts,
                wait_minutes=round(remaining.total_seconds() / 60, 1),
            )
            continue
        conditions = await _start_conditions(candidate)
        if conditions:
            if not await _claim_source_probe(candidate):
                summary["deferred"] += 1
                continue
            blocked, waiting = await _unready_ordinals(candidate, conditions)
            ready = [o for o in candidate["ordinals"] if o not in blocked]
            if not ready:
                summary["deferred"] += 1
                logger.info(
                    "freshness_reconcile_source_not_ready",
                    pipeline=candidate["name"], checks=waiting[:6],
                    next_probe_minutes=int(_SOURCE_POLL.total_seconds() // 60),
                )
                continue
            # Tables whose source is ready go now; the rest wait for theirs.
            candidate = {**candidate, "ordinals": ready}
        candidate["attempt"] = attempts + 1
        try:
            run_id = await _enqueue(candidate)
        except (SourceConnectionBusyException,) as exc:
            # Someone else holds the source; try again next tick without
            # spending an attempt.
            summary["deferred"] += 1
            logger.info(
                "freshness_reconcile_deferred",
                pipeline=candidate["name"], reason=str(exc)[:200],
            )
            continue
        except ValidationException as exc:
            summary["deferred"] += 1
            logger.info(
                "freshness_reconcile_refused",
                pipeline=candidate["name"], reason=str(exc)[:200],
            )
            continue
        except Exception as exc:  # noqa: BLE001
            summary["errors"] += 1
            logger.error(
                "freshness_reconcile_error",
                pipeline=candidate["name"], error=str(exc)[:300],
            )
            continue
        summary["launched"] += 1
        logger.warning(
            "freshness_reconcile_launched",
            pipeline=candidate["name"],
            run_id=run_id,
            attempt=candidate["attempt"],
            tables=candidate["tables"][:12],
        )
    return summary


@sensor(
    name="batch_freshness_reconciler",
    minimum_interval_seconds=300,
    default_status=DefaultSensorStatus.RUNNING,
)
def batch_freshness_reconciler(context: SensorEvaluationContext):
    summary = asyncio.run(_run())
    message = (
        f"freshness_reconcile behind={summary['behind']} "
        f"launched={summary['launched']} deferred={summary['deferred']} "
        f"errors={summary['errors']}"
    )
    context.log.info(message)
    return SkipReason(message)
