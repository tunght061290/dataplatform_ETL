"""Orphan batch SeaTunnel job reaper — 2026-12-02.

Why this exists
---------------
Observed live on 2026-12-02 (`BSS_DAILY_FULLLOAD_QLSC_V_CEM` #180, #187, #188):
  1. The Dagster op submits a batch job to SeaTunnel. Under Oracle load,
     SeaTunnel's synchronous `OracleCatalog.getTable()` metadata probe across
     8 partition blocks took 165–245s, exceeding the client HTTP submit timeout.
  2. The worker timed out with `BATCH_SUBMIT_UNCONFIRMED` and marked
     `pipeline_runs.status = 'failed'` (with `seatunnel_job_id = NULL`).
  3. Minutes later, SeaTunnel finished parsing and started the job anyway.
  4. `orphan_run_sweeper` only scans non-terminal `pipeline_runs`, and
     `cdc_orphan_job_reaper` only scans CDC prefixes (`cdc_`, `bulk-`). Even
     `_fence_stale_pipeline_jobs` on the next run missed it when the delayed
     job appeared a few seconds *after* the next run passed its pre-submit
     fence — leaving an orphan job running side by side and burning 8 Oracle
     source sessions.

Solution (60s safety net)
-------------------------
Every 60s, scan SeaTunnel `/hazelcast/rest/maps/running-jobs` in reverse for
batch jobs matching `dp_pipeline_<pipe8>_<run8>[_w<n>][_p<k>]` and verify their
owning `pipeline_runs` row in Postgres:

  * Active run (`running`, `queued`, `pending`, `waiting_source`, `canceling`):
    NEVER stop — *unless* this exact `jobName` was explicitly stamped in
    `metadata->'abandoned_seatunnel_jobs'` (multi-table run where one table's
    submit timed out while sibling tables are still running).
  * Terminal run (`failed`, `canceled`, `cancelled`, `error`, `success`,
    `partial_success`) finished at least `TERMINAL_GRACE_SEC` (15s) ago:
    stop immediately (no submit-vs-commit race exists because `pipeline_runs`
    is created non-terminal before submit and only flips terminal once the
    worker is done with the run).
  * No matching `pipeline_runs` row at all (e.g. deleted pipeline):
    2-strike rule — only stop when seen missing on 2 consecutive ticks.

Safety guarantees:
  * Strict regex: never touches CDC (`cdc_*`, `bulk-*`), resync (`resync-*`),
    or ad-hoc jobs.
  * Skips already-terminal / stopping SeaTunnel states (`FINISHED`, `FAILED`,
    `CANCELED`, `CANCELING`, `FAILING`, `SAVEPOINT_DONE`).
  * Uses `list_running_jobs(strict=True)`: on SeaTunnel API failure, skips tick
    without mutating 2-strike state.
  * Server-side `NOW() - finished_at` in Postgres avoids container clock skew.

Dagster 1.8 rules:
  * NO `from __future__ import annotations`.
  * Fresh SQLAlchemy async engine + `dispose()` per tick.
  * Never raises out of sensor evaluation.
"""
import asyncio
import json
import re
from typing import Any

import structlog
from dagster import DefaultSensorStatus, SensorEvaluationContext, SkipReason, sensor
from sqlalchemy import bindparam, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.config import settings
from app.integrations.seatunnel_client import SeaTunnelClient

logger = structlog.get_logger(__name__)

# Matches every batch jobName emitted by `orchestration.assets.seatunnel`:
#   dp_pipeline_<pipe8>_<run8>
#   dp_pipeline_<pipe8>_<run8>_p<k>
#   dp_pipeline_<pipe8>_<run8>_w<n>
#   dp_pipeline_<pipe8>_<run8>_w<n>_p<k>
_BATCH_JOB_NAME_RE = re.compile(
    r"^dp_pipeline_([0-9a-f]{8})_([0-9a-f]{8})(?:_w(\d+))?(?:_p(\d+))?$"
)

_TERMINAL_PLATFORM_STATUSES = frozenset(
    {"success", "failed", "canceled", "cancelled", "error", "partial_success"}
)

# SeaTunnel jobStatus values that are already terminal or actively tearing down;
# don't issue redundant stop calls on them.
_SEATUNNEL_INACTIVE_STATUSES = frozenset(
    {"FINISHED", "FAILED", "CANCELED", "CANCELLED", "CANCELING", "FAILING", "SAVEPOINT_DONE"}
)

# Short buffer after `pipeline_runs.finished_at` so a job finishing its own
# normal SeaTunnel teardown right after mark_terminal is not needlessly stopped.
TERMINAL_GRACE_SEC = 15.0

# 2-strike memory ONLY for jobs with zero matching `pipeline_runs` rows.
_unknown_orphan_seen_prev: set = set()

_LOOKUP_RUNS_SQL = text(
    """
    SELECT
        LEFT(pipeline_id::text, 8) AS pipe8,
        LEFT(id::text, 8) AS run8,
        status,
        CASE
            WHEN finished_at IS NULL THEN NULL
            ELSE EXTRACT(EPOCH FROM (NOW() - finished_at))
        END AS finished_age_sec,
        metadata->'abandoned_seatunnel_jobs' AS abandoned_jobs
    FROM pipeline_runs
    WHERE LEFT(id::text, 8) IN :run8s
      AND LEFT(pipeline_id::text, 8) IN :pipe8s
    """
).bindparams(
    bindparam("run8s", expanding=True),
    bindparam("pipe8s", expanding=True),
)


def parse_batch_job_name(name: str) -> Any:
    """Return `(pipe8, run8)` for a batch SeaTunnel jobName, else `None`."""
    m = _BATCH_JOB_NAME_RE.match(str(name or ""))
    if not m:
        return None
    return m.group(1), m.group(2)


def _abandoned_map(raw: Any) -> dict:
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str) and raw.strip():
        try:
            parsed = json.loads(raw)
            return parsed if isinstance(parsed, dict) else {}
        except ValueError:
            return {}
    return {}


def classify_running_batch_jobs(
    running_jobs: list,
    db_rows: list,
    unknown_seen_prev: set,
    *,
    terminal_grace_sec: float = TERMINAL_GRACE_SEC,
) -> dict:
    """Pure classifier: split active batch SeaTunnel jobs into reap / grace / keep.

    `db_rows` items are dicts (or mapping-like rows) with keys:
    `pipe8`, `run8`, `status`, `finished_age_sec`, `abandoned_jobs`.
    """
    by_pair: dict = {}
    for row in db_rows or []:
        key = (str(row["pipe8"]).lower(), str(row["run8"]).lower())
        by_pair.setdefault(key, []).append(row)

    to_reap: list = []
    next_unknown_seen: set = set()
    grace_count = 0
    batch_checked = 0

    for job in running_jobs or []:
        jid = str(job.get("jobId") or "").strip()
        name = str(job.get("jobName") or "")
        st_status = str(job.get("jobStatus") or "").upper()
        if not jid or st_status in _SEATUNNEL_INACTIVE_STATUSES:
            continue
        parsed = parse_batch_job_name(name)
        if parsed is None:
            continue
        batch_checked += 1
        pipe8, run8 = parsed
        matched = by_pair.get((pipe8, run8)) or []

        if not matched:
            next_unknown_seen.add(jid)
            if jid in unknown_seen_prev:
                to_reap.append(
                    {
                        "job_id": jid,
                        "job_name": name,
                        "pipe8": pipe8,
                        "run8": run8,
                        "reason": "run_missing_2strike",
                    }
                )
            else:
                grace_count += 1
            continue

        non_terminal = [
            r for r in matched
            if str(r["status"] or "").lower() not in _TERMINAL_PLATFORM_STATUSES
        ]
        if non_terminal:
            # Active run: ONLY reap if every non-terminal matching run explicitly
            # abandoned this exact `jobName` (e.g. submit timeout on 1 table of a
            # multi-table run while sibling tables are still running).
            if all(name in _abandoned_map(r.get("abandoned_jobs")) for r in non_terminal):
                to_reap.append(
                    {
                        "job_id": jid,
                        "job_name": name,
                        "pipe8": pipe8,
                        "run8": run8,
                        "reason": "abandoned_submit",
                    }
                )
            continue

        # Every matching run is terminal. Respect short grace window after
        # `finished_at` to avoid racing normal SeaTunnel teardown.
        ages = [
            float(r["finished_age_sec"])
            for r in matched
            if r.get("finished_age_sec") is not None
        ]
        if ages and min(ages) < terminal_grace_sec:
            grace_count += 1
            continue

        statuses = sorted({str(r["status"] or "").lower() for r in matched})
        to_reap.append(
            {
                "job_id": jid,
                "job_name": name,
                "pipe8": pipe8,
                "run8": run8,
                "reason": f"run_terminal:{','.join(statuses)}",
            }
        )

    return {
        "batch_checked": batch_checked,
        "to_reap": to_reap,
        "grace": grace_count,
        "next_unknown_seen": next_unknown_seen,
    }


async def _reap_once() -> dict:
    global _unknown_orphan_seen_prev
    summary = {
        "running": 0,
        "batch_checked": 0,
        "orphans": 0,
        "reaped": 0,
        "grace": 0,
        "errors": 0,
    }
    engine = create_async_engine(
        settings.DATABASE_URL, pool_size=2, max_overflow=0, pool_pre_ping=True
    )
    Session = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with SeaTunnelClient() as client:
            # strict=True: on REST error, abort tick without resetting 2-strike state.
            jobs = await client.list_running_jobs(strict=True)
            summary["running"] = len(jobs)
            if not jobs:
                _unknown_orphan_seen_prev = set()
                return summary

            pairs = []
            for j in jobs:
                st_status = str(j.get("jobStatus") or "").upper()
                if st_status in _SEATUNNEL_INACTIVE_STATUSES:
                    continue
                parsed = parse_batch_job_name(j.get("jobName") or "")
                if parsed is not None:
                    pairs.append(parsed)
            if not pairs:
                _unknown_orphan_seen_prev = set()
                return summary

            pipe8s = sorted({p[0] for p in pairs})
            run8s = sorted({p[1] for p in pairs})
            async with Session() as session:
                res = await session.execute(
                    _LOOKUP_RUNS_SQL, {"pipe8s": pipe8s, "run8s": run8s}
                )
                db_rows = [dict(row) for row in res.mappings().all()]

            plan = classify_running_batch_jobs(
                jobs, db_rows, _unknown_orphan_seen_prev
            )
            summary["batch_checked"] = plan["batch_checked"]
            summary["orphans"] = len(plan["to_reap"])
            summary["grace"] = plan["grace"]

            stopped_ids: set = set()
            for item in plan["to_reap"]:
                jid = item["job_id"]
                try:
                    await client.stop_job(jid)
                    summary["reaped"] += 1
                    stopped_ids.add(jid)
                    logger.warning(
                        "batch_orphan_seatunnel_job_reaped",
                        job_id=jid,
                        job_name=item["job_name"],
                        reason=item["reason"],
                        pipe8=item["pipe8"],
                        run8=item["run8"],
                    )
                except Exception as exc:  # noqa: BLE001
                    summary["errors"] += 1
                    logger.error(
                        "batch_orphan_seatunnel_reap_failed",
                        job_id=jid,
                        job_name=item["job_name"],
                        reason=item["reason"],
                        error=str(exc)[:200],
                    )
            _unknown_orphan_seen_prev = plan["next_unknown_seen"] - stopped_ids
    finally:
        await engine.dispose()
    return summary


@sensor(
    minimum_interval_seconds=60,
    default_status=DefaultSensorStatus.RUNNING,
    name="batch_orphan_job_reaper",
)
def batch_orphan_job_reaper(context: SensorEvaluationContext):
    """Stop orphan batch SeaTunnel jobs whose owning run is terminal or
    abandoned (60s cadence). Never triggers Dagster runs."""
    try:
        summary = asyncio.run(_reap_once())
    except Exception as exc:  # noqa: BLE001
        logger.error("batch_orphan_reaper_error", error=str(exc))
        return SkipReason(f"reaper error: {exc}")
    if summary["reaped"]:
        return SkipReason(
            f"reaped {summary['reaped']} orphan batch job(s) "
            f"({summary['batch_checked']} batch running, {summary['grace']} in grace)"
        )
    return SkipReason(
        f"no reap ({summary['batch_checked']} batch running, "
        f"{summary['orphans']} orphan, {summary['grace']} in grace)"
    )
