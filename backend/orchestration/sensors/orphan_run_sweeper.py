"""Orphan run sweeper sensor — 2026-05-22.

Why this exists
---------------
Pipeline runs land in `pipeline_runs` with status='running'. The Dagster
op `ingest_pipeline` is responsible for flipping them to terminal
(success/failed/canceled) via `mark_terminal()`. But the op writes
status with raw asyncpg connections — if PG `max_connections` is
exhausted at the exact moment the terminal write would fire, the op
crashes mid-poll and the row is stuck at 'running' forever (UI shows
endless spinner; alerts never fire; success_rate stays at 0%).

That actually happened on 2026-05-22: a SeaTunnel JDBC source +
Iceberg JDBC catalog leak (no longer possible post-2026-05-26 REST
cutover — catalog HTTP, no PG pool to leak) filled the platform PG
pool, the polling op lost its connection, and Run #1 sat at 'running'
for 24+ min until
manual intervention. The `ingest_pipeline` op now has an outer
try/except that retries `mark_terminal()` 3× with backoff — but in a
truly hostile failure (PG down, process killed, OOM, container kill,
etc.) even that won't write. This sensor is the last-resort safety
net.

Behavior
--------
Every 5 minutes:
  1. Find `pipeline_runs` stuck in a non-terminal status:
       * status='running' + heartbeat stale >10 min + age >15 min
         (op ingest update heartbeat_at ~30s khi sống — stale = chết thật)
       * status='running' + heartbeat NULL (run pre-088) + age >60 min
       * status='waiting_source' AND started_at < NOW() - 15 min
       * [2026-06-23] status IN ('canceling','pending','queued') AND
         COALESCE(started_at, created_at) < NOW() - 30 min — job Dagster chết
         mà không có asset-loop flip; 3 status này nằm trong
         _IN_FLIGHT_TRIGGER_STATUSES nên kẹt = chặn trigger vĩnh viễn (sự cố
         TEST_BATCH_2 kẹt 'canceling' 4.8h). Luồng thường được service đối
         soát Dagster ngay khi trigger/cancel — đây chỉ là mạng an toàn cuối.
  2. [088] Best-effort STOP các SeaTunnel job của orphan (job không chủ
     vẫn chạy trên cluster + giữ connection nguồn — b4c38dcd đốt thêm 1h).
  3. For each, flip parent + all per-table rows to status='failed'
     with error_message='Orphaned (sweeper) — process likely died...'.
  4. Log one event per orphan + sensor summary.

[088 / 2026-06-11] Sweep theo TUỔI bị thay bằng LIVENESS cho status
'running': sự cố b4c38dcd — batch hợp lệ 2h13' bị reap ở phút 60 trong khi
op còn sống (treo trong finalize). Heartbeat tươi → không reap dù chạy bao
lâu (cap thật = SEATUNNEL_JOB_TIMEOUT_SEC 6h nằm trong chính op, kèm stop
job). `waiting_source` threshold giữ 15 min (readiness op poll-deadline
~10 min; op đó chưa có heartbeat).

QUY TẮC (memory: feedback_dagster_sensor_engine_per_tick.md)
-------------------------------------------------------------
- KHÔNG `from __future__ import annotations` — Dagster 1.8 strict
  context-hint validator rejects stringified `SensorEvaluationContext`.
- Fresh engine + dispose per tick — global pool dies on Dagster
  sensor re-evaluations because the daemon recycles its asyncio loop.
- Per-orphan failure: log + continue, never raise out of evaluate.
"""
import asyncio
import re
import time
from typing import Any, Optional

import structlog
from dagster import (
    DagsterRunStatus,
    DefaultSensorStatus,
    RunsFilter,
    SensorEvaluationContext,
    SkipReason,
    sensor,
)
from sqlalchemy import bindparam, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.config import settings

logger = structlog.get_logger(__name__)

# Platform terminal statuses of pipeline_runs. If a
# Dagster run still shows in-progress but its backing platform row is one
# of these, the Dagster run is a definite zombie holding a coordinator slot.
_TERMINAL_PLATFORM_STATUSES = frozenset(
    {"success", "failed", "canceled", "cancelled", "error", "partial_success"}
)

# A Dagster in-progress run with NO non-terminal platform row backing it is
# reaped only after this generous age, to avoid killing a legit job whose
# platform row simply isn't tracked (2× ORPHAN_THRESHOLD_MIN).
DAGSTER_ZOMBIE_NO_BACKING_MIN = 120

# [088 / 2026-06-11 liveness] Sự cố b4c38dcd: batch hợp lệ 2h13' bị reap ở
# phút 60 vì sweep theo TUỔI. Giờ run có heartbeat (op ingest update ~30s)
# được sweep theo LIVENESS: heartbeat stale >10' + tuổi >15' = op chết thật
# (phát hiện nhanh hơn 60' cũ); heartbeat tươi = sống, KHÔNG reap dù chạy
# bao lâu (cap thật là SEATUNNEL_JOB_TIMEOUT_SEC=6h trong chính op).
HEARTBEAT_STALE_MIN = 10
RUNNING_MIN_AGE_MIN = 15

# 60 min — fallback cho run KHÔNG có heartbeat (đang chạy lúc deploy 088 /
# transform op chưa có heartbeat). Giữ nguyên hành vi cũ cho nhóm này.
ORPHAN_THRESHOLD_MIN = 60

# 15 min — readiness poll aggregate timeout default = 10 min (chosen from
# `max(timeout_seconds) = 600s` in seeded checks); 5-min buffer to avoid
# racing against a legitimately-polling readiness op. Used for runs stuck
# at 'waiting_source' (separate threshold because the source-readiness op
# is NOT bounded by SEATUNNEL_JOB_TIMEOUT_SEC).
WAITING_SOURCE_THRESHOLD_MIN = 15

# [2026-06-23] 30 min — fallback cho run kẹt ở 'canceling'/'pending'/'queued'.
# Đây là root-cause TEST_BATCH_2: cancel sau khi job Dagster đã chết → run kẹt
# 'canceling' 4.8h vì asset-loop không còn để flip, mà 3 status này KHÔNG nằm
# trong predicate cũ (chỉ 'running'/'waiting_source') → KHÔNG bao giờ được reap
# và chặn trigger vĩnh viễn (cả 3 nằm trong _IN_FLIGHT_TRIGGER_STATUSES). Luồng
# bình thường được đối soát Dagster ngay khi user trigger/cancel (service layer);
# sweeper là mạng an toàn cuối khi không ai trigger + Dagster API không tới được.
# 30': cancel/launch lành mạnh xong trong vài giây→phút; >30' = chết thật. Dùng
# COALESCE(started_at, created_at) vì pending/queued có thể chưa có started_at.
STUCK_INFLIGHT_THRESHOLD_MIN = 30

# [SS fork 2026-08-07] Cancel-specific threshold: 5 phút thay vì 30. Cancel
# bình thường xong <2 phút (backend gửi stop-job vào SeaTunnel + Zeta shutdown
# task). Nếu quá 5 phút mà status vẫn 'canceling' → chắc chắn op ingest DEAD
# (restart Dagster khi run active / OOM / crash) → reap ngay để UI unblock.
# UX: user click Cancel không phải chờ 30 phút thấy status flip. Pending/queued
# giữ 30 min (submission queue có thể chậm hợp lệ).
STUCK_CANCELING_THRESHOLD_MIN = 5

# NOTE: `make_interval(mins => :m)` (NOT `(:m || ' minutes')::interval`).
# asyncpg refuses the `||` form because it won't auto-cast int → text,
# and using `:m::text` is fragile under SQLAlchemy parameter rendering.
# `make_interval` takes a bare integer arg and is the canonical Postgres
# idiom here.
_SWEEP_SQL = """
WITH orphans AS (
    -- Two non-terminal statuses both need sweeping:
    --   * 'running'        — ingest_pipeline op crashed before mark_terminal
    --   * 'waiting_source' — source_readiness_check op crashed before flip
    --
    -- [088 / 2026-06-11 liveness] 'running' giờ sweep theo HEARTBEAT:
    --   * heartbeat tươi → SỐNG, không reap dù chạy bao lâu (fix b4c38dcd:
    --     batch 2h13' hợp lệ bị reap ở phút 60);
    --   * heartbeat stale >:hb_stale phút + tuổi >:running_min_age → op
    --     chết thật, reap (nhanh hơn 60' cũ);
    --   * heartbeat NULL (run pre-088) → fallback tuổi :running_thr như cũ.
    SELECT pr.id, pr.status AS orig_status,
           CASE
               WHEN pr.status = 'waiting_source' THEN :waiting_label
               WHEN pr.status IN ('canceling','pending','queued')
                    THEN :stuck_label
               WHEN pr.heartbeat_at IS NOT NULL THEN :hb_label
               ELSE :running_label
           END AS thr_label
    FROM pipeline_runs pr
    JOIN pipelines p ON p.id = pr.pipeline_id
    WHERE (
            (pr.status = 'running' AND pr.heartbeat_at IS NOT NULL
             AND pr.heartbeat_at < NOW() - make_interval(mins => :hb_stale)
             AND pr.started_at < NOW() - make_interval(mins => :running_min_age))
        OR  (pr.status = 'running' AND pr.heartbeat_at IS NULL
             AND pr.started_at < NOW() - make_interval(mins => :running_thr))
        OR  (pr.status = 'waiting_source'
             AND pr.started_at < NOW() - make_interval(mins => :waiting_thr))
        -- [SS fork 2026-08-07] canceling tách riêng threshold ngắn (5 phút).
        -- Cancel healthy xong <2 phút; quá 5 phút = op ingest DEAD. UX yêu cầu
        -- user không phải chờ 30 phút để status flip khỏi 'canceling'. Pending/
        -- queued giữ 30 min (submission queue chậm hợp lệ).
        OR  (pr.status = 'canceling'
             AND COALESCE(pr.started_at, pr.created_at)
                 < NOW() - make_interval(mins => :cancel_thr))
        -- A queued run whose dispatcher is waiting for its source to be
        -- released touches heartbeat_at on every retry (up to 90 minutes,
        -- pipeline_trigger._SOURCE_BUSY_*). Judged by creation time alone it
        -- was reaped at 30 minutes, and the dispatcher, finding it failed,
        -- then dropped that day's load without a word.
        --
        -- [2026-12-11] Nor while Dagster still holds the run's job in its
        -- queue: a queued job is waiting for a slot, not dead, and it touches
        -- nothing until it starts. On 11/12 (sibling deployment) a jammed
        -- queue kept two daily loads' jobs waiting over 30 minutes and they
        -- were reaped here — the day's load lost to a queue. `:dagster_known`
        -- is false when the queue could not be read: this branch then waits
        -- for the next tick rather than reaping blind.
        OR  (pr.status IN ('pending','queued')
             AND COALESCE(pr.heartbeat_at, pr.started_at, pr.created_at)
                 < NOW() - make_interval(mins => :stuck_thr)
             AND CAST(:dagster_known AS boolean)
             AND NOT (pr.id::text = ANY(CAST(:queued_run_ids AS text[]))
                      OR COALESCE(pr.dagster_run_id, '')
                         = ANY(CAST(:queued_dagster_ids AS text[]))))
          )
),
parent_upd AS (
    UPDATE pipeline_runs r
    SET status = 'failed',
        finished_at = NOW(),
        duration_seconds = EXTRACT(EPOCH FROM (NOW() - r.started_at))::int,
        error_message = COALESCE(r.error_message, '')
            || CASE WHEN r.error_message IS NULL OR r.error_message=''
                    THEN '' ELSE E'\\n' END
            || 'Orphaned by sweeper (status=' || o.orig_status
            || ', ' || o.thr_label
            || ' — process likely died before terminal write).',
        -- A run whose process died never reached its terminal hook, so it
        -- never told the team chat. Open the ledger the repair sensor replays.
        -- Not for a stuck cancel: somebody asked for that run to stop.
        metadata = CASE WHEN o.orig_status = 'canceling' THEN r.metadata
            ELSE COALESCE(r.metadata, '{}'::jsonb) || jsonb_build_object(
                'batch_telegram', COALESCE(r.metadata->'batch_telegram',
                    jsonb_build_object('version', 1, 'status', 'pending', 'attempts', 0)))
            END
    FROM orphans o
    WHERE r.id = o.id
    RETURNING r.id
)
SELECT id FROM parent_upd
"""

# [088] Sau khi reap: best-effort STOP các SeaTunnel job của orphan — trước
# đây reap bỏ mặc job chạy tiếp trên cluster (b4c38dcd đốt nguồn thêm 1h+
# sau khi run đã bị đánh failed).
#
# Reads both places the id can live. `pipeline_table_runs` is written at
# submit time, but a run that died before submit completed may only have the
# id in `pipeline_runs.metadata`, and a legacy run may have neither. Missing
# both is what let a job outlive its run and corrupt the next one's target.
_ORPHAN_JOB_IDS_SQL = text(
    """
    SELECT DISTINCT seatunnel_job_id FROM (
        SELECT seatunnel_job_id
        FROM pipeline_table_runs
        WHERE run_id IN :run_ids AND seatunnel_job_id IS NOT NULL
        UNION
        SELECT metadata->>'seatunnel_job_id'
        FROM pipeline_runs
        WHERE id IN :run_ids
          AND metadata->>'seatunnel_job_id' IS NOT NULL
    ) ids
    WHERE seatunnel_job_id IS NOT NULL
    """
).bindparams(bindparam("run_ids", expanding=True))

# asyncpg + SQLAlchemy text param can't bind `:param::uuid[]` (postfix
# cast on a list bind). Use expanding bindparam → IN (uuid1, uuid2, …).
_SWEEP_TABLES_SQL = text(
    """
    UPDATE pipeline_table_runs
    SET status = 'failed',
        finished_at = NOW(),
        error_message = COALESCE(error_message, 'Orphaned (parent run failed)')
    WHERE run_id IN :run_ids
      AND status NOT IN ('success','failed','partial_success','canceled')
    """
).bindparams(bindparam("run_ids", expanding=True))

_SWEEP_BATCH_REFRESH_SQL = text(
    """
    UPDATE batch_table_refresh_states
    SET state='failed', state_changed_at=NOW(), active_run_id=NULL,
        error_message=COALESCE(
            error_message,
            'Orphaned: full-load worker died before target became READY'
        )
    WHERE active_run_id IN :run_ids
    """
).bindparams(bindparam("run_ids", expanding=True))

# Snapshot SSH does not create pipeline_table_runs. Its operator-facing state
# lives in snapshot_instances/snapshot_files, so a true orphan must terminate
# those rows in the same transaction as pipeline_runs. Matching metadata.run_id
# prevents an older orphan from touching a newer retry of the same snapshot.
_SWEEP_SNAPSHOT_FILES_SQL = text(
    """
    UPDATE snapshot_files sf
    SET state='load_failed',
        error_message=COALESCE(
            NULLIF(sf.error_message, ''),
            'Worker dừng trước khi ghi trạng thái cuối; run đã được sweeper đánh dấu thất bại'
        ),
        metadata=COALESCE(sf.metadata, '{}'::jsonb)
            || jsonb_build_object('phase', 'orphaned', 'recovered_by', 'orphan_run_sweeper'),
        updated_at=NOW()
    FROM snapshot_instances si, pipeline_runs pr
    WHERE sf.snapshot_id=si.id
      AND pr.id IN :run_ids
      AND si.pipeline_id=pr.pipeline_id
      AND si.metadata->>'run_id'=pr.id::text
      AND sf.state='loading'
    """
).bindparams(bindparam("run_ids", expanding=True))

_SWEEP_SNAPSHOTS_SQL = text(
    """
    UPDATE snapshot_instances si
    SET state='gold_failed',
        completed_at=NOW(),
        metadata=COALESCE(si.metadata, '{}'::jsonb)
            || jsonb_build_object(
                'error', 'Worker dừng trước khi ghi trạng thái cuối; run đã được sweeper đánh dấu thất bại',
                'recovered_by', 'orphan_run_sweeper'
            ),
        updated_at=NOW()
    FROM pipeline_runs pr
    WHERE pr.id IN :run_ids
      AND si.pipeline_id=pr.pipeline_id
      AND si.metadata->>'run_id'=pr.id::text
      AND si.state='gold_running'
    """
).bindparams(bindparam("run_ids", expanding=True))

_SNAPSHOT_TABLES_PRESENT_SQL = text(
    "SELECT to_regclass('snapshot_files') IS NOT NULL "
    "AND to_regclass('snapshot_instances') IS NOT NULL"
)


def _merge_platform_status(current, incoming):
    """Any live child/parent keeps its shared Dagster job alive."""
    if current is not None and current not in _TERMINAL_PLATFORM_STATUSES:
        return current
    return incoming


async def _classify_dagster_runs(run_ids: list) -> dict:
    """Map each Dagster run_id → its backing platform run status (from
    pipeline_runs). run_ids absent from the table are simply not in the
    returned dict. Fresh engine per call (Dagster sensor
    loop recycling — see module docstring)."""
    if not run_ids:
        return {}
    engine = create_async_engine(
        settings.DATABASE_URL, pool_size=2, max_overflow=0, pool_pre_ping=True,
    )
    Session = async_sessionmaker(engine, expire_on_commit=False)
    out: dict = {}
    try:
        q = text(
            """
            SELECT dagster_run_id, status FROM pipeline_runs
              WHERE dagster_run_id IN :ids
            """
        ).bindparams(bindparam("ids", expanding=True))
        async with Session() as session:
            res = await session.execute(q, {"ids": run_ids})
            for rid, status in res.fetchall():
                if rid:
                    out[rid] = _merge_platform_status(out.get(rid), status)
    finally:
        await engine.dispose()
    return out


_BATCH_RUN_JOB_RE = re.compile(
    r"^dp_pipeline_[0-9a-f]{8}_([0-9a-f]{8})(?:_.*)?$"
)


def _run_named_job_ids(running: list, run_ids: list) -> list[str]:
    """All running batch SeaTunnel jobs belonging to `run_ids` by jobName
    (`dp_pipeline_<pipe8>_<run8>`, `_w<n>`, `_p<k>`, `_w<n>_p<k>`).

    Catches jobs whose `seatunnel_job_id` was never persisted in DB (e.g.
    worker died right after submit or hit `BATCH_SUBMIT_UNCONFIRMED`).
    """
    run8s = {str(r)[:8].lower() for r in run_ids or [] if r}
    if not run8s:
        return []
    out: list[str] = []
    for job in running or []:
        name = str(job.get("jobName") or "")
        jid = str(job.get("jobId") or "").strip()
        if not jid:
            continue
        m = _BATCH_RUN_JOB_RE.match(name)
        if m and m.group(1) in run8s:
            out.append(jid)
    return out


async def _stop_seatunnel_jobs(job_ids: list, run_ids: Optional[list] = None) -> int:
    """[088] Best-effort stop SeaTunnel jobs của các run vừa reap — job
    không chủ vẫn ăn tài nguyên cluster + giữ connection vào nguồn Oracle.
    Idempotent (stop_job nuốt 4xx khi job đã terminal). Không bao giờ raise.

    ``run_ids`` also stops any running job for those runs found by name
    (`dp_pipeline_<pipe8>_<run8>*`, including multi-wave jobs).
    """
    if not job_ids and not run_ids:
        return 0
    from app.integrations.seatunnel_client import SeaTunnelClient

    stopped = 0
    try:
        async with SeaTunnelClient() as client:
            if run_ids:
                try:
                    named = _run_named_job_ids(await client.list_running_jobs(), run_ids)
                except Exception as exc:  # noqa: BLE001
                    logger.warning("orphan_named_job_lookup_failed", error=str(exc)[:150])
                    named = []
                job_ids = list(dict.fromkeys([str(j) for j in job_ids or []] + named))
            for jid in job_ids:
                try:
                    await client.stop_job(str(jid))
                    stopped += 1
                    logger.warning(
                        "orphan_seatunnel_job_stopped", job_id=str(jid)
                    )
                except Exception as exc:  # noqa: BLE001
                    logger.warning(
                        "orphan_seatunnel_stop_failed",
                        job_id=str(jid),
                        error=str(exc)[:150],
                    )
    except Exception as exc:  # noqa: BLE001 — client init/network
        logger.warning("orphan_seatunnel_client_failed", error=str(exc)[:150])
    return stopped


# Dagster statuses of a job that is waiting to start, not running: it has no
# worker yet, so it cannot have died, and the coordinator will start it (or
# fail it, which makes it terminal). STARTED is judged by heartbeat as before.
_QUEUED_DAGSTER_STATUSES = (
    DagsterRunStatus.QUEUED,
    DagsterRunStatus.NOT_STARTED,
    DagsterRunStatus.STARTING,
)
# Ops whose config names the platform run (dispatch and ingest jobs).
_RUN_ID_CONFIG_OPS = (
    "dispatch_pipeline_trigger", "source_readiness_check", "ingest_pipeline",
)


def _queued_platform_runs(instance) -> Optional[tuple[list[str], list[str]]]:
    """Platform runs whose Dagster job is still waiting in the run queue.

    Returns ``(platform run ids, Dagster run ids)``, or None when the queue
    cannot be read. A queued job names its platform run in one of three
    places: the `pipeline_run_id` tag (API dispatch, ingest), its op config
    (scheduler dispatch, ingest), or its run key, from which the scheduler
    derives the run's id. The run's own `dagster_run_id` is matched too.
    """
    from uuid import NAMESPACE_URL, uuid5

    try:
        records = instance.get_run_records(
            filters=RunsFilter(statuses=list(_QUEUED_DAGSTER_STATUSES))
        )
    except Exception as exc:  # noqa: BLE001
        logger.error("orphan_sweeper_queue_read_failed", error=str(exc)[:300])
        return None
    platform_ids: set[str] = set()
    dagster_ids: set[str] = set()
    for rec in records:
        run = rec.dagster_run
        dagster_ids.add(run.run_id)
        tags = run.tags or {}
        if tags.get("pipeline_run_id"):
            platform_ids.add(str(tags["pipeline_run_id"]))
        if tags.get("dagster/run_key"):
            platform_ids.add(str(uuid5(NAMESPACE_URL, tags["dagster/run_key"])))
        ops = (run.run_config or {}).get("ops") or {}
        for op_name in _RUN_ID_CONFIG_OPS:
            value = ((ops.get(op_name) or {}).get("config") or {}).get("pipeline_run_id")
            if value:
                platform_ids.add(str(value))
    return sorted(platform_ids), sorted(dagster_ids)


async def _sweep_once(
    queued: Optional[tuple[list[str], list[str]]] = None,
) -> dict[str, int]:
    """One sweep. ``queued`` is `_queued_platform_runs`' answer; None (queue
    unreadable) leaves queued/pending runs alone this tick."""
    summary = {
        "orphans_found": 0,
        "tables_reconciled": 0,
        "snapshot_files_reconciled": 0,
        "snapshots_reconciled": 0,
        "jobs_stopped": 0,
        "errors": 0,
    }
    engine = create_async_engine(
        settings.DATABASE_URL,
        pool_size=2,
        max_overflow=0,
        pool_pre_ping=True,
    )
    Session = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with Session() as session:
            try:
                result = await session.execute(
                    text(_SWEEP_SQL),
                    {
                        "running_thr": ORPHAN_THRESHOLD_MIN,
                        "waiting_thr": WAITING_SOURCE_THRESHOLD_MIN,
                        "hb_stale": HEARTBEAT_STALE_MIN,
                        "running_min_age": RUNNING_MIN_AGE_MIN,
                        "stuck_thr": STUCK_INFLIGHT_THRESHOLD_MIN,
                        "cancel_thr": STUCK_CANCELING_THRESHOLD_MIN,
                        "hb_label": (
                            f"heartbeat stale >{HEARTBEAT_STALE_MIN} min"
                        ),
                        "running_label": (
                            f"no terminal status after "
                            f"{ORPHAN_THRESHOLD_MIN} min"
                        ),
                        "waiting_label": (
                            f"no terminal status after "
                            f"{WAITING_SOURCE_THRESHOLD_MIN} min"
                        ),
                        "stuck_label": (
                            f"stuck in-flight >{STUCK_INFLIGHT_THRESHOLD_MIN} "
                            "min (orchestrator died before terminal write)"
                        ),
                        "dagster_known": queued is not None,
                        "queued_run_ids": list(queued[0]) if queued else [],
                        "queued_dagster_ids": list(queued[1]) if queued else [],
                    },
                )
                orphan_ids = [row[0] for row in result.fetchall()]
                summary["orphans_found"] = len(orphan_ids)
                if orphan_ids:
                    # [088] Stop SeaTunnel jobs của orphan TRƯỚC khi update
                    # table_runs (query đọc seatunnel_job_id từ chính bảng đó).
                    try:
                        job_res = await session.execute(
                            _ORPHAN_JOB_IDS_SQL, {"run_ids": orphan_ids}
                        )
                        job_ids = [r[0] for r in job_res.fetchall()]
                    except Exception as exc:  # noqa: BLE001
                        logger.warning(
                            "orphan_job_lookup_failed", error=str(exc)
                        )
                        job_ids = []
                    summary["jobs_stopped"] = await _stop_seatunnel_jobs(
                        job_ids, run_ids=[str(r) for r in orphan_ids]
                    )
                    tbl_res = await session.execute(
                        _SWEEP_TABLES_SQL, {"run_ids": orphan_ids}
                    )
                    summary["tables_reconciled"] = tbl_res.rowcount or 0
                    await session.execute(
                        _SWEEP_BATCH_REFRESH_SQL, {"run_ids": orphan_ids}
                    )
                    # Snapshot tables exist only where the snapshot (HRM SSH)
                    # feature was migrated. On the Iceberg lake they do not,
                    # and one UPDATE against a missing relation aborted the
                    # whole sweep: a killed run stayed 'running' for good and
                    # blocked every later trigger of its pipeline (25/09).
                    if await session.scalar(_SNAPSHOT_TABLES_PRESENT_SQL):
                        snapshot_file_res = await session.execute(
                            _SWEEP_SNAPSHOT_FILES_SQL, {"run_ids": orphan_ids}
                        )
                        summary["snapshot_files_reconciled"] = (
                            snapshot_file_res.rowcount or 0
                        )
                        snapshot_res = await session.execute(
                            _SWEEP_SNAPSHOTS_SQL, {"run_ids": orphan_ids}
                        )
                        summary["snapshots_reconciled"] = snapshot_res.rowcount or 0
                    for rid in orphan_ids:
                        logger.warning(
                            "orphan_run_swept",
                            run_id=str(rid),
                            heartbeat_stale_min=HEARTBEAT_STALE_MIN,
                            running_threshold_min=ORPHAN_THRESHOLD_MIN,
                            waiting_threshold_min=WAITING_SOURCE_THRESHOLD_MIN,
                        )

                await session.commit()
            except Exception as exc:  # noqa: BLE001
                summary["errors"] += 1
                logger.error("orphan_run_sweeper_failed", error=str(exc))
                try:
                    await session.rollback()
                except Exception:  # noqa: BLE001
                    pass
    finally:
        await engine.dispose()
    return summary


def _reap_dagster_zombies(context: SensorEvaluationContext) -> int:
    """Free QueuedRunCoordinator slots held by zombie Dagster runs.

    DefaultRunLauncher has no run-worker health check, so a run whose
    subprocess died (OOM, container restart, autoheal) stays STARTED
    forever and permanently occupies one of the N concurrency slots —
    once all slots are zombies, ALL scheduling silently halts (2026-05-29
    11h outage). We reap an in-progress Dagster run when:
      * its backing platform row (pipeline_runs, matched by
        dagster_run_id) is already TERMINAL — unambiguous zombie; OR
      * it has NO non-terminal backing row AND is older than
        DAGSTER_ZOMBIE_NO_BACKING_MIN.
    Reap = `report_run_canceled` (writes terminal status → frees the slot).
    Best-effort per-run; never raises out of the sensor.
    """
    instance = context.instance
    try:
        records = instance.get_run_records(
            filters=RunsFilter(
                statuses=[DagsterRunStatus.STARTED, DagsterRunStatus.STARTING]
            )
        )
    except Exception as exc:  # noqa: BLE001
        logger.error("dagster_reap_list_failed", error=str(exc))
        return 0
    if not records:
        return 0

    now = time.time()
    ages_min = {}
    for rec in records:
        try:
            created = rec.create_timestamp.timestamp()
        except Exception:  # noqa: BLE001
            created = now
        ages_min[rec.dagster_run.run_id] = (now - created) / 60.0

    run_ids = [rec.dagster_run.run_id for rec in records]
    try:
        status_map = asyncio.run(_classify_dagster_runs(run_ids))
    except Exception as exc:  # noqa: BLE001
        logger.error("dagster_reap_classify_failed", error=str(exc))
        return 0

    reaped = 0
    for rec in records:
        run = rec.dagster_run
        platform_status = status_map.get(run.run_id)
        age_min = ages_min.get(run.run_id, 0.0)
        is_zombie = (
            (platform_status in _TERMINAL_PLATFORM_STATUSES)
            or (platform_status is None
                and age_min > DAGSTER_ZOMBIE_NO_BACKING_MIN)
        )
        if not is_zombie:
            continue
        try:
            instance.report_run_canceled(
                run,
                message=(
                    "Reaped by orphan_run_sweeper — run worker dead "
                    f"(platform_status={platform_status}, "
                    f"age={age_min:.0f}m). Freeing concurrency slot."
                ),
            )
            reaped += 1
            logger.warning(
                "dagster_zombie_reaped",
                run_id=run.run_id,
                platform_status=platform_status,
                age_min=round(age_min, 1),
            )
        except Exception as exc:  # noqa: BLE001
            logger.error(
                "dagster_reap_failed", run_id=run.run_id, error=str(exc)
            )
    return reaped


@sensor(
    minimum_interval_seconds=300,  # 5 min
    default_status=DefaultSensorStatus.RUNNING,
    name="orphan_run_sweeper",
)
def orphan_run_sweeper(context: SensorEvaluationContext):
    """Last-resort: reconcile pipeline_runs stuck at 'running' past
    the orphan threshold.
    """
    try:
        summary: dict[str, Any] = asyncio.run(
            _sweep_once(_queued_platform_runs(context.instance))
        )
    except Exception as exc:  # noqa: BLE001
        context.log.error(f"orphan_run_sweeper fatal: {exc}")
        return SkipReason(f"sweeper error: {exc}")

    # Reap zombie Dagster runs that hold QueuedRunCoordinator slots. Done
    # AFTER the DB sweep so a just-failed pipeline_run's terminal status is
    # visible to the classification query → its Dagster run is reaped the
    # same tick. Uses context.instance (sync) — kept out of _sweep_once.
    try:
        summary["dagster_reaped"] = _reap_dagster_zombies(context)
    except Exception as exc:  # noqa: BLE001
        context.log.error(f"dagster zombie reap failed: {exc}")
        summary["dagster_reaped"] = 0

    context.log.info(
        f"orphan_run_sweeper orphans={summary['orphans_found']} "
        f"tables_reconciled={summary['tables_reconciled']} "
        f"snapshot_files_reconciled={summary['snapshot_files_reconciled']} "
        f"snapshots_reconciled={summary['snapshots_reconciled']} "
        f"jobs_stopped={summary.get('jobs_stopped', 0)} "
        f"dagster_reaped={summary['dagster_reaped']} "
        f"errors={summary['errors']}"
    )
    return SkipReason(
        f"orphans={summary['orphans_found']} "
        f"dagster_reaped={summary['dagster_reaped']}"
    )
