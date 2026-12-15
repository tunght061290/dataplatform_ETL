"""Check the sync flags against the platform's own records, and say what is wrong.

The flags are what other teams wait on, so a wrong one costs more than a late
one. Each finding here was a real defect before it was a check (03/11/2026):

* a scheduled occurrence the scheduler never created a run for
  (BSS_MONTHLY_FULLLOAD 01/11 18:00: its run key was an older run's);
* a past day still waiting on a load nothing attempted;
* a flag still showing a load in progress that has ended;
* a DONE flag whose counts disagree or that holds no rows
  (DBTB_NHANVIEN_CS 02/11: 0 rows, the source had no October yet);
* a run of a scheduled day missing from the history
  (runs refused before their table runs were created);
* the two stores disagreeing, or a store not holding what the records say.

`run_audit` first repairs the window (`repair`: each store is read and sent
only the rows it lacks or holds otherwise), so what remains is what the
records cannot repair. The audit itself only reads.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any, Callable, Iterable, Optional

import asyncpg
import structlog

from app.core.config import settings
from orchestration.assets import _sync_flag as sf

logger = structlog.get_logger(__name__)

# Days back the audit rebuilds and checks: the week a range reload may stand
# in for, and the day before it.
AUDIT_DAYS = 8
# A row written this recently may be mid-way between the two stores.
SETTLE = timedelta(minutes=10)
# A load starts within this of its time, unless a start condition holds it.
START_GRACE = timedelta(minutes=30)
# How long after its cron time the scheduler creates the run.
LEGACY_LAG = timedelta(minutes=10)

COMPARED = ("FLAG_DONE", "STATUS", "ATTEMPTS", "LAST_RUN_ID", "DONE_RUN_ID", "SOURCE_COUNT", "TARGET_COUNT")
HIST_COMPARED = ("DATA_DATE", "STATUS", "FLAG_DONE", "COUNT_MATCH", "ATTEMPT",
                 "SOURCE_COUNT", "LOADED_COUNT", "TARGET_COUNT")
_IN_PROGRESS = ("QUEUED", "RUNNING", "PUBLISHING")
_ENDED = ("success", "partial_success", "failed", "canceled", "cancelled")
# A retry may be of a run by hand; only these say a schedule's time came.
_AUTOMATIC = ("SCHEDULE", "RECONCILE")


@dataclass(frozen=True)
class Finding:
    key: str
    kind: str
    text: str


def _day(value: Any) -> date:
    return value.date() if isinstance(value, datetime) else value


def _norm(value: Any) -> Any:
    if isinstance(value, float) and value == int(value):
        return int(value)
    try:
        from decimal import Decimal

        if isinstance(value, Decimal) and value == int(value):
            return int(value)
    except (TypeError, ValueError):
        pass
    return value


def _quiet(row: dict, cutoff: datetime) -> bool:
    """No attempt in progress or just ended: a run's own write may be on its way.

    Not ``UPDATED_AT``: it says when the row was written, not when its load ended.
    """
    if row.get("STATUS") in _IN_PROGRESS:
        return False
    ended = row.get("LAST_END_TIME")
    return ended is None or ended <= cutoff


def _hist_quiet(row: dict, cutoff: datetime) -> bool:
    if row.get("STATUS") in _IN_PROGRESS:
        return False
    ended = row.get("END_TIME")
    return ended is None or ended <= cutoff


def _hold(has_checks: bool, wait_minutes: Optional[int] = None) -> timedelta:
    """How long after its time a load may still not have started.

    ``wait_minutes`` is the pipeline's own start-condition wait when it has
    one (`readiness_schedule_gate.wait_overrides`). From 06/11/2026 the four
    BI pipelines at 00:00 wait up to 1430'; judged by the default 540', their
    held run was reported as never created, and their tables as never tried,
    every morning at 09:47 (runs created 10:26-18:02).
    """
    if not has_checks:
        return START_GRACE
    minutes = settings.BATCH_READINESS_SCHEDULE_WAIT_MINUTES if wait_minutes is None else wait_minutes
    return timedelta(minutes=minutes) + START_GRACE


def _occurrence_utc(meta: dict) -> Optional[datetime]:
    for value in (meta.get("scheduled_occurrence"), sf._json(meta.get("scheduled_readiness")).get("occurrence")):
        if value:
            try:
                at = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
            except ValueError:
                continue
            at = at if at.tzinfo else at.replace(tzinfo=timezone.utc)
            return at.astimezone(timezone.utc).replace(second=0, microsecond=0)
    return None


def _waiting_spans(runs: Iterable[dict]) -> dict[str, list[tuple[date, datetime, Optional[datetime]]]]:
    """Per pipeline: the day and the span each run the scheduler folds into sat waiting.

    When an occurrence comes while a whole-pipeline scheduled run of the same
    day is still queued with nothing read, the scheduler creates no second run:
    the waiting one starts later and brings the same data
    (`pipeline_scheduler._unstarted_scheduled_run`, from 11/12/2026). The same
    rule is read here from the run's own times. The span ends when the run
    started, read its first row or ended, whichever came first; ``None`` while
    it still waits. 12/12/2026: 110 such occurrences were reported as lost.
    """
    tz = sf._tz()
    spans: dict[str, list[tuple[date, datetime, Optional[datetime]]]] = {}
    for run in runs:
        meta = sf._json(run.get("metadata"))
        request = sf._json(meta.get("trigger_request"))
        # Key present or absent, as the scheduler's `metadata->'k' IS NULL` reads it.
        if (
            run.get("triggered_by") != "schedule"
            or run.get("parent_run_id") is not None
            or run.get("is_retry")
            or "scheduler_run_key" not in meta
            or not meta.get("scheduled_occurrence")
            or "scheduled_readiness" in meta
            or "backfill_campaign_id" in meta
            or "table_ordinals" in request
            or "table_ids" in request
            or run.get("created_at") is None
        ):
            continue
        try:
            occurrence = datetime.fromisoformat(str(meta["scheduled_occurrence"]).replace("Z", "+00:00"))
        except ValueError:
            continue
        occurrence = occurrence if occurrence.tzinfo else occurrence.replace(tzinfo=timezone.utc)
        ends = [t for t in (run.get("started_at"), run.get("data_started_at"), run.get("finished_at")) if t]
        spans.setdefault(str(run["pipeline_id"]), []).append(
            (occurrence.astimezone(tz).date(), run["created_at"], min(ends) if ends else None)
        )
    return spans


def _folded(spans: Iterable[tuple[date, datetime, Optional[datetime]]], fire: datetime) -> bool:
    """Whether a run of the same day was waiting, unstarted, when ``fire`` came."""
    day = fire.astimezone(sf._tz()).date()
    return any(
        run_day == day and created <= fire and (until is None or fire < until)
        for run_day, created, until in spans
    )


def lost_occurrences(pipelines: Iterable[dict], runs: Iterable[dict], since: datetime,
                     now: datetime, deferrable: Optional[Callable[[dict, datetime], bool]] = None,
                     ) -> list[Finding]:
    """Cron times past their start window with no run the scheduler created.

    Judged from the pipeline's last change on, so the cron is the one in force.
    A source set skips the evenings nothing is owed by design and is left to
    the PENDING check. So does an occurrence whose every table the gate may
    leave to another occurrence of the same slice (``deferrable``), and one the
    scheduler folded into a run still waiting to start (``_waiting_spans``).
    """
    from croniter import croniter

    runs = list(runs)
    waiting = _waiting_spans(runs)
    pipelines = list(pipelines)
    crons = {str(p["id"]): p["cron_expression"] for p in pipelines}
    served: dict[str, set[datetime]] = {}
    rescued: dict[tuple[str, datetime], list[dict]] = {}
    for run in runs:
        at = _occurrence_utc(sf._json(run["metadata"]))
        cron = crons.get(str(run["pipeline_id"]))
        if at is None and run["triggered_by"] == "schedule" and cron:
            # Before 27/10/2026 a scheduled run did not record its time. Its
            # key named the next one (the time before that is its own); else
            # it is the cron time it was created just after.
            meta = sf._json(run["metadata"])
            key = str(meta.get("scheduler_run_key") or "")
            prefix = f"pipeline-cron-{run['pipeline_id']}-"
            tz = sf._tz()
            if key.startswith(prefix):
                try:
                    tagged = datetime.fromisoformat(key[len(prefix):].replace("Z", "+00:00"))
                    at = croniter(cron, tagged.astimezone(tz)).get_prev(datetime)
                except ValueError:
                    at = None
            if at is None:
                created = run["created_at"].astimezone(tz)
                prev = croniter(cron, created + timedelta(microseconds=1)).get_prev(datetime)
                at = prev if created - prev <= LEGACY_LAG else None
            if at is not None:
                at = at.astimezone(timezone.utc).replace(second=0, microsecond=0)
        if at is None:
            continue
        if run["triggered_by"] == "schedule":
            served.setdefault(str(run["pipeline_id"]), set()).add(at)
        elif run["triggered_by"] == "reconcile":
            rescued.setdefault((str(run["pipeline_id"]), at), []).append(run)
    out = []
    for p in pipelines:
        start = max(t for t in (since, p["updated_at"], p["created_at"]) if t is not None)
        until = now - _hold(bool(p["has_checks"]), p.get("wait_minutes"))
        tz = sf._tz()
        it = croniter(p["cron_expression"], start.astimezone(tz))
        while True:
            fire = it.get_next(datetime).astimezone(timezone.utc)
            if fire > until:
                break
            if fire in served.get(str(p["id"]), set()):
                continue
            if _folded(waiting.get(str(p["id"]), ()), fire):
                continue
            if deferrable is not None and deferrable(p, fire):
                continue
            saved = rescued.get((str(p["id"]), fire), [])
            rescue = ", ".join(f"#{r['run_number']} {r['status']}" for r in saved) or "không có"
            local = fire.astimezone(tz)
            out.append(Finding(
                key=f"lost:{p['id']}:{fire.isoformat()}", kind="Lượt lịch không được tạo",
                text=f"{p['name']} lượt {local:%d/%m %H:%M} — bộ lập lịch không tạo run; đối soát chạy bù: {rescue}",
            ))
    return out


def flag_findings(flags: Iterable[dict], runs: dict[str, dict], now_local: datetime,
                  has_checks: dict[str, bool], waits: Optional[dict[str, int]] = None,
                  shared: Optional[set[tuple[str, date]]] = None) -> list[Finding]:
    """What each stored flag says that cannot be right.

    ``waits``: the start-condition wait of each pipeline (by name) that has its
    own. ``shared``: table-days whose slice another occurrence of the schedule
    loads too. With its source not ready the gate leaves such a day to the
    next occurrence, or on the last one says the slice was missed (06/11/2026,
    BI_MONTHLY_INCREMENTAL 9-15): no load was owed that day, nothing to report.
    """
    waits = waits or {}
    shared = shared or set()
    # A run still queued (waiting for source readers or a Dagster slot) has no table run yet, so its flag
    # counts no attempt; it is the attempt. 04/11/2026: BSS_MONTHLY_FULLLOAD's 19:00 run waited for the
    # 18:00 load's readers and its five tables were reported as never tried.
    unfinished: dict[str, list[datetime]] = {}
    for run in runs.values():
        created = sf._local(run.get("created_at"))
        if run.get("status") not in _ENDED and created is not None:
            unfinished.setdefault(run.get("pipeline_name") or "", []).append(created)
    out = []
    for r in flags:
        table, day = r["TARGET_TABLE"], _day(r["DATA_DATE"])
        where = f"{table} ngày {day:%d/%m}"
        expected = r.get("EXPECTED_START")
        name = r.get("PIPELINE_NAME") or ""
        if (r["ATTEMPTS"] or 0) == 0 and expected is not None and (table, day) not in shared \
                and expected + _hold(has_checks.get(name, True), waits.get(name)) < now_local \
                and not any(at >= expected - timedelta(minutes=1) for at in unfinished.get(name, [])):
            out.append(Finding(f"waiting:{table}:{day}", "Quá giờ mà chưa có lượt nạp",
                               f"{where} ({r.get('PIPELINE_NAME')}) lịch {expected:%H:%M}, chưa có lượt nào"))
        if r["STATUS"] in _IN_PROGRESS:
            run = runs.get(str(r.get("LAST_RUN_ID")))
            ended = run is not None and run["status"] in _ENDED and run["finished_at"] is not None \
                and sf._local(run["finished_at"]) + SETTLE < now_local
            if ended:
                out.append(Finding(f"stuck:{table}:{day}", "Cờ vẫn báo đang chạy",
                                   f"{where} {r['STATUS']} nhưng run #{run['run_number']} đã {run['status']}"))
        if r["FLAG_DONE"]:
            src, tgt = _norm(r.get("SOURCE_COUNT")), _norm(r.get("TARGET_COUNT"))
            wrong = []
            if r.get("COUNT_MATCH") != 1:
                wrong.append("chưa khớp số dòng")
            if src is not None and tgt is not None and src != tgt:
                wrong.append(f"nguồn {src} ≠ đích {tgt}")
            if tgt == 0 or src == 0:
                wrong.append("0 dòng")
            if not r.get("DONE_RUN_ID"):
                wrong.append("không có run đạt")
            if wrong:
                out.append(Finding(f"done:{table}:{day}", "Cờ đạt sai",
                                   f"{where} FLAG_DONE=1 nhưng {', '.join(wrong)}"))
    return out


def unrecorded_runs(runs: Iterable[dict], hist_run_ids: set[str], owed_pipelines: dict[str, set[date]],
                    days: dict[str, date], cutoff: datetime,
                    owed_tables: Optional[set[tuple[str, date]]] = None) -> list[Finding]:
    """Ended automatic runs of a day their schedule owes, absent from the history.

    A run that loaded tables is judged by them (``owed_tables``): a retry of a
    run by hand of a table added after the day's time owes the flags nothing
    (BSS_DAILY_FULLLOAD_QLSC_VIEWS #161, 09/11/2026). One refused before it
    loaded any is judged by its pipeline's day.
    """
    out = []
    for run in runs:
        rid = str(run["id"])
        if run["triggered_by"] not in ("schedule", "reconcile", "auto_retry") or run["status"] not in _ENDED:
            continue
        if run["status"] == "success" and not run.get("has_tables"):
            continue  # nothing to load (a source set's evening with nothing owed)
        if run["finished_at"] is None or run["finished_at"] > cutoff or rid in hist_run_ids:
            continue
        request = sf._json(sf._json(run["metadata"]).get("trigger_request"))
        if request.get("backfill_from") or request.get("backfill_tables"):
            continue
        day = days.get(rid)
        if day is None or day not in owed_pipelines.get(run["pipeline_name"], set()):
            continue
        loaded = {sf._base(t) for t in (run.get("sink_tables") or []) if t}
        if owed_tables is not None and loaded and not any((t, day) in owed_tables for t in loaded):
            continue
        out.append(Finding(f"unrecorded:{rid}", "Lượt chạy không có trong lịch sử cờ",
                           f"{run['pipeline_name']} run #{run['run_number']} ({run['triggered_by']}, "
                           f"{run['status']}) ngày {day:%d/%m} không có dòng SYNC_FLAG_HIST"))
    return out


def store_findings(name: str, stored: Iterable[dict], other: Iterable[dict], cutoff: datetime) -> list[Finding]:
    """Rows of two copies of SYNC_FLAG that disagree (quiet rows only)."""
    a = {(r["TARGET_TABLE"], _day(r["DATA_DATE"])): r for r in stored}
    b = {(r["TARGET_TABLE"], _day(r["DATA_DATE"])): r for r in other}
    out = []
    for key in sorted(set(a) | set(b), key=lambda k: (k[1], k[0])):
        x, y = a.get(key), b.get(key)
        if (x is not None and not _quiet(x, cutoff)) or (y is not None and not _quiet(y, cutoff)):
            continue
        table, day = key
        if x is None or y is None:
            where = "chỉ có ở bản chính" if y is None else f"thiếu ở bản chính, có ở {name}"
            out.append(Finding(f"store:{name}:{table}:{day}", f"Hai nơi lưu lệch ({name})",
                               f"{table} ngày {day:%d/%m} {where}"))
            continue
        cols = [c for c in COMPARED if _norm(x.get(c)) != _norm(y.get(c))]
        if cols:
            out.append(Finding(f"store:{name}:{table}:{day}", f"Hai nơi lưu lệch ({name})",
                               f"{table} ngày {day:%d/%m} lệch cột {', '.join(cols)}"))
    return out


async def _context(pg: asyncpg.Connection, since: date) -> dict[str, Any]:
    tz = sf._tz()
    start = datetime.combine(since - timedelta(days=1), datetime.min.time(), tz)
    runs = [dict(r) for r in await pg.fetch(
        """
        SELECT r.id, r.pipeline_id, r.run_number, r.status, r.triggered_by, r.parent_run_id,
               r.created_at, r.finished_at, r.started_at, r.data_started_at, r.is_retry,
               r.metadata, p.name AS pipeline_name,
               EXISTS (SELECT 1 FROM pipeline_table_runs tr WHERE tr.run_id = r.id) AS has_tables,
               ARRAY(SELECT DISTINCT upper(tr.sink_table) FROM pipeline_table_runs tr
                     WHERE tr.run_id = r.id) AS sink_tables
        FROM pipeline_runs r JOIN pipelines p ON p.id = r.pipeline_id
        WHERE p.pipeline_type = 'batch' AND r.created_at >= $1
        """, start)]
    pipelines = [dict(r) for r in await pg.fetch(
        """
        SELECT p.id, p.name, p.cron_expression, p.created_at, p.updated_at,
               EXISTS (SELECT 1 FROM pipeline_readiness_checks c
                       WHERE c.pipeline_id = p.id AND c.enabled) AS has_checks,
               EXISTS (SELECT 1 FROM pipeline_tables t
                       WHERE t.pipeline_id = p.id AND jsonb_typeof(t.source_set) = 'object') AS has_source_set
        FROM pipelines p
        WHERE p.pipeline_type = 'batch' AND p.status = 'active' AND p.schedule_type = 'cron'
          AND COALESCE(p.cron_expression, '') <> ''
          -- JSON null is no snapshot (BI_DAILY_INCREMENTAL_DNA_DAY_T1, 06/11/2026).
          AND jsonb_typeof(p.snapshot_config) IS DISTINCT FROM 'object'
        """)]
    # Each pipeline's start-condition wait, as the gate reads it.
    try:
        from orchestration.sensors.readiness_schedule_gate import (
            _WAIT_POLICY_KEY, _WAIT_POLICY_SECTION, wait_overrides,
        )
    except ImportError:  # a gate without per-pipeline waits (the Lake, 12/11/2026)
        policy: dict[str, int] = {}
    else:
        policy = wait_overrides(sf._json(await pg.fetchval(
            "SELECT value FROM system_settings WHERE section = $1 AND key = $2 AND NOT is_secret",
            _WAIT_POLICY_SECTION, _WAIT_POLICY_KEY,
        )))
    for p in pipelines:
        p["wait_minutes"] = policy.get(str(p["id"]))
    tables = [dict(r) for r in await pg.fetch(
        """
        SELECT p.id AS pipeline_id, p.name AS pipeline_name, p.cron_expression,
               upper(t.sink_table) AS sink_table, COALESCE(t.sync_mode, p.sync_mode) AS sync_mode,
               t.watermark_initial,
               EXISTS (SELECT 1 FROM pipeline_readiness_checks c
                       WHERE c.pipeline_id = p.id AND c.enabled
                         AND (c.pipeline_table_id IS NULL OR c.pipeline_table_id = t.id)) AS has_check
        FROM pipelines p JOIN pipeline_tables t ON t.pipeline_id = p.id
        WHERE p.pipeline_type = 'batch' AND p.status = 'active' AND p.schedule_type = 'cron'
          AND COALESCE(p.cron_expression, '') <> ''
        """)]
    return {"runs": runs, "pipelines": pipelines, "tables": tables}


def _slice_shared(table: dict, occurrence: datetime) -> bool:
    """Whether the gate may leave this table's load at ``occurrence`` to another occurrence.

    Only a table with a start condition is held, and only one whose slice an
    earlier or later occurrence of the schedule loads too
    (`readiness_template.shared_period`).
    """
    from types import SimpleNamespace

    from app.modules.pipeline.readiness_template import shared_period

    if not table.get("has_check"):
        return False
    at = occurrence if occurrence.tzinfo else occurrence.replace(tzinfo=sf._tz())
    return any(shared_period(
        SimpleNamespace(sync_mode=table.get("sync_mode"), watermark_initial=table.get("watermark_initial")),
        str(table["cron_expression"]), at.astimezone(sf._tz()),
    ))


def shared_days(flags: Iterable[dict], tables: Iterable[dict]) -> set[tuple[str, date]]:
    """The never-tried table-days the gate may have left to another occurrence."""
    by_name: dict[tuple[str, str], dict] = {}
    by_table: dict[str, dict] = {}
    for t in tables:
        by_name[(t["pipeline_name"], t["sink_table"])] = t
        by_table.setdefault(t["sink_table"], t)
    out = set()
    for r in flags:
        expected = r.get("EXPECTED_START")
        if (r.get("ATTEMPTS") or 0) or expected is None:
            continue
        table = by_name.get((r.get("PIPELINE_NAME"), r["TARGET_TABLE"])) or by_table.get(r["TARGET_TABLE"])
        if table is not None and _slice_shared(table, expected):
            out.add((r["TARGET_TABLE"], _day(r["DATA_DATE"])))
    return out


def deferrable_occurrences(tables: Iterable[dict]) -> Callable[[dict, datetime], bool]:
    """Whether the gate may have run nothing at all at a pipeline's occurrence: every table may wait."""
    per_pipeline: dict[str, list[dict]] = {}
    for t in tables:
        per_pipeline.setdefault(str(t["pipeline_id"]), []).append(t)

    def deferrable(pipeline: dict, fire: datetime) -> bool:
        own = per_pipeline.get(str(pipeline["id"])) or []
        return bool(own) and all(_slice_shared(t, fire) for t in own)

    return deferrable


async def audit(days_back: int = AUDIT_DAYS) -> dict[str, Any]:
    """Every finding over the last ``days_back`` days. Reads only."""
    tz = sf._tz()
    now = datetime.now(timezone.utc)
    now_local = now.astimezone(tz).replace(tzinfo=None)
    since = now_local.date() - timedelta(days=days_back)
    cutoff_local = now_local - SETTLE
    pg = await asyncpg.connect(settings.DATABASE_URL.replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        ctx = await _context(pg, since)
        flags, hist = await asyncio.to_thread(sf.read_primary, since)
        findings: list[Finding] = []

        findings += lost_occurrences(
            [p for p in ctx["pipelines"] if not p["has_source_set"]], ctx["runs"],
            datetime.combine(since, datetime.min.time(), tz), now,
            deferrable=deferrable_occurrences(ctx["tables"]),
        )
        runs_by_id = {str(r["id"]): r for r in ctx["runs"]}
        checks = {p["name"]: bool(p["has_checks"]) for p in ctx["pipelines"]}
        waits = {p["name"]: p["wait_minutes"] for p in ctx["pipelines"] if p.get("wait_minutes") is not None}
        findings += flag_findings(flags, runs_by_id, now_local, checks, waits=waits,
                                  shared=shared_days(flags, ctx["tables"]))

        # What the records say each owed table-day holds, against the store.
        days = [since + timedelta(days=i) for i in range((now_local.date() - since).days + 1)]
        scheduled = await sf._scheduled(pg, days)
        grouped = await sf._attempts_for_days(pg, set(scheduled))
        _hist, rebuilt = sf._owed_rows(set(scheduled), grouped, scheduled)
        stored = [r for r in flags if (r["TARGET_TABLE"], _day(r["DATA_DATE"])) in scheduled]
        have = {(r["TARGET_TABLE"], _day(r["DATA_DATE"])) for r in stored}
        # A past day the cron owes only since a later edit was never seeded and
        # never run: not a row the store lost (a lost run is found above).
        rebuilt = [r for r in rebuilt
                   if (r["TARGET_TABLE"], r["DATA_DATE"]) in have or r["ATTEMPTS"]
                   or r["DATA_DATE"] >= now_local.date()]
        findings += [
            Finding(f.key.replace("store:", "rebuild:", 1), "Cờ lưu khác dữ liệu gốc", f.text)
            for f in store_findings("dữ liệu gốc", stored, rebuilt, cutoff_local)
        ]
        # Rows no schedule owes: only automatic loads are flagged.
        automatic = {(h["TARGET_TABLE"], _day(h["DATA_DATE"])) for h in hist if h.get("TRIGGER_TYPE") in _AUTOMATIC}
        for r in flags:
            key = (r["TARGET_TABLE"], _day(r["DATA_DATE"]))
            if key not in scheduled and key not in automatic and (r["ATTEMPTS"] or 0) > 0 and _quiet(r, cutoff_local):
                findings.append(Finding(f"manual:{key[0]}:{key[1]}", "Cờ của bảng không chạy theo lịch",
                                        f"{key[0]} ngày {key[1]:%d/%m} chỉ có lượt chạy tay"))

        owed: dict[str, set[date]] = {}
        for (_table, day), info in scheduled.items():
            owed.setdefault(info["PIPELINE_NAME"], set()).add(day)
        chain_days = {rid: day for rid, (day, _m) in (await sf._chains(
            pg, {str(r["id"]): r for r in ctx["runs"]})).items()}
        findings += unrecorded_runs(
            ctx["runs"], {str(h["RUN_ID"]) for h in hist}, owed, chain_days,
            now - SETTLE, owed_tables=set(scheduled),
        )

        if settings.SYNC_FLAG_ORACLE_ENABLED:
            params = await sf._oracle_params(pg)
            if params is not None:
                oracle = await asyncio.to_thread(sf.read_oracle, params, since)
                findings += store_findings("DB61", flags, oracle, cutoff_local)
    finally:
        await pg.close()
    return {"findings": findings, "flags": len(flags), "since": since.isoformat()}


def _flag_key(row: dict) -> tuple[str, date]:
    return row["TARGET_TABLE"], _day(row["DATA_DATE"])


def _hist_key(row: dict) -> tuple[str, str]:
    return str(row["RUN_ID"]), row["TARGET_TABLE"]


def _value(column: str, value: Any) -> Any:
    return _day(value) if column == "DATA_DATE" else _norm(value)


def differing(want: Iterable[dict], held: Iterable[dict], key: Callable[[dict], Any],
              compared: tuple[str, ...], quiet: Callable[[dict, datetime], bool], cutoff: datetime) -> list[dict]:
    """The rows of ``want`` a store lacks or holds otherwise; rows in flux are the run's."""
    have = {key(r): r for r in held}
    out = []
    for row in want:
        stored = have.get(key(row))
        if not quiet(row, cutoff) or (stored is not None and not quiet(stored, cutoff)):
            continue
        if stored is None or any(_value(c, row.get(c)) != _value(c, stored.get(c)) for c in compared):
            out.append(row)
    return out


def unowed_seeds(held_flags: Iterable[dict], scheduled: dict, today: date) -> list[tuple[str, date]]:
    """Seeds of today on that no schedule owes now (the table left, the schedule moved)."""
    return sorted(
        _flag_key(r) for r in held_flags
        if _day(r["DATA_DATE"]) >= today and r.get("STATUS") == "PENDING" and not r.get("ATTEMPTS")
        and _flag_key(r) not in scheduled
    )


async def repair(days_back: int = AUDIT_DAYS, redis: Any = None) -> dict[str, Any]:
    """Make each store hold what the records say, writing only what it lacks or holds otherwise.

    The run and the worker send each row as it changes and remember what they
    sent (`sf._publish`); this reads what the stores hold, so a row lost in a
    way they cannot see (a store restored, a row edited by hand) is back within
    the hour. Until 04/11/2026 the audit rewrote all eight days every hour.
    """
    tz = sf._tz()
    now_local = datetime.now(tz).replace(tzinfo=None)
    today = now_local.date()
    since = today - timedelta(days=days_back)
    cutoff = now_local - SETTLE
    pg = await asyncpg.connect(settings.DATABASE_URL.replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        days = [since + timedelta(days=i) for i in range((today - since).days + 2)]
        scheduled = await sf._scheduled(pg, days)
        grouped = await sf._attempts_for_days(pg, set(scheduled))
        hist, flags = sf._owed_rows(set(scheduled), grouped, scheduled)
        params = await sf._oracle_params(pg) if settings.SYNC_FLAG_ORACLE_ENABLED else None
    finally:
        await pg.close()

    reads: dict[str, Callable[[], tuple[list[dict], list[dict]]]] = {sf.STORES[0]: lambda: sf.read_primary(since)}
    if params is not None:
        reads["oracle"] = lambda: (sf.read_oracle(params, since),
                                   sf.read_oracle(params, since, settings.SYNC_FLAG_HIST_ORACLE_TABLE))
    sent = sf._Sent(redis)
    out: dict[str, Any] = {}
    for store, read in reads.items():
        try:
            held_flags, held_hist = await asyncio.wait_for(asyncio.to_thread(read), timeout=120)
        except Exception as exc:  # noqa: BLE001 — next hour
            out[store] = {"status": f"{type(exc).__name__}: {str(exc)[:200]}"}
            continue
        have = {_flag_key(r) for r in held_flags}
        # A past day owed only since a later edit, never seeded and never run,
        # is not a row the store lost (a lost run is reported by the audit).
        want = [r for r in flags if _flag_key(r) in have or r["ATTEMPTS"] or r["DATA_DATE"] >= today]
        fix_flags = differing(want, held_flags, _flag_key, COMPARED, _quiet, cutoff)
        fix_hist = differing(hist, held_hist, _hist_key, HIST_COMPARED, _hist_quiet, cutoff)
        seeds = unowed_seeds(held_flags, scheduled, today)
        if fix_flags or fix_hist or seeds:
            logger.warning("sync_flag_repair", store=store, hist=len(fix_hist), seeds=len(seeds),
                           flags=sf._behind(fix_flags)[:50])
        out[store] = await sf._send(store, fix_hist, fix_flags, seeds, sent, redis, params)
    return out


async def run_audit(days_back: int = AUDIT_DAYS, redis: Any = None) -> dict[str, Any]:
    """Repair the window from the records, then audit it. Never raises."""
    try:
        repaired = await repair(days_back, redis=redis)
        result = await audit(days_back)
        result["repaired"] = repaired
        return result
    except Exception as exc:  # noqa: BLE001
        logger.warning("sync_flag_audit_failed", error=str(exc)[:300])
        return {"error": f"{type(exc).__name__}: {str(exc)[:300]}", "findings": []}
