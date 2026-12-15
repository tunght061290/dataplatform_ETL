"""Sync flags: is table X loaded for day D? — on StarRocks and on Oracle.

Downstream transforms wait on these instead of on a whole pipeline run: a run
that ends `partial_success` with 18 tables of 19 published still has 18 tables
a transform may use. Two tables, the pattern of AWS DMS (`awsdms_status` +
`awsdms_history`), Qlik Replicate (`attrep_status` + `attrep_history`) and
GOVDB's own `TBL_QUALITY_CHECK` + `TBL_QUALITY_CHECK_LOG` — the same tables,
columns and rules as the SingleStore platform's:

* ``SYNC_FLAG`` — one row per target table and data date (the scheduled day,
  Asia/Ho_Chi_Minh; a retry keeps its first run's day). Seeded ``PENDING`` for
  every table a schedule will load that day, so a load that never started is
  visible. ``FLAG_DONE = 1`` once an attempt has published the table, its
  counts agree and it holds rows (a load that read nothing is ``EMPTY``); a
  later failed attempt the same day does not clear it, since the published
  data stays complete (a staged version replaces ``main`` in one catalog
  commit or not at all).
* ``SYNC_FLAG_HIST`` — one row per attempt (run × table), for tracing; a run
  that ended before loading any table is an attempt of each table it was for.

Only what the automatic loads owe is flagged: a table and day an active
schedule loads (`_scheduled`), and of its attempts the loads of that day's
own data (`_owed_rows`). A table loaded by hand only, a trial, a reload of
history leave no rows.

They are primary-key tables of a native StarRocks database (a flag is
rewritten many times a day, which an Iceberg table would turn into a file per
write) and ``TBL_SYNC_FLAG_SR`` / ``TBL_SYNC_FLAG_SR_HIST`` on GOVDB, apart
from the SingleStore platform's flags of the same target names.

Counts. ``SOURCE_COUNT`` is what the source returned to this read (SeaTunnel's
source counter), the only count that describes the data loaded: counting the
live source afterwards measures a table that has moved on. ``LOADED_COUNT`` is
what the Iceberg sink committed, ``TARGET_COUNT`` what the staged version held
when it was published (verified by StarRocks: the whole table of a full load,
the range of a reload, the months of a source set). The publish refuses a
version whose rows differ from what was written; the source count is checked
here only, so ``COUNT_MATCH = 0`` marks a read that lost rows, and such a
table is never flagged done. A table loaded straight into ``main`` (its first
load) has no staged version, so its target count is the loaded one again.

Every row is rebuilt from the platform's own records (runs, table runs,
publish intents, run metadata), so a write is idempotent and a missed one is
repaired by the next. The run writes at each table's start and end; the
worker rebuilds the recent days from Postgres every few minutes and sends a
store only the rows it was not sent yet (a new day's seeds, a write a run
lost, a run something else ended), so a quiet tick writes nothing; every
hour the audit reads both stores and puts back what they lack. Nothing here
ever fails a load.
"""
from __future__ import annotations

import asyncio
import functools
import hashlib
import json
import math
import re
import time
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, Iterable, Optional
from zoneinfo import ZoneInfo

import asyncpg
import structlog

from app.core.config import settings

logger = structlog.get_logger(__name__)

_STATUS = {
    "pending": "QUEUED", "queued": "QUEUED", "running": "RUNNING",
    "success": "SUCCESS", "failed": "FAILED", "canceled": "CANCELED",
    "cancelled": "CANCELED", "skipped": "SKIPPED", "partial_success": "SUCCESS",
}
_TRIGGER = {
    "schedule": "SCHEDULE", "manual": "MANUAL", "auto_retry": "RETRY",
    "reconcile": "RECONCILE", "event": "EVENT", "api": "MANUAL",
}

HIST_COLUMNS = (
    "RUN_ID", "TARGET_TABLE", "DATA_DATE", "PIPELINE_ID", "PIPELINE_NAME", "RUN_NUMBER",
    "TRIGGER_TYPE", "PARENT_RUN_ID", "ATTEMPT", "SOURCE_SYSTEM", "SOURCE_OBJECT", "TARGET_DB",
    "LOAD_TYPE", "LOAD_METHOD", "STATUS", "FLAG_DONE", "COUNT_MATCH", "WATERMARK_COLUMN",
    "WINDOW_FROM", "WINDOW_TO", "START_TIME", "READ_END_TIME", "LOAD_END_TIME", "PUBLISH_TIME",
    "END_TIME", "DURATION_SEC", "SOURCE_COUNT", "LOADED_COUNT", "TARGET_COUNT", "DIFF_COUNT",
    "DELETED_COUNT", "ERROR_MESSAGE", "SEATUNNEL_JOB_ID", "DAGSTER_RUN_ID", "CREATED_AT",
    "UPDATED_AT",
)
FLAG_COLUMNS = (
    "TARGET_TABLE", "DATA_DATE", "PIPELINE_NAME", "SOURCE_SYSTEM", "SOURCE_OBJECT", "TARGET_DB",
    "LOAD_TYPE", "FLAG_DONE", "STATUS", "EXPECTED_START", "ATTEMPTS", "LAST_RUN_ID",
    "DONE_RUN_ID", "FIRST_START_TIME", "LAST_START_TIME", "LAST_END_TIME", "DONE_TIME",
    "SOURCE_COUNT", "TARGET_COUNT", "COUNT_MATCH", "WATERMARK_COLUMN", "WINDOW_FROM",
    "WINDOW_TO", "LAST_ERROR", "UPDATED_AT",
)


def _tz() -> ZoneInfo:
    return ZoneInfo(settings.APP_TIMEZONE)


def _local(ts: Any) -> Optional[datetime]:
    """A stored instant as wall-clock time in the platform's zone (naive)."""
    if ts is None:
        return None
    if isinstance(ts, str):
        try:
            ts = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        except ValueError:
            return None
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(_tz()).replace(tzinfo=None)


def _aware(ts: Any) -> Optional[datetime]:
    """A stored instant as an aware datetime (UTC when it carries no zone)."""
    if ts is None:
        return None
    if isinstance(ts, str):
        try:
            ts = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        except ValueError:
            return None
    return ts if ts.tzinfo is not None else ts.replace(tzinfo=timezone.utc)


def _json(value: Any) -> dict:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return {}
    return value if isinstance(value, dict) else {}


def _int(value: Any) -> Optional[int]:
    try:
        return None if value is None else int(value)
    except (TypeError, ValueError):
        return None


# ─── building rows from the platform's records ──────────────────────────────

@dataclass
class Attempt:
    """One table of one run, as SYNC_FLAG_HIST stores it."""

    values: dict[str, Any]
    started: Optional[datetime]
    pipeline_table_id: Optional[str] = None
    pipeline_id: Optional[str] = None
    extra: dict[str, Any] = field(default_factory=dict)
    # Whether it is a load of its day's scheduled data. A reload of a slice
    # no scheduled day of the week before it owes never makes a flag DONE.
    fulfils: bool = True
    # The earlier days a reload of a range also loaded (`_days_served`).
    stands_in: list[date] = field(default_factory=list)
    # Whether its SYNC_FLAG_HIST row is this one: a run and table have one
    # (`_with_stand_ins`).
    hist: bool = True

    @property
    def key(self) -> tuple[str, date]:
        return self.values["TARGET_TABLE"], self.values["DATA_DATE"]


def _base(name: str) -> str:
    return _base_of(str(name or ""))


@functools.lru_cache(maxsize=65536)
def _base_of(name: str) -> str:
    # A pure function of the name, asked hundreds of thousands of times per
    # flag write (every metadata key of every table run): 2.7 s of regex for
    # one 26-table pipeline that runs every 15 minutes.
    from orchestration.assets._source_session_gate import base_table_name

    return base_table_name(name).upper()


def _table_entry(mapping: dict, table: str) -> dict:
    """The entry a per-table metadata map keeps for ``table`` (any spelling)."""
    for key, value in (mapping or {}).items():
        if _base(key) == table and isinstance(value, dict):
            return value
    return {}


_TERMINAL_RUN = {"success", "partial_success", "failed", "canceled", "cancelled"}


def _empty_reason(window: Optional[dict] = None) -> str:
    lo, hi = (window or {}).get("lo"), (window or {}).get("hi")
    span = f" cho cửa sổ {lo}..{hi}" if lo is not None and hi is not None else ""
    return (f"Nguồn trả về 0 dòng{span}: chưa có dữ liệu nên chưa tính là đã nạp. "
            "Lượt sau đọc được dữ liệu thì cờ đạt.")
# Phases of a publish intent once the staged version replaced `main`.
_PUBLISHED_PHASES = ("published", "resolved")


def _default_db() -> str:
    """Where the platform loads tables when a pipeline names no namespace."""
    return settings.LAKE_INGEST_NAMESPACE


def _requested_range(request: dict, table_id: Any) -> Optional[tuple[str, str]]:
    """The explicit range a run was asked to reload for a table, if any."""
    for spec in request.get("backfill_tables") or []:
        if isinstance(spec, dict) and str(spec.get("table_id")) == str(table_id) and spec.get("backfill_from"):
            return str(spec["backfill_from"]), str(spec.get("backfill_to") or spec["backfill_from"])
    if request.get("backfill_from"):
        return str(request["backfill_from"]), str(request.get("backfill_to") or request["backfill_from"])
    return None


def _table_id(meta: dict, tr: asyncpg.Record) -> Optional[str]:
    """The pipeline table a table run loaded, as the run had it.

    A table run loses its link when its pipeline table is replaced (FK SET
    NULL): BI_DAILY_INCREMENTAL_LARGE's DNA_MTD was dropped and added back on
    28/10/2026, and its reload of 24/10 run on 26/10 was then read as that
    day's regular load. The run's config snapshot still names it.
    """
    if tr["pipeline_table_id"]:
        return str(tr["pipeline_table_id"])
    table = _base(tr["sink_table"])
    for entry in (_json(meta.get("config_snapshot")).get("tables") or []):
        if isinstance(entry, dict) and entry.get("id") and _base(entry.get("sink_table")) == table:
            return str(entry["id"])
    return None


def _table_setting(meta: dict, tr: asyncpg.Record, key: str) -> Any:
    """A table's setting as the run had it (config snapshot), else as it is now."""
    table_id = _table_id(meta, tr)
    for table in (_json(meta.get("config_snapshot")).get("tables") or []):
        if isinstance(table, dict) and table_id is not None and str(table.get("id")) == table_id:
            return table.get(key)
    try:
        return tr[key]
    except (KeyError, IndexError):
        return None


# How far back a reload of a range repairs scheduled days: the slice of a
# load that failed, reloaded by hand within the week (LARGE 25/10/2026: the
# 24/10 slice reloaded on 26/10). Older slices are history.
RELOAD_STANDS_IN_DAYS = 7


def _days_served(tr: asyncpg.Record, meta: dict, root_meta: dict, data_date: date,
                 loaded: Optional[tuple[str, str]], cron_expr: Optional[str]) -> list[date]:
    """The data dates this attempt loads the scheduled data of, earliest first.

    A chain begun as a regular load (schedule, run now, its retries) loads its
    day. A chain begun as a reload of a range loads history: it stands in for
    its day, and for each day of the week before on which the schedule runs,
    whose slice — the one that day's run would have loaded — the range covers.
    """
    if _requested_range(_json(root_meta.get("trigger_request")), _table_id(meta, tr)) is None:
        return [data_date]
    if loaded is None:
        return []
    from app.services.backfill_slices import slice_window
    from app.services.batch_run_contract import covers
    from app.services.watermark_template import is_dynamic_watermark

    expression = _table_setting(meta, tr, "watermark_initial") or ""
    if not is_dynamic_watermark(expression):
        return []  # a cursor's day is its tail, which a range reload does not read
    kind = _table_setting(meta, tr, "watermark_value_kind")
    served = []
    for back in range(RELOAD_STANDS_IN_DAYS, -1, -1):
        day = data_date - timedelta(days=back)
        if back and not (cron_expr and _first_fire(cron_expr, day)):
            continue
        try:
            required = slice_window(expression, day)
        except Exception:  # noqa: BLE001 — an unreadable expression proves nothing
            continue
        if covers(loaded, required, kind):
            served.append(day)
    return served


def _build_attempt(
    tr: asyncpg.Record, run: asyncpg.Record, data_date: date, intents: dict,
    root_meta: Optional[dict] = None, *, meta: Optional[dict] = None,
) -> Attempt:
    # ``meta`` is the run's metadata already parsed, shared read-only by its
    # table runs (`collect_attempts`); parsed here when not given.
    meta = _json(run["metadata"]) if meta is None else meta
    table = str(tr["sink_table"] or "").upper()
    status = _STATUS.get(str(tr["status"] or "").lower(), str(tr["status"] or "").upper())
    window = _table_entry(meta.get("ingest_windows") or {}, table)
    request = _json(meta.get("trigger_request"))
    asked = _requested_range(request, _table_id(meta, tr))
    backfill = asked is not None
    mode = str(tr["sync_mode"] or run["pipeline_sync_mode"] or "").lower()
    load_type = "BACKFILL" if backfill else ("FULL" if mode == "full_load" else "INCREMENTAL")

    source = _int(tr["rows_read"])
    loaded = _int(tr["rows_written"])
    publish_at = None
    target = deleted = None
    intent = intents.get((str(run["id"]), table))
    detail = _json(intent["detail"]) if intent is not None else {}
    # A table that already serves data loads into a branch, published by
    # replacing `main` once StarRocks has counted it; one that did not exist
    # loads straight into `main` (no intent, or one abandoned as direct). A
    # source set's first load is direct too, yet certified before it counts:
    # its intent's rows are what Iceberg recorded as appended, checked against
    # what SeaTunnel wrote.
    candidate = intent is not None and not (intent["phase"] == "abandoned" and detail.get("direct"))
    if candidate:
        published = intent["phase"] in _PUBLISHED_PHASES
        if published:
            target = _int(intent["validated_rows"])
            publish_at = intent["resolved_at"] or intent["updated_at"]
            if detail.get("kind") in ("range", "source_set"):
                deleted = _int(detail.get("base_in_range"))
    else:
        # Written in place: the load itself is the publish, and what was
        # loaded is what the target received.
        published = status == "SUCCESS"
        if published:
            target = loaded
    if status == "SUCCESS" and published and publish_at is None:
        publish_at = tr["finished_at"]
    run_status = str(run.get("run_status") or "").lower()
    if status == "SUCCESS" and not published:
        if run_status in _TERMINAL_RUN:
            status = "FAILED"
            unpublished = "Đã nạp nhưng không được publish vào bảng phục vụ."
        else:
            status, unpublished = "PUBLISHING", None
    else:
        unpublished = None
    run_ended = None
    if status in ("QUEUED", "RUNNING") and run_status in _TERMINAL_RUN:
        # The run is over and this table never loaded: one it never started
        # (its readiness check timed out, its setup failed) keeps `pending`
        # for good, and the flag would wait on it as QUEUED.
        status = "CANCELED" if run_status in ("canceled", "cancelled") else "FAILED"
        unpublished = str(run.get("run_error") or "Lượt chạy đã kết thúc trước khi nạp bảng này.")
        run_ended = run.get("run_finished_at")

    # Counts agree only when at least two independent ones were measured: an
    # in-place target count is the loaded count again and proves nothing.
    measured_target = target if candidate else None
    known = [c for c in (source, loaded, measured_target) if c is not None]
    match = None
    if status == "SUCCESS" and len(known) >= 2:
        match = int(len(set(known)) == 1)
    if status == "SUCCESS" and match == 1 and known[0] == 0:
        # Nothing came: the source had not produced the slice yet
        # (DBTB_NHANVIEN_CS, period 10/2026 read on 02/11: 0 rows, 9 million
        # the month before), and a DONE flag would send consumers to an
        # empty table.
        status = "EMPTY"
        unpublished = _empty_reason(window)
    done = int(status == "SUCCESS" and match == 1)

    # Each table job stamps its own table run when it starts; its end is the
    # later of the table run's close and the publish that follows it.
    started = tr["started_at"]
    ended = None
    if status not in ("RUNNING", "QUEUED", "PUBLISHING"):
        ends = [t for t in (_aware(tr["finished_at"]), _aware(publish_at) if status == "SUCCESS" else None) if t]
        ended = max(ends) if ends else _aware(run_ended)
    duration = (
        int((ended - started).total_seconds()) if started is not None and ended is not None else None
    )
    now = datetime.now(_tz()).replace(tzinfo=None)
    values = {
        "RUN_ID": str(run["id"]),
        "TARGET_TABLE": table,
        "DATA_DATE": data_date,
        "PIPELINE_ID": str(run["pipeline_id"]),
        "PIPELINE_NAME": run["pipeline_name"],
        "RUN_NUMBER": _int(run["run_number"]),
        "TRIGGER_TYPE": _TRIGGER.get(str(run["triggered_by"] or "").lower(), str(run["triggered_by"] or "").upper()),
        "PARENT_RUN_ID": str(run["parent_run_id"]) if run["parent_run_id"] else None,
        "ATTEMPT": None,  # set once every attempt of the day is known
        "SOURCE_SYSTEM": run["source_system"],
        "SOURCE_OBJECT": ".".join(p for p in (tr["source_schema"], tr["source_table"]) if p),
        "TARGET_DB": run["target_db"] or _default_db(),
        "LOAD_TYPE": load_type,
        "LOAD_METHOD": "ICEBERG_WAP" if candidate and detail.get("kind") != "source_set_first" else "ICEBERG",
        "STATUS": status,
        "FLAG_DONE": done,
        "COUNT_MATCH": match,
        "WATERMARK_COLUMN": window.get("watermark_column") or tr["watermark_column"],
        "WINDOW_FROM": None if window.get("lo") is None else str(window.get("lo")),
        "WINDOW_TO": None if window.get("hi") is None else str(window.get("hi")),
        "START_TIME": _local(started),
        # SeaTunnel reports one job's end, not its read's apart from its write.
        "READ_END_TIME": None,
        "LOAD_END_TIME": _local(tr["finished_at"]) if status not in ("RUNNING", "QUEUED") else None,
        "PUBLISH_TIME": _local(publish_at) if status == "SUCCESS" else None,
        "END_TIME": _local(ended),
        "DURATION_SEC": duration,
        "SOURCE_COUNT": source,
        "LOADED_COUNT": loaded,
        "TARGET_COUNT": target,
        "DIFF_COUNT": (target - source) if target is not None and source is not None else None,
        "DELETED_COUNT": deleted,
        "ERROR_MESSAGE": (
            str(tr["error_message"] or unpublished or "")[:4000] or None
        ),
        "SEATUNNEL_JOB_ID": tr["seatunnel_job_id"],
        "DAGSTER_RUN_ID": run["dagster_run_id"],
        "CREATED_AT": _local(tr["created_at"]) or now,
        "UPDATED_AT": now,
    }
    loaded_range = asked or (
        (str(window["lo"]), str(window["hi"]))
        if window.get("lo") is not None and window.get("hi") is not None else None
    )
    served = _days_served(tr, meta, root_meta if root_meta is not None else meta, data_date,
                          loaded_range, run.get("pipeline_cron"))
    earlier = [d for d in served if d < data_date]
    return Attempt(
        values=values,
        started=started or run["created_at"],
        pipeline_table_id=str(tr["pipeline_table_id"]) if tr["pipeline_table_id"] else None,
        pipeline_id=str(run["pipeline_id"]),
        fulfils=data_date in served,
        stands_in=earlier,
        hist=data_date in served or not earlier,
    )


def _with_stand_ins(attempt: Attempt) -> list[Attempt]:
    """The attempt, and a copy filed under each earlier day it loaded.

    Its HIST row stays under its own day when it loaded that one too, else
    goes under the first day it loaded.
    """
    if not attempt.stands_in:
        return [attempt]
    first = None if attempt.fulfils else min(attempt.stands_in)
    return [attempt] + [
        replace(attempt, values={**attempt.values, "DATA_DATE": day}, fulfils=True,
                stands_in=[], hist=day == first)
        for day in attempt.stands_in
    ]




def _snapshot_tables(meta: dict) -> list[str]:
    """The tables a snapshot run covered: the files it found, else those it reconciled."""
    found = [str(name) for name in (meta.get("selected_tables") or []) if name]
    if found:
        return list(dict.fromkeys(found))
    items = meta.get("table_reconciliation")
    return list(dict.fromkeys(
        str(item["table"]) for item in (items if isinstance(items, list) else [])
        if isinstance(item, dict) and item.get("table")
    ))


def _snapshot_attempts(run: asyncpg.Record, data_date: date) -> list[Attempt]:
    """A snapshot pipeline's run (HRM): one attempt per table of its reconciliation.

    It loads raw, current and history tables itself and records each table's
    counts in ``metadata.table_reconciliation``, not in table runs. The flag
    names the current table, the one consumers read.

    A run that failed or was cancelled also owes an attempt for each file it
    found but did not reconcile: a run that lost one file to an out-of-memory
    error otherwise left nothing about it in that table's history.
    """
    meta = _json(run["metadata"])
    items = meta.get("table_reconciliation")
    run_status = _STATUS.get(str(run["run_status"] or "").lower(), str(run["run_status"] or "").upper())
    if run_status in ("FAILED", "CANCELED"):
        reconciled = {
            str(item["table"]).casefold() for item in (items if isinstance(items, list) else [])
            if isinstance(item, dict) and item.get("table")
        }
        missing = [
            {"table": name, "_unloaded": True}
            for name in (meta.get("selected_tables") or [])
            if name and str(name).casefold() not in reconciled
        ]
        if missing:
            items = [*(items if isinstance(items, list) else []), *missing]
    if not isinstance(items, list):
        return []
    code = str(meta.get("source_code") or "").upper()
    started, ended = run["run_started_at"], run["run_finished_at"]
    if run_status in ("RUNNING", "QUEUED"):
        ended = None
    duration = int((ended - started).total_seconds()) if started and ended else None
    now = datetime.now(_tz()).replace(tzinfo=None)
    out = []
    for item in items:
        if not isinstance(item, dict) or not item.get("table"):
            continue
        matched = item.get("matched")
        status = run_status
        error = None
        if item.get("_unloaded"):
            error = (str(run.get("run_error") or "") or "Lượt snapshot dừng trước khi nạp bảng này.")[:4000]
        if run_status == "SUCCESS" and matched is False:
            status, error = "FAILED", "Số dòng nguồn và đích không khớp sau khi nạp snapshot"
        source = _int(item.get("source_rows"))
        target = _int(item.get("current_rows"))
        match = None if matched is None else int(bool(matched))
        if status == "SUCCESS" and match == 1 and target == 0:
            status, error = "EMPTY", _empty_reason()
        values = {
            "RUN_ID": str(run["id"]),
            "TARGET_TABLE": f"{code}_PUBLIC_{str(item['table']).upper()}" if code else str(item["table"]).upper(),
            "DATA_DATE": data_date,
            "PIPELINE_ID": str(run["pipeline_id"]),
            "PIPELINE_NAME": run["pipeline_name"],
            "RUN_NUMBER": _int(run["run_number"]),
            "TRIGGER_TYPE": _TRIGGER.get(str(run["triggered_by"] or "").lower(), str(run["triggered_by"] or "").upper()),
            "PARENT_RUN_ID": str(run["parent_run_id"]) if run["parent_run_id"] else None,
            "ATTEMPT": None,
            "SOURCE_SYSTEM": run["source_system"],
            "SOURCE_OBJECT": str(item["table"]),
            "TARGET_DB": meta.get("target_database") or run["target_db"] or _default_db(),
            "LOAD_TYPE": "FULL",
            "LOAD_METHOD": "SNAPSHOT",
            "STATUS": status,
            "FLAG_DONE": int(status == "SUCCESS" and match == 1),
            "COUNT_MATCH": match,
            "WATERMARK_COLUMN": None,
            "WINDOW_FROM": None,
            "WINDOW_TO": None,
            "START_TIME": _local(started),
            "READ_END_TIME": None,
            "LOAD_END_TIME": None,
            "PUBLISH_TIME": _local(ended) if status == "SUCCESS" else None,
            "END_TIME": _local(ended),
            "DURATION_SEC": duration,
            "SOURCE_COUNT": source,
            "LOADED_COUNT": _int(item.get("raw_rows")),
            "TARGET_COUNT": target,
            "DIFF_COUNT": (target - source) if target is not None and source is not None else None,
            "DELETED_COUNT": None,
            "ERROR_MESSAGE": error,
            "SEATUNNEL_JOB_ID": None,
            "DAGSTER_RUN_ID": run["dagster_run_id"],
            "CREATED_AT": _local(run["created_at"]) or now,
            "UPDATED_AT": now,
        }
        out.append(Attempt(values=values, started=started or run["created_at"], pipeline_id=str(run["pipeline_id"])))
    return out


_ENDED_UNSTARTED = {"failed": "FAILED", "canceled": "CANCELED", "cancelled": "CANCELED"}


def _tables_named(revisions: Iterable[Any], at: datetime, ordinals: Iterable[int]) -> Optional[set[str]]:
    """The target tables these ordinals named when the run was created, from
    the pipeline's revision then in force (None when it has none that old).

    Ordinals are renumbered when a table leaves its pipeline: GEO left
    BI_DAILY_INCREMENTAL_LARGE on 04/11/2026 09:35, and its six runs refused
    on its source (ordinal 1) were then read as failed loads of DNA_DAY.
    """
    config = None
    for rev in revisions:  # by version
        if rev["created_at"] <= at:
            config = rev["config"]
    if config is None:
        return None
    wanted = {int(o) for o in ordinals}
    return {
        _base(t["sink_table"]) for t in (_json(config).get("tables") or [])
        if isinstance(t, dict) and t.get("ordinal") in wanted and t.get("sink_table")
    }


def _unstarted_attempts(
    run: asyncpg.Record, tables: list[asyncpg.Record], data_date: date, root_meta: dict,
    revisions: Iterable[Any] = (),
) -> list[Attempt]:
    """A run that ended before it created its table runs: an attempt per table it was for.

    A run creates its table runs once it is prepared; one refused before that
    (the Oracle dictionary too slow to confirm the schema, a source view it
    cannot read) has none, and used to leave the day's flag PENDING with no
    attempt: BSS_MONTHLY_FULLLOAD 01/11/2026 failed three times so and
    still showed as never tried.
    """
    status = _ENDED_UNSTARTED.get(str(run["run_status"] or "").lower())
    if status is None:
        return []
    meta = _json(run["metadata"])
    request = _json(meta.get("trigger_request"))
    # Which tables it was for: by id when the request kept them, else by the
    # ordinals as they were then.
    retried = {str(i) for i in request.get("retry_table_ids") or []}
    ordinals = request.get("table_ordinals")
    if ordinals is None:
        ordinals = run.get("retry_of_table_ordinals")
    named = _tables_named(revisions, run["created_at"], ordinals) if ordinals is not None and not retried else None
    ids = _json(meta.get("scheduled_readiness")).get("table_ids")
    root_request = _json(root_meta.get("trigger_request"))
    started = run.get("run_started_at") or run["created_at"]
    ended = run.get("run_finished_at")
    now = datetime.now(_tz()).replace(tzinfo=None)
    out = []
    for t in tables:
        if retried:
            if str(t["id"]) not in retried:
                continue
        elif named is not None:
            if _base(t["sink_table"]) not in named:
                continue
        elif ordinals is not None and t["ordinal"] not in ordinals:
            continue
        if ids is not None and str(t["id"]) not in {str(i) for i in ids}:
            continue
        if not _existed_at(_local(run["created_at"]), t["created_at"]):
            continue
        if _requested_range(root_request, t["id"]) is not None:
            continue  # a reload of history, not a load of the day
        mode = str(t["sync_mode"] or run["pipeline_sync_mode"] or "").lower()
        day = _source_set_flag_day(run.get("pipeline_cron"), data_date) if t["is_source_set"] else data_date
        values = {
            "RUN_ID": str(run["id"]),
            "TARGET_TABLE": str(t["sink_table"]).upper(),
            "DATA_DATE": day,
            "PIPELINE_ID": str(run["pipeline_id"]),
            "PIPELINE_NAME": run["pipeline_name"],
            "RUN_NUMBER": _int(run["run_number"]),
            "TRIGGER_TYPE": _TRIGGER.get(str(run["triggered_by"] or "").lower(), str(run["triggered_by"] or "").upper()),
            "PARENT_RUN_ID": str(run["parent_run_id"]) if run["parent_run_id"] else None,
            "ATTEMPT": None,
            "SOURCE_SYSTEM": run["source_system"],
            "SOURCE_OBJECT": ".".join(p for p in (t["source_schema"], t["source_table"]) if p),
            "TARGET_DB": run["target_db"] or _default_db(),
            "LOAD_TYPE": "FULL" if mode == "full_load" else "INCREMENTAL",
            "LOAD_METHOD": None,
            "STATUS": status,
            "FLAG_DONE": 0,
            "COUNT_MATCH": None,
            "WATERMARK_COLUMN": t["watermark_column"],
            "WINDOW_FROM": None,
            "WINDOW_TO": None,
            "START_TIME": _local(started),
            "READ_END_TIME": None,
            "LOAD_END_TIME": None,
            "PUBLISH_TIME": None,
            "END_TIME": _local(ended),
            "DURATION_SEC": int((ended - started).total_seconds()) if started and ended else None,
            "SOURCE_COUNT": None,
            "LOADED_COUNT": None,
            "TARGET_COUNT": None,
            "DIFF_COUNT": None,
            "DELETED_COUNT": None,
            "ERROR_MESSAGE": (str(run.get("run_error") or "") or "Lượt chạy kết thúc trước khi nạp bảng nào.")[:4000],
            "SEATUNNEL_JOB_ID": None,
            "DAGSTER_RUN_ID": run["dagster_run_id"],
            "CREATED_AT": _local(run["created_at"]) or now,
            "UPDATED_AT": now,
        }
        out.append(Attempt(values=values, started=started, pipeline_table_id=str(t["id"]),
                           pipeline_id=str(run["pipeline_id"])))
    return out


_RUN_SQL = """
SELECT r.id, r.run_number, r.pipeline_id, r.triggered_by, r.parent_run_id, r.created_at,
       r.dagster_run_id, r.metadata, r.status AS run_status, r.started_at AS run_started_at,
       r.finished_at AS run_finished_at, r.error_message AS run_error, p.name AS pipeline_name,
       p.sync_mode AS pipeline_sync_mode, p.sink_database AS target_db, c.name AS source_system,
       p.cron_expression AS pipeline_cron, r.retry_of_table_ordinals,
       -- JSON null is no snapshot: BI_DAILY_FULLLOAD_REPORT held one (12/11/2026); runs of it
       -- refused before loading were read as HRM snapshots and left out of the history.
       COALESCE(jsonb_typeof(p.snapshot_config) = 'object', false) AS is_snapshot
FROM pipeline_runs r
JOIN pipelines p ON p.id = r.pipeline_id
LEFT JOIN connections c ON c.id = p.source_connection_id
WHERE r.id = ANY($1::uuid[]) AND p.pipeline_type = 'batch'
"""

# A source set that loads once a month (monthly or yearly periods, a monthly
# snapshot) owes one flag a month, on the schedule's first evening; a daily
# set, or a snapshot taken every run or day, is flagged like any table.
_MONTHLY_SET = """(jsonb_typeof(t.source_set) = 'object' AND NOT (
       COALESCE(t.source_set->>'table', '') LIKE '%{YYYYMMDD}%'
       OR (t.source_set->>'kind' = 'snapshot'
           AND COALESCE(t.source_set->>'snapshot_every', 'month') <> 'month')))"""

_PIPELINE_TABLES_SQL = """
SELECT t.id, t.pipeline_id, t.ordinal, t.source_schema, t.source_table, t.sink_table, t.sync_mode,
       t.watermark_column, t.created_at, """ + _MONTHLY_SET + """ AS is_source_set
FROM pipeline_tables t
WHERE t.pipeline_id = ANY($1::uuid[])
ORDER BY t.ordinal
"""

_TABLE_RUN_SQL = """
SELECT tr.id, tr.run_id, tr.pipeline_table_id, tr.source_schema, tr.source_table, tr.sink_table,
       tr.status, tr.rows_read, tr.rows_written, tr.started_at, tr.finished_at, tr.error_message,
       tr.seatunnel_job_id, tr.created_at, t.sync_mode, t.watermark_column,
       t.watermark_initial, t.watermark_value_kind,
       """ + _MONTHLY_SET + """ AS is_source_set
FROM pipeline_table_runs tr
LEFT JOIN pipeline_tables t ON t.id = tr.pipeline_table_id
WHERE tr.run_id = ANY($1::uuid[])
"""


_REASON_OCCURRENCE = re.compile(r"lần chạy (\d{4}-\d{2}-\d{2})T\d{2}:\d{2}")


def _occurrence_day(meta: dict) -> Optional[date]:
    """The day of the scheduled occurrence a run loads, when the run says.

    A scheduled run the readiness gate holds past midnight, and the
    reconciler's reruns of it, load that occurrence, not the day they were
    created on (LARGE 25/10/2026 14:30, rerun at 00:36 and 01:27 on 26/10).
    Runs record it since 27/10/2026; the reconciler's earlier ones name it,
    local time, in their reason only.
    """
    for value in (meta.get("scheduled_occurrence"),
                  _json(meta.get("scheduled_readiness")).get("occurrence")):
        local = _local(value) if value else None
        if local is not None:
            return local.date()
    request = _json(meta.get("trigger_request"))
    if request.get("triggered_by") == "reconcile":
        found = _REASON_OCCURRENCE.search(str(request.get("reason") or ""))
        if found:
            return date.fromisoformat(found.group(1))
    return None


async def _chains(
    conn: asyncpg.Connection, runs: dict[str, asyncpg.Record],
) -> dict[str, tuple[date, dict]]:
    """Each run's data date and its chain's first run's metadata.

    The data date is the day (local) of the scheduled occurrence the first run
    of the chain loads (`_occurrence_day`), else the day it was created: a
    retry keeps it. That first run also says what the chain is for — the
    day's regular load, or a reload of a range.
    """
    created: dict[str, tuple[Optional[str], datetime, Any]] = {
        rid: (
            str(r["parent_run_id"]) if r["parent_run_id"] else None,
            r["created_at"],
            r.get("metadata"),
        )
        for rid, r in runs.items()
    }
    missing = {p for p, _, _ in created.values() if p and p not in created}
    for _ in range(6):
        if not missing:
            break
        rows = await conn.fetch(
            "SELECT id, parent_run_id, created_at, metadata FROM pipeline_runs "
            "WHERE id = ANY($1::uuid[])",
            list(missing),
        )
        for row in rows:
            created[str(row["id"])] = (
                str(row["parent_run_id"]) if row["parent_run_id"] else None,
                row["created_at"],
                row.get("metadata"),
            )
        missing = {p for p, _, _ in created.values() if p and p not in created}
    out: dict[str, tuple[date, dict]] = {}
    for rid in runs:
        seen, cur = 0, rid
        while created.get(cur, (None, None, None))[0] and created[cur][0] in created and seen < 10:
            cur = created[cur][0]
            seen += 1
        root_meta = _json(created[cur][2])
        out[rid] = (_occurrence_day(root_meta) or _local(created[cur][1]).date(), root_meta)
    return out


async def _roots(conn: asyncpg.Connection, runs: dict[str, asyncpg.Record]) -> dict[str, date]:
    """Each run's data date: the day (local) its first run of the chain was created."""
    return {rid: day for rid, (day, _meta) in (await _chains(conn, runs)).items()}


async def collect_attempts(conn: asyncpg.Connection, run_ids: Iterable[str]) -> list[Attempt]:
    ids = sorted({str(r) for r in run_ids})
    if not ids:
        return []
    runs = {str(r["id"]): r for r in await conn.fetch(_RUN_SQL, ids)}
    if not runs:
        return []
    chains = await _chains(conn, runs)
    days = {rid: day for rid, (day, _meta) in chains.items()}
    # The latest publish intent of each table, in any phase: one still pending
    # (or abandoned) is what tells a loaded candidate from a published one.
    intents: dict[tuple[str, str], asyncpg.Record] = {}
    for row in await conn.fetch(
        """
        SELECT DISTINCT ON (run_id, upper(base_table)) run_id, upper(base_table) AS base_table,
               validated_rows, resolved_at, updated_at, phase, detail
        FROM batch_publish_intents
        WHERE run_id = ANY($1::uuid[])
          AND COALESCE(detail->>'kind', '') <> 'retype'
        ORDER BY run_id, upper(base_table), created_at DESC
        """,
        list(runs),
    ):
        intents[(str(row["run_id"]), row["base_table"])] = row
    out = []
    with_tables: set[str] = set()
    # A run's metadata is parsed once for all its table runs, not once per
    # table run: it carries per-table maps for every table of the run, so
    # parsing it per table run cost O(tables²) — 4.2 s of the 7.2 s each flag
    # write of a 26-table pipeline took. Read-only below.
    metas: dict[str, dict] = {}
    for tr in await conn.fetch(_TABLE_RUN_SQL, list(runs)):
        run = runs.get(str(tr["run_id"]))
        if run is None:
            continue
        rid = str(run["id"])
        with_tables.add(rid)
        day, root_meta = chains[rid]
        if tr.get("is_source_set"):
            day = _source_set_flag_day(run.get("pipeline_cron"), day)
        meta = metas.get(rid)
        if meta is None:
            meta = metas[rid] = _json(run["metadata"])
        out += _with_stand_ins(_build_attempt(tr, run, day, intents, root_meta, meta=meta))

    def snapshot(run: asyncpg.Record) -> bool:
        return bool(run.get("is_snapshot")) or "table_reconciliation" in _json(run["metadata"])

    unstarted = [run for rid, run in runs.items()
                 if rid not in with_tables and not snapshot(run)
                 and str(run["run_status"] or "").lower() in _ENDED_UNSTARTED]
    tables: dict[str, list[asyncpg.Record]] = {}
    revisions: dict[str, list[asyncpg.Record]] = {}
    if unstarted:
        pipeline_ids = sorted({str(r["pipeline_id"]) for r in unstarted})
        for t in await conn.fetch(_PIPELINE_TABLES_SQL, pipeline_ids):
            tables.setdefault(str(t["pipeline_id"]), []).append(t)
        for rev in await conn.fetch(
            "SELECT pipeline_id, created_at, config FROM pipeline_revisions "
            "WHERE pipeline_id = ANY($1::uuid[]) ORDER BY pipeline_id, version",
            pipeline_ids,
        ):
            revisions.setdefault(str(rev["pipeline_id"]), []).append(rev)
    for rid, run in runs.items():
        if rid in with_tables:
            continue
        if snapshot(run):
            out.extend(_snapshot_attempts(run, days[rid]))
        else:
            pid = str(run["pipeline_id"])
            out.extend(_unstarted_attempts(run, tables.get(pid, []), days[rid], chains[rid][1], revisions.get(pid, [])))
    return out


async def _attempts_for_days(
    conn: asyncpg.Connection, keys: set[tuple[str, date]],
) -> dict[tuple[str, date], list[Attempt]]:
    """Every attempt, of any run, at the given tables and data dates."""
    if not keys:
        return {}
    tables = sorted({t for t, _ in keys})
    lo = min(d for _, d in keys) - timedelta(days=1)
    # A source set's month is flagged on its schedule's first evening but may
    # load on any evening of the window after it (days 2-8): look that far.
    hi = max(d for _, d in keys) + timedelta(days=SOURCE_SET_WINDOW_DAYS + 2)
    # Runs created around those days, and every retry descended from them
    # however much later it ran: a retry keeps its first run's data date, so a
    # child of the 9th created on the 13th is an attempt of the 9th. A run
    # that ended before creating its table runs is found by its pipeline's
    # tables (`_unstarted_attempts`).
    rows = await conn.fetch(
        """
        WITH RECURSIVE chain(run_id) AS (
            SELECT run_id FROM (
                SELECT tr.run_id FROM pipeline_table_runs tr
                JOIN pipeline_runs r ON r.id = tr.run_id
                WHERE upper(tr.sink_table) = ANY($1::text[])
                  AND r.created_at >= $2 AND r.created_at < $3
                UNION
                SELECT r.id FROM pipeline_runs r
                JOIN pipeline_tables t ON t.pipeline_id = r.pipeline_id
                WHERE upper(t.sink_table) = ANY($1::text[])
                  AND r.created_at >= $2 AND r.created_at < $3
                  AND r.status IN ('failed', 'canceled', 'cancelled')
                  AND NOT EXISTS (SELECT 1 FROM pipeline_table_runs x WHERE x.run_id = r.id)
            ) seed
            UNION
            SELECT c.id FROM pipeline_runs c JOIN chain ON c.parent_run_id = chain.run_id
        )
        SELECT run_id FROM chain
        """,
        tables,
        datetime.combine(lo, datetime.min.time(), _tz()),
        datetime.combine(hi, datetime.min.time(), _tz()),
    )
    snapshot_runs = await conn.fetch(
        """
        SELECT r.id AS run_id FROM pipeline_runs r JOIN pipelines p ON p.id = r.pipeline_id
        WHERE jsonb_typeof(p.snapshot_config) = 'object' AND r.created_at >= $1 AND r.created_at < $2
        """,
        datetime.combine(lo, datetime.min.time(), _tz()),
        datetime.combine(hi, datetime.min.time(), _tz()),
    )
    grouped: dict[tuple[str, date], list[Attempt]] = {}
    run_ids = {str(r["run_id"]) for r in rows} | {str(r["run_id"]) for r in snapshot_runs}
    for attempt in await collect_attempts(conn, run_ids):
        if attempt.key in keys:
            grouped.setdefault(attempt.key, []).append(attempt)
    for attempts in grouped.values():
        attempts.sort(key=lambda a: (a.started or datetime.min.replace(tzinfo=timezone.utc)))
    return grouped


def _owed_rows(
    keys: Iterable[tuple[str, date]], grouped: dict[tuple[str, date], list[Attempt]],
    scheduled: dict[tuple[str, date], dict[str, Any]],
) -> tuple[list[dict], list[dict]]:
    """The HIST and SYNC_FLAG rows of the table-days a schedule owes.

    The flags say what the automatic loads delivered (user, 22/10/2026), so
    only a table and day an active schedule loads gets rows, and only the
    loads of that day's own data count: the scheduled run, its retries, a
    rerun of the day by hand, a reload of its slice within the week. A manual
    load of a table no schedule runs, a trial, a reload of older history stay
    in the run history only.
    """
    hist: list[dict] = []
    flags: list[dict] = []
    for key in keys:
        if key not in scheduled:
            continue
        attempts = [a for a in grouped.get(key, []) if a.fulfils]
        for number, attempt in enumerate(attempts, start=1):
            attempt.values["ATTEMPT"] = number
        hist += [a.values for a in attempts if a.hist]
        flag = build_flag(key, attempts, scheduled[key])
        if flag:
            flags.append(flag)
    return hist, flags



def _first_fire(cron_expr: str, day: date) -> Optional[datetime]:
    from croniter import croniter

    tz = _tz()
    start = datetime.combine(day, datetime.min.time(), tz) - timedelta(seconds=1)
    try:
        fire = croniter(cron_expr, start).get_next(datetime)
    except Exception:  # noqa: BLE001 — an expression the scheduler cannot read
        return None
    return fire.replace(tzinfo=None) if fire.date() == day else None


def _cron_periods(revisions: Iterable[Any], current: str) -> list[tuple[Optional[datetime], Optional[str]]]:
    """``[(in force from, cron or None)]``, local time, from the pipeline's revisions.

    The schedule a day owes is the one in force when its time came, not the
    one now: BI_DAILY_INCREMENTAL_LARGE went from 14:30 to 08:00 at 09:21 on
    26/10/2026, so neither time ran that day, and today's cron seeded a 26/10
    flag no load would ever complete. The last period takes the current cron,
    the scheduler's own truth. Without revisions, the current cron always.
    """
    periods: list[tuple[Optional[datetime], Optional[str]]] = []
    for rev in revisions:
        config = _json(rev["config"])
        cron = str(config.get("cron_expression") or "").strip() or None
        if config.get("schedule_type") not in (None, "cron"):
            cron = None
        at = _local(rev["created_at"])
        if periods and periods[-1][1] == cron:
            continue
        periods.append((at, cron))
    if not periods:
        return [(None, current)]
    periods[0] = (None, periods[0][1])  # what ran before the first revision is unknown: its own cron
    periods[-1] = (periods[-1][0], current)
    return periods


def _fire_in_force(periods: list[tuple[Optional[datetime], Optional[str]]], day: date) -> Optional[datetime]:
    """The first time on ``day`` a schedule in force at that time fired."""
    from croniter import croniter

    tz = _tz()
    midnight = datetime.combine(day, datetime.min.time())
    best = None
    for index, (start, cron) in enumerate(periods):
        if not cron:
            continue
        end = periods[index + 1][0] if index + 1 < len(periods) else None
        lo = max(midnight, start) if start is not None else midnight
        try:
            fire = croniter(cron, lo.replace(tzinfo=tz) - timedelta(seconds=1)).get_next(datetime)
        except Exception:  # noqa: BLE001 — an expression the scheduler cannot read
            continue
        fire = fire.replace(tzinfo=None)
        if fire.date() != day or (end is not None and fire >= end):
            continue
        if best is None or fire < best:
            best = fire
    return best


# The longest a source set's monthly window runs past its first evening.
SOURCE_SET_WINDOW_DAYS = 7


def _source_set_flag_day(cron_expr: Optional[str], day: date) -> date:
    """The data date a source set's load completes.

    Its PENDING is seeded once, on the schedule's first evening of the month
    (`_scheduled`). When the source is late the load happens on a later evening
    of the window — 03/11 instead of 02/11 — and must complete that flag rather
    than open a new day and leave 02/11 PENDING. A run on a day the schedule
    does not fire (a manual load on the 22nd) keeps its own day.
    """
    if not cron_expr or _first_fire(cron_expr, day) is None:
        return day
    current = day.replace(day=1)
    while current < day:
        if _first_fire(cron_expr, current) is not None:
            return current
        current += timedelta(days=1)
    return day


def _fired_earlier_in_month(cron_expr: str, day: date) -> bool:
    """Whether the schedule already ran on an earlier day of ``day``'s month."""
    current = day.replace(day=1)
    while current < day:
        if _first_fire(cron_expr, current) is not None:
            return True
        current += timedelta(days=1)
    return False


def _existed_at(fire: datetime, *created: Any) -> bool:
    """Whether the schedule (pipeline, and the table on it) existed at ``fire``.

    A pipeline created at 10:38 never owed its 02:30 load that day, nor does a
    table added to a pipeline after its run: seeding them left PENDING rows no
    load would ever complete (34 tables of the PARTB pipelines, 19/10/2026).
    """
    stamps = [s for s in (_local(c) for c in created) if s is not None]
    return not stamps or fire >= max(stamps)


async def _scheduled(
    conn: asyncpg.Connection, days: Iterable[date],
) -> dict[tuple[str, date], dict[str, Any]]:
    """Tables an active schedule loads on each day, with the scheduled time."""
    out: dict[tuple[str, date], dict[str, Any]] = {}
    rows = await conn.fetch(
        """
        SELECT p.id AS pipeline_id, p.name, p.cron_expression, p.sync_mode AS pipeline_sync_mode, p.sink_database,
               c.name AS source_system, t.source_schema, t.source_table, t.sink_table, t.sync_mode,
               p.created_at AS pipeline_created_at, t.created_at AS table_created_at,
               -- JSON null is an ordinary table, not a set.
               """ + _MONTHLY_SET + """ AS is_source_set
        FROM pipelines p JOIN pipeline_tables t ON t.pipeline_id = p.id
        LEFT JOIN connections c ON c.id = p.source_connection_id
        WHERE p.pipeline_type = 'batch' AND p.status = 'active'
          AND p.schedule_type = 'cron' AND COALESCE(p.cron_expression, '') <> ''
        """
    )
    snapshots = await conn.fetch(
        """
        SELECT p.name, p.snapshot_config, c.name AS source_system,
               p.created_at AS pipeline_created_at,
               -- The table list comes from the newest run over the whole snapshot
               -- that knew its files. A run that failed before reconciling records
               -- an empty list, and a retry of the failed files only lists those:
               -- taking either pruned the flags of every other table of the
               -- snapshot (38 tables x 2 days on both stores, then 37 again).
               (SELECT r.metadata FROM pipeline_runs r WHERE r.pipeline_id = p.id
                  AND r.metadata ? 'table_reconciliation'
                  AND COALESCE(r.metadata->>'run_scope', 'all_files') <> 'selected_files'
                  AND ((jsonb_typeof(r.metadata->'selected_tables') = 'array'
                        AND jsonb_array_length(r.metadata->'selected_tables') > 0)
                    OR (jsonb_typeof(r.metadata->'table_reconciliation') = 'array'
                        AND jsonb_array_length(r.metadata->'table_reconciliation') > 0))
                ORDER BY r.created_at DESC LIMIT 1) AS last_meta
        FROM pipelines p LEFT JOIN connections c ON c.id = p.source_connection_id
        WHERE p.status = 'active' AND jsonb_typeof(p.snapshot_config) = 'object'
        """
    )
    revisions: dict[str, list] = {}
    for rev in await conn.fetch(
        """
        SELECT pr.pipeline_id, pr.created_at, pr.config FROM pipeline_revisions pr
        WHERE pr.pipeline_id = ANY($1::uuid[]) ORDER BY pr.pipeline_id, pr.version
        """,
        sorted({str(r["pipeline_id"]) for r in rows if r.get("pipeline_id")}),
    ):
        revisions.setdefault(str(rev["pipeline_id"]), []).append(rev)
    def pid(row: Any) -> str:
        return str(row.get("pipeline_id") or row["name"])

    periods = {pid(r): _cron_periods(revisions.get(pid(r), []), r["cron_expression"]) for r in rows}
    for day in days:
        for row in snapshots:
            config = _json(row["snapshot_config"])
            if config.get("kind") not in ("snapshot_ssh", "hrm_snapshot") or config.get("operating_mode") != "direct":
                continue
            windows = sorted(str(w) for w in (config.get("expected_windows") or []) if str(w).isdigit())
            if not windows:
                continue
            first = windows[0].rjust(4, "0")
            fire = datetime.combine(day, datetime.min.time()).replace(hour=int(first[:2]), minute=int(first[2:]))
            if not _existed_at(fire, row.get("pipeline_created_at")):
                continue
            last = _json(row["last_meta"])
            code = str(config.get("source_code") or last.get("source_code") or "").upper()
            for name in _snapshot_tables(last):
                item = {"table": name}
                table = f"{code}_PUBLIC_{str(item['table']).upper()}" if code else str(item["table"]).upper()
                out.setdefault((table, day), {
                    "EXPECTED_START": fire,
                    "PIPELINE_NAME": row["name"],
                    "SOURCE_SYSTEM": row["source_system"],
                    "SOURCE_OBJECT": str(item["table"]),
                    "TARGET_DB": config.get("target_database") or _default_db(),
                    "LOAD_TYPE": "FULL",
                })
        for row in rows:
            fire = _fire_in_force(periods[pid(row)], day)
            if fire is None or not _existed_at(
                fire, row.get("pipeline_created_at"), row.get("table_created_at"),
            ):
                continue
            if row.get("is_source_set") and _fired_earlier_in_month(row["cron_expression"], day):
                # A source set owes its month on the first evening the schedule
                # runs; the later evenings only catch up what was missed.
                continue
            table = str(row["sink_table"]).upper()
            mode = str(row["sync_mode"] or row["pipeline_sync_mode"] or "").lower()
            current = out.get((table, day))
            if current is None or fire < current["EXPECTED_START"]:
                out[(table, day)] = {
                    "EXPECTED_START": fire,
                    "PIPELINE_NAME": row["name"],
                    "SOURCE_SYSTEM": row["source_system"],
                    "SOURCE_OBJECT": ".".join(p for p in (row["source_schema"], row["source_table"]) if p),
                    "TARGET_DB": row["sink_database"] or _default_db(),
                    "LOAD_TYPE": "FULL" if mode == "full_load" else "INCREMENTAL",
                }
    return out


def build_flag(
    key: tuple[str, date], attempts: list[Attempt], scheduled: Optional[dict[str, Any]],
) -> Optional[dict[str, Any]]:
    """The SYNC_FLAG row of a table and day, from all of that day's attempts."""
    if not attempts and not scheduled:
        return None
    table, day = key
    # Only loads of the day's own data speak for it; a reload of another
    # day's slice that ran today is in HIST only.
    attempts = [a for a in attempts if a.fulfils]
    if not attempts and not scheduled:
        return None
    now = datetime.now(_tz()).replace(tzinfo=None)
    last = attempts[-1].values if attempts else None
    done = next((a.values for a in reversed(attempts) if a.values["FLAG_DONE"]), None)
    shown = done or last or {}
    base = scheduled or {}
    return {
        "TARGET_TABLE": table,
        "DATA_DATE": day,
        "PIPELINE_NAME": (last or {}).get("PIPELINE_NAME") or base.get("PIPELINE_NAME"),
        "SOURCE_SYSTEM": (last or {}).get("SOURCE_SYSTEM") or base.get("SOURCE_SYSTEM"),
        "SOURCE_OBJECT": (last or {}).get("SOURCE_OBJECT") or base.get("SOURCE_OBJECT"),
        "TARGET_DB": (last or {}).get("TARGET_DB") or base.get("TARGET_DB"),
        "LOAD_TYPE": (last or {}).get("LOAD_TYPE") or base.get("LOAD_TYPE"),
        "FLAG_DONE": 1 if done else 0,
        "STATUS": last["STATUS"] if last else "PENDING",
        "EXPECTED_START": base.get("EXPECTED_START"),
        "ATTEMPTS": len(attempts),
        "LAST_RUN_ID": last["RUN_ID"] if last else None,
        "DONE_RUN_ID": done["RUN_ID"] if done else None,
        "FIRST_START_TIME": attempts[0].values["START_TIME"] if attempts else None,
        "LAST_START_TIME": last["START_TIME"] if last else None,
        "LAST_END_TIME": last["END_TIME"] if last else None,
        "DONE_TIME": done["PUBLISH_TIME"] if done else None,
        "SOURCE_COUNT": shown.get("SOURCE_COUNT"),
        "TARGET_COUNT": shown.get("TARGET_COUNT"),
        "COUNT_MATCH": shown.get("COUNT_MATCH"),
        "WATERMARK_COLUMN": shown.get("WATERMARK_COLUMN"),
        "WINDOW_FROM": shown.get("WINDOW_FROM"),
        "WINDOW_TO": shown.get("WINDOW_TO"),
        "LAST_ERROR": (last.get("ERROR_MESSAGE") if last and last["STATUS"] != "SUCCESS" else None),
        "UPDATED_AT": now,
    }


# ─── writing ────────────────────────────────────────────────────────────────

def _sr_db() -> str:
    return settings.SYNC_FLAG_DATABASE or settings.LAKE_INGEST_NAMESPACE


def _sr_table(name: str) -> str:
    """A flag table, named in the native catalog whatever the session's catalog."""
    return f"default_catalog.`{_sr_db()}`.`{name}`"


def _sr_connect(read_timeout: float = 60):
    import pymysql

    from app.core.starrocks_dsn import parse_starrocks_dsn

    dsn = parse_starrocks_dsn(settings.STARROCKS_URL)
    return pymysql.connect(
        host=dsn.host, port=dsn.port, user=dsn.user, password=dsn.password,
        charset="utf8mb4", autocommit=True,
        connect_timeout=15, read_timeout=read_timeout, write_timeout=read_timeout,
    )


# A scheduled time once it has come is history: a cron changed later (LARGE
# 14:30 → 08:00 on 26/10/2026) re-derives every day's EXPECTED_START, and
# must not rewrite the days already run on the old one.
SETTLED_ONCE_PASSED = ("EXPECTED_START",)


def _sr_newest(cur, table: str, key: tuple[str, str], rows: list[dict],
               settled: tuple[str, ...] = ()) -> list[dict]:
    """The rows not older than what the table already holds for their key.

    A primary-key table replaces a row whole on INSERT and has no conditional
    update outside stream loads, so the comparison the other stores make in
    their upsert is made here: the run and the worker both write, each row
    built from the records at its ``UPDATED_AT``. A ``settled`` time keeps
    its stored value once that is earlier than the row's ``UPDATED_AT``.
    """
    if not rows:
        return []
    first, second = key
    firsts = sorted({_sr_key(r[first]) for r in rows}, key=str)
    seconds = sorted({_sr_key(r[second]) for r in rows}, key=str)
    extra = "".join(f", `{c}`" for c in settled)
    stored: dict[tuple, Any] = {}
    for start in range(0, len(firsts), 500):
        chunk = firsts[start:start + 500]
        cur.execute(
            f"SELECT `{first}`, `{second}`, `UPDATED_AT`{extra} FROM {_sr_table(table)} "
            f"WHERE `{first}` IN ({', '.join(['%s'] * len(chunk))}) "
            f"AND `{second}` IN ({', '.join(['%s'] * len(seconds))})",
            [*chunk, *seconds],
        )
        for a, b, updated, *kept in cur.fetchall():
            stored[(_sr_key(a), _sr_key(b))] = (updated, kept)
    out = []
    for row in rows:
        before = stored.get((_sr_key(row[first]), _sr_key(row[second])))
        if before is not None:
            updated, kept = before
            if row["UPDATED_AT"] < updated:
                continue
            for column, value in zip(settled, kept):
                if value is not None and value <= row["UPDATED_AT"]:
                    row = {**row, column: value}
        out.append(row)
    return out


def _sr_key(value: Any) -> Any:
    """A key value as it compares between a built row and a fetched one."""
    return value if isinstance(value, date) else str(value)


def _dict_rows(cur, sql: str, params: Any) -> list[dict]:
    cur.execute(sql, params)
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, r)) for r in cur.fetchall()]


def read_primary(since: date) -> tuple[list[dict], list[dict]]:
    """The SYNC_FLAG and SYNC_FLAG_HIST rows from ``since`` on StarRocks."""
    conn = _sr_connect()
    try:
        with conn.cursor() as cur:
            return (
                _dict_rows(cur, f"SELECT * FROM {_sr_table(settings.SYNC_FLAG_TABLE)} WHERE DATA_DATE >= %s",
                           (since,)),
                _dict_rows(cur, f"SELECT * FROM {_sr_table(settings.SYNC_FLAG_HIST_TABLE)} WHERE DATA_DATE >= %s",
                           (since,)),
            )
    finally:
        conn.close()


def read_oracle(params: dict[str, Any], since: date, table: Optional[str] = None) -> list[dict]:
    """The rows from ``since`` of SYNC_FLAG (or of ``table``) on Oracle."""
    conn = _ora_connect(params)
    try:
        conn.call_timeout = 60_000
        with conn.cursor() as cur:
            return _dict_rows(cur, f"SELECT * FROM {table or settings.SYNC_FLAG_ORACLE_TABLE} WHERE DATA_DATE >= :1",
                              [_ora_value(since)])
    finally:
        conn.close()


def _rejected(row: dict, key: tuple[str, ...], error: Any) -> str:
    return f"{'@'.join(str(row[k]) for k in key)}: {str(error)[:160]}"


def _sr_refused(exc: Exception) -> bool:
    """Whether StarRocks refused rows (a value a column cannot hold), not failed."""
    import pymysql

    return isinstance(exc, (pymysql.err.DataError, pymysql.err.IntegrityError)) or (
        isinstance(exc, pymysql.err.ProgrammingError) and "filtered data" in str(exc)
    )


def _sr_load(cur, sql: str, columns: tuple[str, ...], key: tuple[str, ...],
             rows: list[dict]) -> list[tuple[dict, str]]:
    """Insert ``rows`` as one load; the rows refused, each with why.

    A load is one transaction, failed whole by one value a column cannot hold
    ("Insert has filtered data"): a manual HRM run's 77-character Dagster id
    stopped every flag of the SingleStore platform from being written for a
    day and a half (26-27/10/2026). Halving finds the refused rows in a few
    loads, where a load per row would cost hundreds.
    """
    try:
        cur.executemany(sql, [tuple(_sr_value(r[c]) for c in columns) for r in rows])
        return []
    except Exception as exc:  # noqa: BLE001 — anything else is raised as it was
        if not _sr_refused(exc):
            raise
        if len(rows) == 1:
            return [(rows[0], _rejected(rows[0], key, exc))]
    middle = len(rows) // 2
    return (_sr_load(cur, sql, columns, key, rows[:middle])
            + _sr_load(cur, sql, columns, key, rows[middle:]))


def _sr_insert(cur, table: str, columns: tuple[str, ...], key: tuple[str, ...],
               rows: list[dict]) -> list[tuple[dict, str]]:
    if not rows:
        return []
    cols = ", ".join(f"`{c}`" for c in columns)
    marks = ", ".join(["%s"] * len(columns))
    sql = f"INSERT INTO {_sr_table(table)} ({cols}) VALUES ({marks})"
    rejected: list[tuple[dict, str]] = []
    for start in range(0, len(rows), 500):
        # pymysql sends a batch as one multi-row INSERT: one load transaction.
        rejected += _sr_load(cur, sql, columns, key, rows[start:start + 500])
    return rejected


def _sr_value(value: Any) -> Any:
    if isinstance(value, str) and len(value) > 65000:
        return value[:65000]
    return value


# Rows per statement. Each is committed on its own, so a write cut short
# keeps what it did, and none holds many rows' locks for long.
_CHUNK = 100


class WriteTimeout(Exception):
    """The write ran out of time between two statements."""


def _chunks(rows: list[dict]) -> Iterable[list[dict]]:
    for i in range(0, len(rows), _CHUNK):
        yield rows[i:i + _CHUNK]


def _sr_write_connect():
    """A session whose statements StarRocks itself ends at the time limit.

    A client that gives up leaves its statement running, behind the next
    write of the same rows (on the SingleStore platform such a write held its
    rows' locks for minutes, 04/11/2026). A KILL from another connection may
    reach another FE behind the balancer, which does not know the connection.
    """
    limit = max(1, math.ceil(settings.SYNC_FLAG_TIMEOUT_SEC))
    conn = _sr_connect(read_timeout=settings.SYNC_FLAG_TIMEOUT_SEC + 5)
    try:
        with conn.cursor() as cur:
            cur.execute(f"SET query_timeout = {limit}")
            cur.execute(f"SET insert_timeout = {limit}")
    except Exception:
        conn.close()
        raise
    return conn


def write_starrocks(
    hist: list[dict], flags: list[dict], progress: Optional[list] = None,
) -> list[tuple[dict, str]]:
    """Write both tables a chunk at a time; the rows refused (see `_sr_load`).

    Each chunk written is added to ``progress`` as ``(kind, rows)``. A
    statement past the time limit is ended by StarRocks (`_sr_write_connect`).
    """
    timeout = settings.SYNC_FLAG_TIMEOUT_SEC
    progress = progress if progress is not None else []
    plan = (
        ("hist", hist, settings.SYNC_FLAG_HIST_TABLE, HIST_COLUMNS, ("RUN_ID", "TARGET_TABLE"),
         ("TARGET_TABLE", "RUN_ID"), ()),
        ("flag", flags, settings.SYNC_FLAG_TABLE, FLAG_COLUMNS, ("TARGET_TABLE", "DATA_DATE"),
         ("TARGET_TABLE", "DATA_DATE"), SETTLED_ONCE_PASSED),
    )
    refused: list[tuple[dict, str]] = []
    conn = _sr_write_connect()
    try:
        with conn.cursor() as cur:
            deadline = time.monotonic() + timeout
            for kind, rows, table, columns, key, named, settled in plan:
                for chunk in _chunks(rows):
                    if time.monotonic() > deadline:
                        raise WriteTimeout(f"quá {timeout:g}s")
                    refused += _sr_insert(cur, table, columns, named,
                                          _sr_newest(cur, table, key, chunk, settled=settled))
                    progress.append((kind, chunk))
    finally:
        conn.close()
    return refused


def _ora_merge_sql(table: str, columns: tuple[str, ...], key: tuple[str, ...], keep: tuple[str, ...] = (),
                   settled: tuple[str, ...] = ()) -> str:
    select = ", ".join(f":{i + 1} AS {c}" for i, c in enumerate(columns))
    on = " AND ".join(f"t.{c} = s.{c}" for c in key)

    def value(c: str) -> str:
        if c not in settled:
            return f"s.{c}"
        return f"CASE WHEN t.{c} IS NULL OR t.{c} > s.UPDATED_AT THEN s.{c} ELSE t.{c} END"

    sets = ", ".join(f"t.{c} = {value(c)}" for c in columns if c not in key and c not in keep)
    cols = ", ".join(columns)
    vals = ", ".join(f"s.{c}" for c in columns)
    return (
        f"MERGE INTO {table} t USING (SELECT {select} FROM DUAL) s ON ({on}) "
        f"WHEN MATCHED THEN UPDATE SET {sets} WHERE s.UPDATED_AT >= t.UPDATED_AT "
        f"WHEN NOT MATCHED THEN INSERT ({cols}) VALUES ({vals})"
    )


def _ora_connect(params: dict[str, Any]):
    import oracledb

    from app.core.oracle_client import ensure_thick_mode

    ensure_thick_mode()
    return oracledb.connect(
        user=params["user"], password=params["password"],
        dsn=f"{params['host']}:{params['port'] or 1521}/{params['service']}",
    )


# TIMESTAMP(6) on DB61. A datetime is bound as DATE unless told otherwise, and
# lost its fraction of a second there (SingleStore kept it) until 04/11/2026.
_ORA_TIMESTAMPS = frozenset(
    c for c in (*HIST_COLUMNS, *FLAG_COLUMNS) if c.endswith("_TIME") or c in ("CREATED_AT", "UPDATED_AT")
)


def _ora_write(cur, sql: str, columns: tuple[str, ...], key: tuple[str, ...],
               rows: list[dict]) -> list[tuple[dict, str]]:
    """Merge ``rows``; Oracle sets aside the ones it refuses (as `_ss_write`)."""
    import oracledb

    cur.setinputsizes(*[oracledb.DB_TYPE_TIMESTAMP if c in _ORA_TIMESTAMPS else None for c in columns])
    cur.executemany(sql, [tuple(_ora_value(r[c]) for c in columns) for r in rows], batcherrors=True)
    return [(rows[e.offset], _rejected(rows[e.offset], key, e.message)) for e in cur.getbatcherrors()]


def write_oracle(
    params: dict[str, Any], hist: list[dict], flags: list[dict], progress: Optional[list] = None,
) -> list[tuple[dict, str]]:
    """As `write_starrocks`; a call past the limit is broken off by the driver."""
    timeout = settings.SYNC_FLAG_TIMEOUT_SEC
    progress = progress if progress is not None else []
    plan = (
        ("hist", hist, _ora_merge_sql(settings.SYNC_FLAG_HIST_ORACLE_TABLE, HIST_COLUMNS,
                                      ("RUN_ID", "TARGET_TABLE"), keep=("CREATED_AT",)),
         HIST_COLUMNS, ("TARGET_TABLE", "RUN_ID")),
        ("flag", flags, _ora_merge_sql(settings.SYNC_FLAG_ORACLE_TABLE, FLAG_COLUMNS,
                                       ("TARGET_TABLE", "DATA_DATE"), settled=SETTLED_ONCE_PASSED),
         FLAG_COLUMNS, ("TARGET_TABLE", "DATA_DATE")),
    )
    refused: list[tuple[dict, str]] = []
    conn = _ora_connect(params)
    try:
        conn.call_timeout = int(timeout * 1000)
        deadline = time.monotonic() + timeout
        with conn.cursor() as cur:
            for kind, rows, sql, columns, key in plan:
                for chunk in _chunks(rows):
                    if time.monotonic() > deadline:
                        raise WriteTimeout(f"quá {timeout:g}s")
                    refused += _ora_write(cur, sql, columns, key, chunk)
                    conn.commit()
                    progress.append((kind, chunk))
    finally:
        conn.close()
    return refused


def _ora_value(value: Any) -> Any:
    if isinstance(value, date) and not isinstance(value, datetime):
        return datetime(value.year, value.month, value.day)
    if isinstance(value, str) and len(value) > 4000:
        return value[:4000]
    return value


async def _oracle_params(conn: asyncpg.Connection) -> Optional[dict[str, Any]]:
    """The GOVDB account that keeps the governance logs (as the quality log)."""
    from app.core.security import decrypt_password

    configured = (settings.BATCH_QUALITY_LOG_CONNECTION_ID or "").strip()
    if configured:
        rows = await conn.fetch(
            "SELECT * FROM connections WHERE id::text = $1 AND db_type = 'oracle'", configured,
        )
    else:
        rows = await conn.fetch(
            "SELECT * FROM connections WHERE db_type = 'oracle' AND 'sink' = ANY(roles)"
        )
    if len(rows) != 1 or not rows[0]["encrypted_password"]:
        return None
    row = rows[0]
    return {
        "host": row["host"], "port": row["port"], "service": row["database_name"],
        "user": row["username"],
        "password": decrypt_password(bytes(row["encrypted_password"]), bytes(row["password_iv"])),
    }


# Only a seed nothing has run for: the DELETE says so itself, so a run that
# starts the table meanwhile keeps its row.
_UNRUN_SEED = "STATUS = 'PENDING' AND ATTEMPTS = 0"


def drop_seeds_starrocks(seeds: list[tuple[str, date]]) -> None:
    """Delete these seeded rows: their table left its pipeline, or the schedule its day."""
    if not seeds:
        return
    by_day: dict[date, list[str]] = {}
    for table, day in seeds:
        by_day.setdefault(day, []).append(table)
    conn = _sr_write_connect()
    try:
        with conn.cursor() as cur:
            for day, tables in by_day.items():
                # One DELETE per day: each statement is a load transaction.
                cur.execute(
                    f"DELETE FROM {_sr_table(settings.SYNC_FLAG_TABLE)} WHERE `DATA_DATE` = %s "
                    f"AND `STATUS` = 'PENDING' AND `ATTEMPTS` = 0 "
                    f"AND `TARGET_TABLE` IN ({', '.join(['%s'] * len(tables))})",
                    [day, *tables],
                )
    finally:
        conn.close()


def drop_seeds_oracle(params: dict[str, Any], seeds: list[tuple[str, date]]) -> None:
    if not seeds:
        return
    conn = _ora_connect(params)
    try:
        conn.call_timeout = int(settings.SYNC_FLAG_TIMEOUT_SEC * 1000)
        with conn.cursor() as cur:
            cur.executemany(
                f"DELETE FROM {settings.SYNC_FLAG_ORACLE_TABLE} WHERE TARGET_TABLE = :1 AND DATA_DATE = :2 AND {_UNRUN_SEED}",
                [(t, _ora_value(d)) for t, d in seeds],
            )
        conn.commit()
    finally:
        conn.close()


# ─── sending only what changed ──────────────────────────────────────────────
# Every row is rebuilt from the records, but a store is sent a row only when it
# differs from what that store was last sent. Until 04/11/2026 the worker
# rewrote every recent row each five minutes and the audit eight days each
# hour: ~335,000 rows a day into each store for under 1,000 changes, and on
# the SingleStore platform the rewrite itself timed out whenever the cluster
# was slow. On StarRocks each rewrite was also a load transaction.

STORES = ("starrocks", "oracle")
_SENT_PREFIX = "dp:sync_flag:sent:"
_SENT_TTL = 10 * 24 * 3600
_BACKOFF_PREFIX = "dp:sync_flag:backoff:"
# After the n-th failed write in a row, leave the store alone this long: a
# slow store is not given more work, and the rows wait for it.
_BACKOFF = (timedelta(0), timedelta(minutes=10), timedelta(minutes=30), timedelta(hours=1))
# The write times: every rebuild has a new UPDATED_AT, and CREATED_AT is
# the store's own once written.
_UNHASHED = ("CREATED_AT", "UPDATED_AT")
_KINDS = {
    "hist": (HIST_COLUMNS, lambda r: f"{r['RUN_ID']}|{r['TARGET_TABLE']}"),
    "flag": (FLAG_COLUMNS, lambda r: str(r["TARGET_TABLE"])),
}


def _stores() -> tuple[str, ...]:
    return STORES if settings.SYNC_FLAG_ORACLE_ENABLED else STORES[:1]


def _day_of(row: dict) -> date:
    value = row["DATA_DATE"]
    return value.date() if isinstance(value, datetime) else value


def _ident(row: dict) -> tuple:
    """A row's key, whichever table it is of (a writer may hand back a copy)."""
    return row.get("RUN_ID"), row["TARGET_TABLE"], _day_of(row)


def _canon(value: Any) -> Any:
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else str(value.normalize())
    if isinstance(value, float) and value.is_integer():
        return int(value)
    return value if value is None or isinstance(value, (str, int)) else str(value)


def _digest(row: dict, columns: tuple[str, ...]) -> str:
    payload = json.dumps([_canon(row.get(c)) for c in columns if c not in _UNHASHED], ensure_ascii=False)
    return hashlib.sha1(payload.encode()).hexdigest()[:20]


def _text(value: Any) -> Optional[str]:
    return value.decode() if isinstance(value, bytes) else value


def _own_redis() -> Any:
    """A client of the queue's Redis database, for a run's own process."""
    try:
        from redis.asyncio import Redis

        from app.queue.pool import _redis_settings

        conf = _redis_settings()
        return Redis(host=conf.host, port=conf.port, db=conf.database, username=conf.username,
                     password=conf.password, socket_timeout=5, socket_connect_timeout=5)
    except Exception as exc:  # noqa: BLE001 — without it every row is sent
        logger.warning("sync_flag_redis_unavailable", error=str(exc)[:200])
        return None


async def _close(redis: Any) -> None:
    if redis is not None:
        try:
            await redis.aclose()
        except Exception:  # noqa: BLE001
            pass


class _Sent:
    """What each store was last sent, row by row, in Redis: a hash per store,
    kind and day, of each row's digest (every column but the write times).

    Losing it costs one rewrite of the rows it named, never a missed write: a
    row it does not know is sent again.
    """

    def __init__(self, redis: Any):
        self.redis = redis

    @staticmethod
    def _key(store: str, kind: str, day: date) -> str:
        return f"{_SENT_PREFIX}{store}:{kind}:{day.isoformat()}"

    async def unsent(self, store: str, kind: str, rows: list[dict]) -> list[dict]:
        if not rows or self.redis is None:
            return list(rows)
        columns, field_of = _KINDS[kind]
        by_day: dict[date, list[dict]] = {}
        for row in rows:
            by_day.setdefault(_day_of(row), []).append(row)
        out: list[dict] = []
        try:
            for day, group in by_day.items():
                known = await self.redis.hmget(self._key(store, kind, day), [field_of(r) for r in group])
                out += [r for r, d in zip(group, known) if _text(d) != _digest(r, columns)]
        except Exception as exc:  # noqa: BLE001 — not knowing, send
            logger.warning("sync_flag_sent_unknown", store=store, error=str(exc)[:200])
            return list(rows)
        return out

    async def record(self, store: str, kind: str, rows: list[dict]) -> None:
        if not rows or self.redis is None:
            return
        columns, field_of = _KINDS[kind]
        by_day: dict[date, dict[str, str]] = {}
        for row in rows:
            by_day.setdefault(_day_of(row), {})[field_of(row)] = _digest(row, columns)
        try:
            for day, mapping in by_day.items():
                key = self._key(store, kind, day)
                await self.redis.hset(key, mapping=mapping)
                await self.redis.expire(key, _SENT_TTL)
        except Exception as exc:  # noqa: BLE001 — sent again next time
            logger.warning("sync_flag_sent_unrecorded", store=store, error=str(exc)[:200])

    async def seeds(self, store: str, day: date) -> set[str]:
        """The tables whose flag of ``day`` this store was sent."""
        if self.redis is None:
            return set()
        try:
            return {_text(f) for f in await self.redis.hkeys(self._key(store, "flag", day))}
        except Exception:  # noqa: BLE001 — the hourly repair prunes from the store
            return set()

    async def forget(self, store: str, seeds: list[tuple[str, date]]) -> None:
        if not seeds or self.redis is None:
            return
        by_day: dict[date, list[str]] = {}
        for table, day in seeds:
            by_day.setdefault(day, []).append(table)
        try:
            for day, tables in by_day.items():
                await self.redis.hdel(self._key(store, "flag", day), *tables)
        except Exception:  # noqa: BLE001
            pass


async def _waiting(redis: Any, store: str) -> Optional[tuple[datetime, str]]:
    """Until when a store that keeps failing is left alone, and its last error."""
    if redis is None:
        return None
    try:
        raw = _text(await redis.get(_BACKOFF_PREFIX + store))
        state = json.loads(raw) if raw else None
    except Exception:  # noqa: BLE001
        return None
    if not state:
        return None
    until = datetime.fromisoformat(state["until"])
    return (until, state.get("error") or "") if until > datetime.now(timezone.utc) else None


async def _note(redis: Any, store: str, error: Optional[str]) -> None:
    if redis is None:
        return
    key = _BACKOFF_PREFIX + store
    try:
        if error is None:
            await redis.delete(key)
            return
        raw = _text(await redis.get(key))
        failures = (json.loads(raw).get("failures", 0) if raw else 0) + 1
        until = datetime.now(timezone.utc) + _BACKOFF[min(failures, len(_BACKOFF)) - 1]
        await redis.set(key, json.dumps({"failures": failures, "until": until.isoformat(), "error": error[:300]}),
                        ex=_SENT_TTL)
    except Exception as exc:  # noqa: BLE001
        logger.warning("sync_flag_backoff_unrecorded", store=store, error=str(exc)[:200])


def _behind(rows: Iterable[dict]) -> list[str]:
    """The table-days of these rows, as an alert names them."""
    days = {(r["TARGET_TABLE"], _day_of(r)) for r in rows}
    return [f"{t} {d:%d/%m}" for t, d in sorted(days, key=lambda k: (k[1], k[0]))]


async def _send(
    store: str, hist: list[dict], flags: list[dict], seeds: list[tuple[str, date]],
    sent: _Sent, redis: Any, params: Optional[dict[str, Any]] = None,
) -> dict[str, Any]:
    """Write these rows to one store and drop these seeds; what it took and what it still lacks."""
    out: dict[str, Any] = {"status": "ok", "hist": 0, "flags": 0, "pruned": 0, "behind": []}
    if not (hist or flags or seeds):
        return out
    waiting = await _waiting(redis, store)
    if waiting is not None:
        until, error = waiting
        out["status"] = f"chờ thử lại sau {until.astimezone(_tz()):%H:%M}" + (f" — lỗi lần trước: {error}" if error else "")
        out["behind"] = _behind([*hist, *flags])
        return out
    timeout = settings.SYNC_FLAG_TIMEOUT_SEC
    progress: list[tuple[str, list[dict]]] = []
    if store == "oracle":
        write = functools.partial(write_oracle, params, hist, flags, progress)
        drop = functools.partial(drop_seeds_oracle, params, seeds)
    else:
        write = functools.partial(write_starrocks, hist, flags, progress)
        drop = functools.partial(drop_seeds_starrocks, seeds)
    refused: list[tuple[dict, str]] = []
    error: Optional[str] = None
    try:
        # The writers keep to the limit themselves; this only bounds a hang
        # they cannot see (a connect that never answers).
        refused = await asyncio.wait_for(asyncio.to_thread(write), timeout=3 * timeout + 15)
        if seeds:
            await asyncio.wait_for(asyncio.to_thread(drop), timeout=3 * timeout + 15)
            await sent.forget(store, seeds)
            out["pruned"] = len(seeds)
    except Exception as exc:  # noqa: BLE001 — the rows are sent again next time
        error = f"{type(exc).__name__}: {str(exc)[:200]}"
    bad = {_ident(row) for row, _ in refused}
    done: dict[str, list[dict]] = {"hist": [], "flag": []}
    for kind, rows in list(progress):
        done[kind] += [r for r in rows if _ident(r) not in bad]
    await sent.record(store, "hist", done["hist"])
    await sent.record(store, "flag", done["flag"])
    written = {id(r) for rows in done.values() for r in rows}
    out.update(hist=len(done["hist"]), flags=len(done["flag"]),
               behind=_behind(r for r in [*hist, *flags] if id(r) not in written))
    await _note(redis, store, error)
    if error:
        out["status"] = error
    elif refused:
        out["status"] = f"rejected {len(refused)}: {'; '.join(m for _, m in refused[:3])}"[:400]
    if out["hist"] or out["flags"] or out["pruned"]:
        logger.info("sync_flag_sent", store=store, hist=out["hist"], flags=out["flags"], pruned=out["pruned"])
    return out


async def _publish(
    conn: asyncpg.Connection, hist: list[dict], flags: list[dict],
    prune: Optional[dict[date, set[str]]] = None, *, redis: Any = None,
) -> dict[str, Any]:
    """Send each store the rows it was not sent yet.

    With ``prune`` (day → tables still owed), the seeds a store was sent for
    those days and that are owed no longer are dropped.
    """
    sent = _Sent(redis)
    result: dict[str, Any] = {"hist": len(hist), "flags": len(flags)}
    for store in _stores():
        todo_hist = await sent.unsent(store, "hist", hist)
        todo_flags = await sent.unsent(store, "flag", flags)
        seeds: list[tuple[str, date]] = []
        for day, keep in (prune or {}).items():
            seeds += [(t, day) for t in sorted(await sent.seeds(store, day) - keep)]
        if not (todo_hist or todo_flags or seeds):
            result[store] = "ok"
            continue
        params = None
        if store == "oracle":
            try:
                params = await _oracle_params(conn)
            except Exception as exc:  # noqa: BLE001
                params, missing = None, f"{type(exc).__name__}: {str(exc)[:200]}"
            else:
                missing = "no GOVDB connection"
            if params is None:
                result[store] = missing
                result.setdefault("sent", {})[store] = {"behind": _behind([*todo_hist, *todo_flags])}
                continue
        outcome = await _send(store, todo_hist, todo_flags, seeds, sent, redis, params)
        result[store] = outcome.pop("status")
        result.setdefault("sent", {})[store] = outcome
    return result


async def sync_runs(run_ids: Iterable[str], tables: Optional[Iterable[str]] = None) -> dict[str, Any]:
    """Write these runs' attempts and the day flags they touch. Never raises."""
    if not settings.SYNC_FLAG_ENABLED:
        return {"skipped": "disabled"}
    run_ids = [str(r) for r in run_ids]
    wanted = {_base(t) for t in tables} if tables else None
    try:
        conn = await asyncpg.connect(settings.DATABASE_URL.replace("postgresql+asyncpg://", "postgresql://", 1))
        try:
            mine = [a for a in await collect_attempts(conn, run_ids)
                    if wanted is None or a.values["TARGET_TABLE"] in wanted]
            keys = {a.key for a in mine}
            scheduled = await _scheduled(conn, {d for _, d in keys}) if keys else {}
            keys = {k for k in keys if k in scheduled}
            if not keys:
                return {"hist": 0, "flags": 0}
            grouped = await _attempts_for_days(conn, keys)
            hist, flags = _owed_rows(keys, grouped, scheduled)
            redis = _own_redis()
            try:
                result = await _publish(conn, hist, flags, redis=redis)
            finally:
                await _close(redis)
            if any(result.get(store) not in (None, "ok") for store in _stores()):
                # The worker sends what is missing within five minutes; say so meanwhile.
                logger.warning("sync_flag_write_incomplete", runs=sorted(run_ids), **result)
            return result
        finally:
            await conn.close()
    except Exception as exc:  # noqa: BLE001 — flags never fail a load
        logger.warning("sync_flag_failed", error=str(exc)[:300])
        return {"error": str(exc)[:300]}


async def maintain(days_back: int = 2, redis: Any = None) -> dict[str, Any]:
    """Send the stores what the records say changed: new seeds, lost writes, runs ended elsewhere.

    Every row of today's and tomorrow's schedules and of the recent runs is
    rebuilt from Postgres; only rows a store was not sent are written, so on
    a quiet tick neither store is touched.
    """
    if not settings.SYNC_FLAG_ENABLED:
        return {"skipped": "disabled"}
    own = redis is None
    redis = _own_redis() if own else redis
    try:
        conn = await asyncpg.connect(settings.DATABASE_URL.replace("postgresql+asyncpg://", "postgresql://", 1))
        try:
            today = datetime.now(_tz()).date()
            days = {today, today + timedelta(days=1)}
            since = datetime.combine(today - timedelta(days=days_back), datetime.min.time(), _tz())
            run_ids = [str(r["id"]) for r in await conn.fetch(
                "SELECT r.id FROM pipeline_runs r JOIN pipelines p ON p.id = r.pipeline_id "
                "WHERE p.pipeline_type = 'batch' AND r.created_at >= $1",
                since,
            )]
            attempts = await collect_attempts(conn, run_ids)
            scheduled = await _scheduled(conn, days | {a.key[1] for a in attempts})
            keys = {a.key for a in attempts if a.key in scheduled} | {k for k in scheduled if k[1] in days}
            grouped = await _attempts_for_days(conn, keys)
            hist, flags = _owed_rows(keys, grouped, scheduled)
            # A seed of today or tomorrow that is no longer owed (table taken
            # off its pipeline, schedule moved) would stay PENDING for good.
            prune = {day: {t for t, d in keys if d == day} for day in days}
            return await _publish(conn, hist, flags, prune=prune, redis=redis)
        finally:
            await conn.close()
    except Exception as exc:  # noqa: BLE001
        logger.warning("sync_flag_maintain_failed", error=str(exc)[:300])
        return {"error": str(exc)[:300]}
    finally:
        if own:
            await _close(redis)


# ─── tables ─────────────────────────────────────────────────────────────────

def starrocks_ddl() -> list[str]:
    flag, hist = _sr_table(settings.SYNC_FLAG_TABLE), _sr_table(settings.SYNC_FLAG_HIST_TABLE)
    return [
        f"""CREATE TABLE IF NOT EXISTS {flag} (
  `TARGET_TABLE` VARCHAR(255) NOT NULL COMMENT 'Bảng đích trên Lake (Iceberg)',
  `DATA_DATE` DATE NOT NULL COMMENT 'Ngày dữ liệu: ngày lịch chạy (giờ VN); lượt thử lại giữ ngày của lượt gốc',
  `PIPELINE_NAME` VARCHAR(200),
  `SOURCE_SYSTEM` VARCHAR(100) COMMENT 'Kết nối nguồn',
  `SOURCE_OBJECT` VARCHAR(300) COMMENT 'SCHEMA.TABLE ở nguồn',
  `TARGET_DB` VARCHAR(100),
  `LOAD_TYPE` VARCHAR(20) COMMENT 'FULL / INCREMENTAL / BACKFILL',
  `FLAG_DONE` TINYINT NOT NULL DEFAULT '0' COMMENT '1 = đã có bản nạp đầy đủ, đã đối chiếu số dòng, đang phục vụ',
  `STATUS` VARCHAR(20) NOT NULL COMMENT 'Lần chạy gần nhất: PENDING / QUEUED / RUNNING / PUBLISHING / SUCCESS / EMPTY (nguồn 0 dòng) / FAILED / CANCELED / SKIPPED',
  `EXPECTED_START` DATETIME COMMENT 'Giờ chạy theo lịch',
  `ATTEMPTS` INT NOT NULL DEFAULT '0',
  `LAST_RUN_ID` VARCHAR(36),
  `DONE_RUN_ID` VARCHAR(36),
  `FIRST_START_TIME` DATETIME,
  `LAST_START_TIME` DATETIME,
  `LAST_END_TIME` DATETIME,
  `DONE_TIME` DATETIME COMMENT 'Lúc dữ liệu bắt đầu được phục vụ',
  `SOURCE_COUNT` BIGINT COMMENT 'Số dòng nguồn trả về trong lần đọc (lần đạt)',
  `TARGET_COUNT` BIGINT COMMENT 'Số dòng đích lúc chuyển (lần đạt)',
  `COUNT_MATCH` TINYINT,
  `WATERMARK_COLUMN` VARCHAR(128),
  `WINDOW_FROM` VARCHAR(64),
  `WINDOW_TO` VARCHAR(64),
  `LAST_ERROR` STRING,
  `UPDATED_AT` DATETIME NOT NULL
) PRIMARY KEY (`TARGET_TABLE`, `DATA_DATE`)
COMMENT 'Cờ đồng bộ: mỗi bảng đích × ngày dữ liệu một dòng'
DISTRIBUTED BY HASH(`TARGET_TABLE`) BUCKETS 4""",
        f"""CREATE TABLE IF NOT EXISTS {hist} (
  `RUN_ID` VARCHAR(36) NOT NULL,
  `TARGET_TABLE` VARCHAR(255) NOT NULL,
  `DATA_DATE` DATE NOT NULL,
  `PIPELINE_ID` VARCHAR(36),
  `PIPELINE_NAME` VARCHAR(200),
  `RUN_NUMBER` INT,
  `TRIGGER_TYPE` VARCHAR(20) COMMENT 'SCHEDULE / MANUAL / RETRY / RECONCILE / EVENT',
  `PARENT_RUN_ID` VARCHAR(36),
  `ATTEMPT` INT COMMENT 'Lần thứ mấy trong ngày dữ liệu',
  `SOURCE_SYSTEM` VARCHAR(100),
  `SOURCE_OBJECT` VARCHAR(300),
  `TARGET_DB` VARCHAR(100),
  `LOAD_TYPE` VARCHAR(20),
  `LOAD_METHOD` VARCHAR(20) COMMENT 'ICEBERG_WAP (nhánh tạm rồi chuyển) / ICEBERG (ghi thẳng, lần nạp đầu)',
  `STATUS` VARCHAR(20) NOT NULL,
  `FLAG_DONE` TINYINT NOT NULL DEFAULT '0',
  `COUNT_MATCH` TINYINT,
  `WATERMARK_COLUMN` VARCHAR(128),
  `WINDOW_FROM` VARCHAR(64),
  `WINDOW_TO` VARCHAR(64),
  `START_TIME` DATETIME,
  `READ_END_TIME` DATETIME COMMENT 'Đọc nguồn xong — SeaTunnel trên Lake không báo riêng, để trống',
  `LOAD_END_TIME` DATETIME,
  `PUBLISH_TIME` DATETIME,
  `END_TIME` DATETIME,
  `DURATION_SEC` INT,
  `SOURCE_COUNT` BIGINT COMMENT 'Số dòng nguồn trả về trong lần đọc này',
  `LOADED_COUNT` BIGINT COMMENT 'Số dòng sink Iceberg đã commit',
  `TARGET_COUNT` BIGINT COMMENT 'Số dòng StarRocks đếm trên bản tạm lúc chuyển (cả bảng, dải hoặc các kỳ được thay)',
  `DIFF_COUNT` BIGINT,
  `DELETED_COUNT` BIGINT COMMENT 'Số dòng cũ của dải bị thay',
  `ERROR_MESSAGE` STRING,
  `SEATUNNEL_JOB_ID` VARCHAR(64),
  `DAGSTER_RUN_ID` VARCHAR(128),
  `CREATED_AT` DATETIME NOT NULL,
  `UPDATED_AT` DATETIME NOT NULL
) PRIMARY KEY (`RUN_ID`, `TARGET_TABLE`)
COMMENT 'Lịch sử đồng bộ: mỗi lần chạy × bảng một dòng'
DISTRIBUTED BY HASH(`RUN_ID`) BUCKETS 4""",
    ]


def oracle_ddl() -> list[str]:
    flag, hist = settings.SYNC_FLAG_ORACLE_TABLE, settings.SYNC_FLAG_HIST_ORACLE_TABLE
    return [
        f"""CREATE TABLE {flag} (
  TARGET_TABLE VARCHAR2(255) NOT NULL,
  DATA_DATE DATE NOT NULL,
  PIPELINE_NAME VARCHAR2(200),
  SOURCE_SYSTEM VARCHAR2(100),
  SOURCE_OBJECT VARCHAR2(300),
  TARGET_DB VARCHAR2(100),
  LOAD_TYPE VARCHAR2(20),
  FLAG_DONE NUMBER(1) DEFAULT 0 NOT NULL,
  STATUS VARCHAR2(20) NOT NULL,
  EXPECTED_START DATE,
  ATTEMPTS NUMBER(6) DEFAULT 0 NOT NULL,
  LAST_RUN_ID VARCHAR2(36),
  DONE_RUN_ID VARCHAR2(36),
  FIRST_START_TIME TIMESTAMP(6),
  LAST_START_TIME TIMESTAMP(6),
  LAST_END_TIME TIMESTAMP(6),
  DONE_TIME TIMESTAMP(6),
  SOURCE_COUNT NUMBER(20),
  TARGET_COUNT NUMBER(20),
  COUNT_MATCH NUMBER(1),
  WATERMARK_COLUMN VARCHAR2(128),
  WINDOW_FROM VARCHAR2(64),
  WINDOW_TO VARCHAR2(64),
  LAST_ERROR VARCHAR2(4000),
  UPDATED_AT TIMESTAMP(6) NOT NULL,
  CONSTRAINT PK_{flag} PRIMARY KEY (TARGET_TABLE, DATA_DATE)
)""",
        f"CREATE INDEX IX_{flag}_DATE ON {flag} (DATA_DATE)",
        f"""CREATE TABLE {hist} (
  RUN_ID VARCHAR2(36) NOT NULL,
  TARGET_TABLE VARCHAR2(255) NOT NULL,
  DATA_DATE DATE NOT NULL,
  PIPELINE_ID VARCHAR2(36),
  PIPELINE_NAME VARCHAR2(200),
  RUN_NUMBER NUMBER(10),
  TRIGGER_TYPE VARCHAR2(20),
  PARENT_RUN_ID VARCHAR2(36),
  ATTEMPT NUMBER(6),
  SOURCE_SYSTEM VARCHAR2(100),
  SOURCE_OBJECT VARCHAR2(300),
  TARGET_DB VARCHAR2(100),
  LOAD_TYPE VARCHAR2(20),
  LOAD_METHOD VARCHAR2(20),
  STATUS VARCHAR2(20) NOT NULL,
  FLAG_DONE NUMBER(1) DEFAULT 0 NOT NULL,
  COUNT_MATCH NUMBER(1),
  WATERMARK_COLUMN VARCHAR2(128),
  WINDOW_FROM VARCHAR2(64),
  WINDOW_TO VARCHAR2(64),
  START_TIME TIMESTAMP(6),
  READ_END_TIME TIMESTAMP(6),
  LOAD_END_TIME TIMESTAMP(6),
  PUBLISH_TIME TIMESTAMP(6),
  END_TIME TIMESTAMP(6),
  DURATION_SEC NUMBER(10),
  SOURCE_COUNT NUMBER(20),
  LOADED_COUNT NUMBER(20),
  TARGET_COUNT NUMBER(20),
  DIFF_COUNT NUMBER(20),
  DELETED_COUNT NUMBER(20),
  ERROR_MESSAGE VARCHAR2(4000),
  SEATUNNEL_JOB_ID VARCHAR2(64),
  DAGSTER_RUN_ID VARCHAR2(128),
  CREATED_AT TIMESTAMP(6) NOT NULL,
  UPDATED_AT TIMESTAMP(6) NOT NULL,
  CONSTRAINT PK_{hist} PRIMARY KEY (RUN_ID, TARGET_TABLE)
)""",
        f"CREATE INDEX IX_{hist}_DATE ON {hist} (DATA_DATE)",
        f"CREATE INDEX IX_{hist}_TABLE ON {hist} (TARGET_TABLE)",
    ]
