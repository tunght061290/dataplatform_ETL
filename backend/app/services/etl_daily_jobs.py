"""Today's daily automatic jobs, counted once per pipeline.

This view deliberately follows jobs and their latest scheduled execution today.
It reuses the table publication/check evaluator without exposing its internal
schedule-accounting vocabulary to operators.
"""
from __future__ import annotations

from collections import Counter
from datetime import date, datetime, time, timedelta, timezone
import re
from zoneinfo import ZoneInfo

from croniter import croniter

from app.services.etl_digest_state import (
    _aware, _clock, _datetime, _evaluate_occurrence, _iso,
)

STATES = ("ready", "failed", "running", "waiting", "missing", "verifying", "unknown", "not_due")
AUTOMATIC = {"schedule", "auto_retry", "reconcile", "event"}
_T0 = re.compile(r"(?:^|[^a-z0-9])t[+_-]?0(?:$|[^a-z0-9])", re.I)


def _metadata(run):
    return run.get("metadata") or run.get("run_metadata") or {}


def _day(value):
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if not value:
        return None
    raw = str(value)
    try:
        return datetime.strptime(raw, "%Y%m%d").date() if len(raw) == 8 else date.fromisoformat(raw[:10])
    except ValueError:
        return None


def _normal_daily(expression):
    if not isinstance(expression, str):
        return False
    parts = expression.split()
    return (len(parts) == 5 and all(value in {"*", "*/1"} for value in parts[2:])
            and croniter.is_valid(expression))


def _automatic(run, by_id, visited=None):
    """Whether the run does an automatic job's own work.

    Besides the automatic triggers, an operator's re-run of a failed automatic
    run: it finishes that run's work for the same day (seven jobs re-run by
    hand after a sink incident otherwise stayed "failed" all day).
    A manual run of its own, a T0 or a history reload still does not count.
    """
    meta = _metadata(run)
    trigger = str(run.get("triggered_by") or "").lower()
    if trigger not in AUTOMATIC and trigger != "manual":
        return False
    text = " ".join(str(value or "") for value in (
        run.get("run_scope"), run.get("scope"), run.get("trigger_reason"),
        meta.get("run_scope"), (meta.get("trigger_request") or {}).get("reason"),
    ))
    if _T0.search(text):
        return False
    request = meta.get("trigger_request") or {}
    backfill = bool(run.get("is_backfill") or request.get("backfill_from")
                    or request.get("backfill_tables") or run.get("scope") == "backfill"
                    or str(run.get("run_scope") or "").lower() == "backfill")
    parent_id = str(run.get("parent_run_id") or "")
    if trigger in {"auto_retry", "manual"}:
        # The collector marks a retry that reloads exactly its parent's slice
        # (`_automatic_retry_slice`, `_manual_retry_slice`).
        if backfill and not run.get("backfill_is_retry_slice"):
            return False
        seen = set() if visited is None else visited
        if not parent_id or parent_id in seen or len(seen) > 32:
            return False
        parent = by_id.get(parent_id)
        if parent is None or str(parent.get("pipeline_id")) != str(run.get("pipeline_id")):
            return False
        seen.add(parent_id)
        return _automatic(parent, by_id, seen)
    return not backfill


def _identity(run, by_id, visited=None):
    meta = _metadata(run)
    explicit = _datetime(run.get("scheduled_occurrence") or meta.get("scheduled_occurrence")
                         or (meta.get("scheduled_readiness") or {}).get("occurrence"))
    # A retry, automatic or by hand, does its parent's occurrence.
    if explicit is not None and run.get("triggered_by") not in ("auto_retry", "manual"):
        return explicit
    parent_id = str(run.get("parent_run_id") or "")
    seen = set() if visited is None else visited
    if not parent_id or parent_id in seen or len(seen) > 32:
        return explicit
    parent = by_id.get(parent_id)
    if parent is None or str(parent.get("pipeline_id")) != str(run.get("pipeline_id")):
        return None
    seen.add(parent_id)
    return _identity(parent, by_id, seen) or explicit


def _retry_day_matches(run, by_id, selected_day):
    """A new automatic retry must not repurpose yesterday's manual/data work."""
    allowed_days = selected_day if isinstance(selected_day, set) else {selected_day}
    seen = set()
    while run.get("triggered_by") in ("auto_retry", "manual"):
        parent_id = str(run.get("parent_run_id") or "")
        if not parent_id or parent_id in seen or len(seen) > 32:
            return False
        seen.add(parent_id)
        run = by_id.get(parent_id) or {}
        parent_day = _day(run.get("run_date") or _metadata(run).get("run_date"))
        if parent_day is not None and parent_day not in allowed_days:
            return False
    return True


def _cycle_settled(pipe, at, tz):
    """Tables a start-condition table's schedule does not owe at ``at``, with why.

    The scheduler's rule (`readiness_schedule_gate`, `shared_period`) for a
    table with a start condition whose slice several occurrences in a row
    load: while a later occurrence loads the same slice, a source not ready
    yet is asked once and the table is left to it. The cycle's last
    occurrence still owes it. Without this, a monthly slice loaded on one of
    its evenings kept every other evening's report waiting for that table,
    and the day never closed. Whether the source has finished the slice is
    the scheduler's to ask; the report reads only what was collected.
    """
    from types import SimpleNamespace

    from app.modules.pipeline.readiness_template import shared_period

    cron = pipe.get("cron_expression")
    out = {}
    for tid, info in (pipe.get("cycle_tables") or {}).items():
        if not cron:
            break
        table = SimpleNamespace(sync_mode=info.get("sync_mode"), watermark_initial=info.get("watermark_initial"),
                                watermark_value_kind=info.get("watermark_value_kind"))
        if shared_period(table, cron, at.astimezone(tz))[1]:
            out[str(tid)] = "lát cắt này còn được nạp ở các lượt sau trong kỳ, khi nguồn sẵn sàng"
    return out


def _snapshot_delay(pipe):
    if not pipe.get("snapshot_windows"):
        return timedelta()
    value = pipe.get("snapshot_delay_minutes", 0)
    if isinstance(value, bool) or not isinstance(value, (int, float)) or value < 0 or int(value) != value:
        raise ValueError("Invalid snapshot schedule delay")
    return timedelta(minutes=value)


def _scheduled_times(pipe, day, tz, by_pipeline, seen=None):
    seen = set() if seen is None else seen
    pid = str(pipe["id"])
    if pid in seen:
        return None, "dependency_cycle"
    seen.add(pid)
    if pipe.get("status", "active") != "active":
        return None, "inactive"
    if _T0.search(str(pipe.get("name") or "")):
        return None, "manual"
    windows = pipe.get("snapshot_windows")
    if windows:
        delay = _snapshot_delay(pipe)
        # The snapshot named yesterday 23:00 may be loaded today 00:30.
        # Shift business windows first, then select the actual execution day.
        whole_days = delay.days
        business_days = (day - timedelta(days=whole_days + 1), day - timedelta(days=whole_days))
        times = {datetime.combine(base_day, _clock(str(window)), tzinfo=tz) + delay
                 for base_day in business_days for window in windows}
        return sorted(at for at in times if at.astimezone(tz).date() == day), None
    if pipe.get("schedule_type") == "event":
        upstream = by_pipeline.get(str(pipe.get("depends_on_pipeline_id") or ""))
        if upstream is None:
            return None, "manual"
        return _scheduled_times(upstream, day, tz, by_pipeline, seen)
    if pipe.get("schedule_type") != "cron":
        return None, "manual"
    expression = pipe.get("cron_expression")
    if not isinstance(expression, str) or len(expression.split()) != 5:
        raise ValueError("Invalid automatic schedule")
    if not croniter.is_valid(expression):
        raise ValueError("Invalid automatic schedule")
    if not _normal_daily(expression):
        return None, "non_daily"
    spans = _configurations_during(pipe, day, tz)
    if spans is None:
        return _cron_day_times(expression, day, tz), None
    # The schedule was edited that day: each time counts under the cron that
    # was in force when it came round. BSS_DAILY_FULLLOAD_QLSC_VIEWS went
    # from 07:00 to 04:00 at 14:49 on 06/11/2026; its 07:00 run had loaded,
    # yet the report judged the day by 04:00 alone, found nothing and posted
    # "chưa có kết quả hôm nay" a minute after the edit.
    times = set()
    for since, until, config in spans:
        cron = config.get("cron_expression")
        if (config.get("status", "active") != "active" or config.get("schedule_type") != "cron"
                or not _normal_daily(cron)):
            continue
        times.update(at for at in _cron_day_times(cron, day, tz) if since <= at < until)
    return sorted(times), None


def _cron_day_times(expression, day, tz):
    start = datetime.combine(day, time(), tzinfo=tz)
    end = start + timedelta(days=1)
    iterator = croniter(expression, start - timedelta(microseconds=1))
    times = []
    for _ in range(1441):
        at = iterator.get_next(datetime)
        if at >= end:
            return times
        times.append(at)
    raise ValueError("Daily job has too many scheduled times")


def _configurations_during(pipe, day, tz):
    """``[(from, until, configuration)]`` covering `day` when the job was edited that day, else None.

    `revisions` (from the collector) are the saved configurations with the time
    each took effect; the job as it is now applies after the last of them.
    """
    start = datetime.combine(day, time(), tzinfo=tz)
    end = start + timedelta(days=1)
    timeline = []
    for revision in pipe.get("revisions") or []:
        if not isinstance(revision, dict) or not isinstance(revision.get("config"), dict):
            continue
        at = _datetime(revision.get("effective_at") or revision.get("created_at"))
        if at is not None:
            timeline.append((at, revision["config"]))
    timeline.sort(key=lambda item: item[0])
    if not any(start < at < end for at, _config in timeline):
        return None
    spans = []
    for index, (at, config) in enumerate(timeline):
        last = index + 1 == len(timeline)
        until = end if last else min(timeline[index + 1][0], end)
        since = max(at, start)
        if since < until:
            spans.append((since, until, pipe if last else config))
    return spans


def _reconciliation_reason(result):
    tables = result.get("tables") or []
    if not tables or not all(table.get("published") is True for table in tables):
        return None
    if any(table.get("state") == "failed" and not table.get("checks") for table in tables):
        return None
    for table in tables:
        status = str(table.get("reconciliation_status") or "").upper()
        count = table.get("reconciliation_unmatch_count")
        if (table.get("checks", {}).get("reconciliation") == "failed"
                and (status in {"UNMATCH", "MISMATCH"} or (type(count) is int and count > 0))):
            return "đã nạp xong, số dòng nguồn và đích chưa khớp"
    if any(str(table.get("reconciliation_status") or "").upper() == "ERROR"
           or table.get("checks", {}).get("reconciliation") == "error" for table in tables):
        return "đã nạp xong, chưa kiểm tra được số dòng"
    if any(table.get("checks", {}).get("reconciliation") == "pending" for table in tables):
        return "đã nạp xong, đang chờ kiểm tra số dòng"
    if any(table.get("checks", {}).get("reconciliation") == "failed" for table in tables):
        return "đã nạp xong, kết quả kiểm tra số dòng chưa đạt"
    return None


def _reason(result):
    state = result["state"]
    if state == "ready":
        return "đã nạp xong, các kiểm tra bắt buộc đạt"
    reconciliation_reason = _reconciliation_reason(result)
    if reconciliation_reason and state in {"failed", "verifying", "unknown"}:
        return reconciliation_reason
    if state == "failed":
        checks = [table.get("checks", {}) for table in result.get("tables", [])]
        if any("failed" in check.values() for check in checks):
            return "kiểm tra chất lượng dữ liệu chưa đạt"
        return "nạp dữ liệu gặp lỗi"
    if state == "running":
        return "đang nạp dữ liệu hoặc chờ hệ thống thực thi"
    if state == "waiting":
        return "chờ dữ liệu nguồn"
    if state == "verifying":
        if any(table.get("published") is False for table in result.get("tables", [])):
            return "đang hoàn tất đưa dữ liệu vào sử dụng"
        return "đã nạp xong, đang chờ kết quả kiểm tra"
    if state == "missing":
        return "chưa có kết quả hôm nay"
    if state == "not_due":
        return "chưa đến giờ chạy"
    # "Not enough information" read as "the report is broken" — say instead
    # how far the load got, which is what the reader needs to decide whether
    # to look now or wait.
    tables = result.get("tables") or []
    total = len(tables)
    loaded = sum(1 for table in tables if table.get("published") is True)
    if total and any(table.get("state") == "running" for table in tables):
        return f"đang chạy, đã nạp {loaded}/{total} bảng"
    if total and loaded == total:
        return f"đã nạp xong {loaded}/{total} bảng, chưa xác nhận xong đối soát"
    if loaded:
        return f"đã nạp {loaded}/{total} bảng, phần còn lại chưa xác nhận"
    return "chưa xác nhận xong kết quả hôm nay"


def _source_wait(pipe, latest, runs, now):
    """What the latest occurrence is waiting for at its source, or None.

    Either the scheduler's start-condition gate still holds it — the pipeline's
    next run time sits between that occurrence and the following one, the
    same reading the reconciler uses — or a run gave up waiting for it.
    """
    if latest is None:
        return None
    conditions = pipe.get("start_conditions") or []
    gave_up = [run["source_wait"] for run in runs if run.get("source_wait")]
    held = False
    next_at = _datetime(pipe.get("next_run_at"))
    expression = pipe.get("cron_expression")
    if conditions and next_at is not None and isinstance(expression, str) and croniter.is_valid(expression):
        following = croniter(expression, latest).get_next(datetime)
        held = latest < next_at < following and next_at > now - timedelta(minutes=30)
    if not gave_up and not held:
        return None
    checks = [item.get("check") for item in gave_up if item.get("check")] or [c.get("name") for c in conditions]
    sources = [item.get("source") for item in gave_up if item.get("source")] or [c.get("source") for c in conditions]
    return {"checks": list(dict.fromkeys(c for c in checks if c)),
            "sources": list(dict.fromkeys(src for src in sources if src)),
            "since": _iso(latest), "expired": bool(gave_up) and not held}


def _source_wait_reason(wait, tz):
    since = _datetime(wait.get("since"))
    clock = since.astimezone(tz).strftime("%H:%M") if since else "?"
    source = ", ".join(wait.get("sources") or []) or "nguồn"
    checks = "; ".join(wait.get("checks") or [])
    text = f"chờ nguồn {source} từ {clock}" + (f": {checks}" if checks else "")
    if wait.get("expired"):
        text += " — hết giờ chờ, tự kiểm lại 30 phút/lần"
    return text


def build_daily_jobs(
    *, pipelines, runs, now: datetime, deployment="SS", observed_at=None,
    report_date: date | str | None = None, timezone_name="Asia/Ho_Chi_Minh",
    max_snapshot_age_seconds=900, default_deadline_minutes=360,
) -> dict:
    """Daily automatic inventory and current results for a local calendar day.

    An automatic legacy run with today's business date can serve its unique
    scheduled time without an exact historical scheduler identifier. Manual,
    T0 and standalone backfill activity never contributes to this view, except
    an operator's re-run of a failed automatic run. An automatic subset retry
    can repair its automatic parent's same data. A table the scheduler leaves
    to a later occurrence of the same slice is not owed yet (`_cycle_settled`).
    """
    _aware(now, "now")
    if max_snapshot_age_seconds < 0 or default_deadline_minutes < 0:
        raise ValueError("Snapshot age and deadline must be non-negative")
    tz = ZoneInfo(timezone_name)
    selected_day = _day(report_date) if report_date is not None else now.astimezone(tz).date()
    if selected_day is None:
        raise ValueError("report_date must be a calendar date")
    observed = _datetime(observed_at)
    age = (now - observed).total_seconds() if observed else None
    fresh = age is not None and -60 <= age <= max_snapshot_age_seconds
    by_pipeline = {str(pipe["id"]): pipe for pipe in pipelines}
    by_run = {str(run["id"]): run for run in runs if run.get("id") is not None}
    allowed = [run for run in runs if _automatic(run, by_run)]
    schedules, excluded, warnings = {}, Counter(), []
    for pid, pipe in by_pipeline.items():
        try:
            times, exclusion = _scheduled_times(pipe, selected_day, tz, by_pipeline)
        except (ValueError, TypeError, KeyError, OverflowError):
            times, exclusion = [], None
            warnings.append(f"{pipe.get('name', pid)}: chưa đọc được giờ chạy tự động")
        if exclusion:
            excluded[exclusion] += 1
        else:
            schedules[pid] = times
    jobs = []
    for pid, times in schedules.items():
        pipe = by_pipeline[pid]
        due = [at for at in times if at <= now]
        upcoming = [at for at in times if at > now]
        latest = due[-1] if due else None
        grouped = {at: [] for at in due}
        ambiguous = []
        assigned = {}
        candidates = [run for run in allowed if str(run.get("pipeline_id")) == pid] if due else []
        candidates.sort(key=lambda run: _datetime(run.get("created_at") or run.get("started_at")) or now)
        for run in candidates:
            created = _datetime(run.get("created_at") or run.get("started_at"))
            finished = _datetime(run.get("finished_at"))
            if (created and created > now) or (finished and finished > now):
                continue
            meta = _metadata(run)
            business_day = _day(run.get("run_date") or meta.get("run_date"))
            at = _identity(run, by_run)
            if at is not None:
                base_day = at.astimezone(tz).date()
                at += _snapshot_delay(pipe)
                if at.astimezone(tz).date() != selected_day or at not in grouped:
                    continue
                allowed_days = {selected_day, base_day} if pipe.get("snapshot_windows") else {selected_day}
                if business_day is not None and business_day not in allowed_days:
                    continue
                if not _retry_day_matches(run, by_run, allowed_days):
                    continue
            else:
                parent_id = str(run.get("parent_run_id") or "")
                at = assigned.get(parent_id)
                if at is None and created is not None and created.astimezone(tz).date() == selected_day:
                    # The business date can identify a single daily dispatch;
                    # multiple possible dispatches still need stronger evidence.
                    possible = [candidate for candidate in due if candidate <= created]
                    allowed_days = {selected_day}
                    if possible and pipe.get("snapshot_windows"):
                        allowed_days.add((possible[-1] - _snapshot_delay(pipe)).astimezone(tz).date())
                    if business_day is not None and business_day not in allowed_days:
                        continue
                    if not _retry_day_matches(run, by_run, allowed_days):
                        continue
                    if business_day in allowed_days and len(possible) == 1:
                        at = possible[0]
                    elif possible:
                        ambiguous.append((possible[-1], run))
                if at is not None:
                    allowed_days = {selected_day}
                    if pipe.get("snapshot_windows"):
                        allowed_days.add((at - _snapshot_delay(pipe)).astimezone(tz).date())
                    if business_day is not None and business_day not in allowed_days:
                        continue
                    if not _retry_day_matches(run, by_run, allowed_days):
                        continue
            if at in grouped:
                grouped[at].append(run)
                if run.get("id") is not None:
                    assigned[str(run["id"])] = at
        if latest is None:
            result = {"state": "not_due" if times else "unknown", "tables": [], "tables_ready": 0,
                      "tables_expected": len(pipe.get("table_ids") or ["__pipeline__"]), "run_ids": [], "recovered": False}
        else:
            result = _evaluate_occurrence(pipe, {}, latest, grouped[latest], now, deployment, default_deadline_minutes,
                                          settled=_cycle_settled(pipe, latest, tz))
            if result["state"] == "missing" and any(at == latest for at, _ in ambiguous):
                result["state"] = "unknown"
            if any(run.get("waiting_readiness") for run in grouped[latest]) and result["state"] in {"missing", "unknown"}:
                result["state"] = "waiting"
        source_wait = _source_wait(pipe, latest, grouped[latest] if latest else [], now)
        if source_wait and latest is not None and result["state"] in {"missing", "unknown", "waiting"}:
            result["state"] = "waiting"
        elif source_wait and result["state"] != "waiting":
            source_wait = None
        if pipe.get("evidence_errors"):
            result.update(state="unknown", recovered=False)
        if not fresh:
            result.update(state="unknown", tables_ready=0, recovered=False)
        next_at = upcoming[0] if upcoming else None
        deadline = latest + timedelta(minutes=float(pipe.get("deadline_minutes", default_deadline_minutes))) if latest else None
        job = {
            "pipeline_id": pid, "pipeline_name": pipe.get("name", pid), "name": pipe.get("name", pid),
            "state": result["state"], "reason": _reason(result),
            "due_time": _iso(latest) if latest else None, "next_run_at": _iso(next_at) if next_at else None,
            "scheduled_times": [_iso(at) for at in times], "upcoming_times": [_iso(at) for at in upcoming],
            "deadline_at": _iso(deadline) if deadline else None,
            "overdue": bool(deadline and now >= deadline and result["state"] not in {"ready", "not_due"}),
            "tables": result["tables"], "tables_ready": result["tables_ready"], "tables_expected": result["tables_expected"],
            "run_ids": result["run_ids"], "recovered": result["recovered"],
            # Who brought a failed job back: the platform, or someone re-running it by hand.
            "recovered_by": ("manual" if any(str(r.get("triggered_by") or "").lower() == "manual"
                                             for r in grouped[latest]) else "auto")
                            if latest and result["recovered"] else None,
            "run_number": grouped[latest][-1].get("run_number") if latest and grouped[latest] else None,
            "depends_on_pipeline_id": pipe.get("depends_on_pipeline_id"),
            "source_wait": source_wait,
        }
        if source_wait:
            job["reason"] = _source_wait_reason(source_wait, tz)
        if not fresh:
            job["reason"] = "chưa lấy được trạng thái mới từ hệ thống"
        jobs.append(job)
    job_by_id = {job["pipeline_id"]: job for job in jobs}
    for job in jobs:
        parent = job_by_id.get(str(job.get("depends_on_pipeline_id") or ""))
        if parent and job["state"] == "missing" and parent["state"] not in {"ready", "not_due"}:
            job.update(state="waiting", reason=f"chờ job {parent['pipeline_name']} hoàn tất")
    jobs.sort(key=lambda job: (job["pipeline_name"], job["pipeline_id"]))
    counts = Counter(job["state"] for job in jobs)
    due_count = sum(bool(job["due_time"]) for job in jobs)
    summary = {state: counts[state] for state in STATES}
    summary.update(total_jobs=len(jobs), due_jobs=due_count,
                   tables_ready=sum(job["tables_ready"] for job in jobs),
                   tables_expected=sum(job["tables_expected"] for job in jobs),
                   recovered=sum(job["recovered"] for job in jobs), overdue=sum(job["overdue"] for job in jobs))
    summary["due_complete"] = fresh and not warnings and due_count > 0 and all(job["state"] == "ready" for job in jobs if job["due_time"])
    summary["all_complete"] = bool(jobs) and fresh and not warnings and all(job["state"] == "ready" and not job["upcoming_times"] for job in jobs)
    return {"deployment": deployment, "date": selected_day.isoformat(), "report_date": selected_day.isoformat(),
            "timezone": timezone_name, "generated_at": _iso(now), "observed_at": _iso(observed) if observed else None,
            "coverage": {"fresh": fresh, "status": "fresh" if fresh else "unknown", "age_seconds": max(0, int(age)) if age is not None else None},
            "summary": summary, "jobs": jobs, "excluded": dict(excluded), "warnings": warnings}
