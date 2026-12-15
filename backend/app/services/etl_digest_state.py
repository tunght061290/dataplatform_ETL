"""Pure schedule accounting for operational ETL digests.

The collector supplies evidence, never the denominator. Expected occurrences
come from the schedule valid at that instant. A retry only replaces the tables
it actually attempted, and neither a terminal run nor equal row counts alone
constitute proof that a table was published and checked.

All input/output is serializable dictionaries (datetimes may also be supplied
as ISO strings). This module does not read a database or send notifications.
"""
from __future__ import annotations

from collections import Counter
from datetime import datetime, time, timedelta, timezone
import json
from typing import Any
from zoneinfo import ZoneInfo

from croniter import croniter

STATES = ("ready", "failed", "running", "waiting", "missing", "verifying", "unknown")
_FAILED = {"failed", "partial_success", "canceled", "cancelled", "error", "skipped"}
_RUNNING = {"running", "pending", "queued", "canceling", "preparing"}
_WAITING = {"waiting", "waiting_source", "waiting_readiness"}
_STATE_LABELS = {
    "ready": "đạt", "failed": "lỗi", "running": "đang chạy", "waiting": "chờ nguồn",
    "missing": "chưa có lượt", "verifying": "chờ kiểm tra/publish", "unknown": "chưa xác định",
}


def _datetime(value: Any) -> datetime | None:
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        parsed = value
    else:
        try:
            parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        except (ValueError, TypeError):
            return None
    # Database timestamps are UTC when supplied without an offset. Schedule
    # boundaries themselves are required to be aware by the public API.
    return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed


def _iso(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat()


def _aware(value: datetime, label: str) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None:
        raise ValueError(f"{label} must be a timezone-aware datetime")
    return value


def _clock(value: str) -> time:
    try:
        compact = value.replace(":", "")
        if len(compact) != 4:
            raise ValueError
        return time(int(compact[:2]), int(compact[2:]))
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Invalid local time: {value!r}; expected HH:MM or HHMM") from exc


def digest_window(
    now: datetime, *, mode: str = "daily", cutoff: str = "07:30",
    night_start: str = "18:00", timezone_name: str = "Asia/Ho_Chi_Minh",
) -> tuple[datetime, datetime]:
    """Last closed daily/night window, inclusive start and exclusive end.

    Daily means the 24-hour operational cycle ending at the configured local
    cutoff. It includes yesterday's afternoon and both HRM windows. A morning
    report therefore never claims that today's afternoon schedule is missing.
    """
    local = _aware(now, "now").astimezone(ZoneInfo(timezone_name))
    end = datetime.combine(local.date(), _clock(cutoff), tzinfo=local.tzinfo)
    if end > local:
        end -= timedelta(days=1)
    if mode == "daily":
        return end - timedelta(days=1), end
    if mode == "night":
        start = datetime.combine(end.date(), _clock(night_start), tzinfo=local.tzinfo)
        if start >= end:
            start -= timedelta(days=1)
        return start, end
    raise ValueError("mode must be 'daily' or 'night'")


def _scope(value: Any) -> str:
    if value in (None, "", {}):
        return ""
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)


def _versions(pipeline: dict, start: datetime, end: datetime):
    """Yield schedule/config versions intersecting the requested window."""
    revisions = pipeline.get("revisions") or []
    if not revisions:
        effective = _datetime(pipeline.get("effective_at") or pipeline.get("created_at"))
        yield max(start, effective) if effective else start, end, pipeline
        return
    versions = []
    for revision in revisions:
        effective = _datetime(revision.get("effective_at") or revision.get("created_at"))
        if effective is not None:
            config = {key: value for key, value in pipeline.items() if key != "revisions"}
            config.update(revision.get("config") or {})
            versions.append((effective, int(revision.get("version") or 0), config))
    versions.sort(key=lambda item: (item[0], item[1]))
    if not versions:
        raise ValueError("Không có phiên bản lịch với thời điểm hiệu lực hợp lệ")
    for index, (effective, _version, config) in enumerate(versions):
        until = versions[index + 1][0] if index + 1 < len(versions) else end
        lo, hi = max(start, effective), min(end, until)
        if lo < hi:
            yield lo, hi, config


def _expected(pipeline: dict, start: datetime, end: datetime, tz: ZoneInfo):
    """Yield (scheduled_at, config, occurrence overrides), without reading runs."""
    for lo, hi, config in _versions(pipeline, start, end):
        if lo >= hi or config.get("status", "active") != "active":
            continue
        explicit = config.get("occurrences")
        if explicit is not None:
            for entry in explicit:
                spec = entry if isinstance(entry, dict) else {"scheduled_at": entry}
                at = _datetime(spec.get("scheduled_at") or spec.get("scheduled_occurrence"))
                if at is None:
                    raise ValueError("Kỳ dự kiến thiếu scheduled_at hợp lệ")
                if lo <= at < hi:
                    yield at, config, spec
            continue
        windows = config.get("snapshot_windows")
        if windows:
            day = lo.astimezone(tz).date()
            last_day = hi.astimezone(tz).date()
            while day <= last_day:
                for window in windows:
                    at = datetime.combine(day, _clock(str(window)), tzinfo=tz)
                    if lo <= at < hi:
                        yield at, config, {}
                day += timedelta(days=1)
            continue
        if config.get("schedule_type") != "cron":
            continue
        expression = config.get("cron_expression")
        if not expression or len(expression.split()) != 5 or not croniter.is_valid(expression):
            raise ValueError("Cron không hợp lệ")
        iterator = croniter(expression, lo.astimezone(tz) - timedelta(microseconds=1))
        for _ in range(10001):
            at = iterator.get_next(datetime)
            if at >= hi:
                break
            yield at, config, {}
        else:
            raise ValueError("Quá 10.000 kỳ trong một cửa sổ báo cáo")


def _run_identity(run: dict, all_runs: dict[str, dict], visited: set[str] | None = None):
    if run.get("identity_unverified"):
        return None
    metadata = run.get("metadata") or run.get("run_metadata") or {}
    readiness = metadata.get("scheduled_readiness") or {}
    at = _datetime(run.get("scheduled_occurrence") or metadata.get("scheduled_occurrence")
                   or readiness.get("occurrence"))
    scope = run.get("scope", metadata.get("scope"))
    if at is not None and (scope is not None or not run.get("parent_run_id")):
        return _iso(at), _scope(scope)
    parent_id = str(run.get("parent_run_id") or "")
    visited = set() if visited is None else visited
    if not parent_id or parent_id in visited or len(visited) > 32:
        return None
    parent = all_runs.get(parent_id)
    if parent is None or str(parent.get("pipeline_id")) != str(run.get("pipeline_id")):
        return None
    visited.add(parent_id)
    identity = _run_identity(parent, all_runs, visited)
    if identity and at is not None and _iso(at) != identity[0]:
        return None
    if identity and scope is not None and _scope(scope) != identity[1]:
        return None
    return identity


def _check_status(value: Any) -> str:
    if isinstance(value, dict):
        value = value.get("status")
    if value is True:
        return "passed"
    if value is False:
        return "failed"
    normalized = str(value or "unknown").lower()
    if normalized in {"passed", "pass", "match", "success", "ok", "ready"}:
        return "passed"
    if normalized == "error":
        return "error"
    if normalized in {"failed", "fail", "unmatch", "partial_match", "mismatch"}:
        return "failed"
    if normalized in {"pending", "not_checked", "running", "waiting"}:
        return "pending"
    return "unknown"


def _plausible_unverified(run: dict, at: datetime, config: dict, spec: dict,
                         tz: ZoneInfo) -> bool:
    """Locate an ambiguous automatic run without accepting its result as proof.

    A legacy scheduler may have created a real run without recording which
    occurrence it served. Its creation instant can explain why a slot's result
    is unknown, but must never make that slot ready. Restrict the explanation
    to that one schedule cycle, rather than poisoning every run of a pipeline.
    """
    if (not run.get("identity_unverified") or run.get("triggered_by") != "schedule"
            or run.get("parent_run_id") or run.get("is_retry")):
        return False
    if _scope(run.get("scope")) != _scope(spec.get("scope", config.get("scope"))):
        return False
    created = _datetime(run.get("created_at") or run.get("started_at"))
    if created is None or created < at:
        return False
    candidates = run.get("occurrence_candidates")
    if candidates is not None:
        return any(_datetime(candidate) == at for candidate in candidates)
    expression = config.get("cron_expression")
    if config.get("schedule_type") == "cron" and expression and not config.get("snapshot_windows"):
        following = croniter(expression, at.astimezone(tz)).get_next(datetime)
    elif config.get("snapshot_windows"):
        day = at.astimezone(tz).date()
        possible = [datetime.combine(day + timedelta(days=offset), _clock(str(window)), tzinfo=tz)
                    for offset in (0, 1) for window in config["snapshot_windows"]]
        following = min(candidate for candidate in possible if candidate > at)
    else:
        # An event/manual schedule has no independent cycle boundary. Its
        # collector must provide explicit occurrence candidates instead.
        return False
    return created < following


def _mark_unverified(item: dict, candidates: list[dict]) -> None:
    """Keep confirmed evidence; explain only table results that are missing."""
    if not candidates:
        return
    item["unverified_run_ids"] = [str(run["id"]) for run in candidates if run.get("id")]
    changed = False
    for table in item["tables"]:
        if table["state"] == "missing":
            table.update(state="unknown", reason="có lượt tự động nhưng chưa xác minh được kỳ/phạm vi")
            changed = True
    if changed:
        counts = Counter(table["state"] for table in item["tables"])
        item["state"] = next((state for state in ("failed", "unknown", "running", "waiting", "missing", "verifying") if counts[state]), "ready")
        item["reason"] = "có lượt tự động nhưng chưa xác minh được kỳ/phạm vi"
        item["recovered"] = False


def _table_state(result: dict | None, run: dict | None, required: list[str]) -> tuple[str, str, dict]:
    status = str((result or {}).get("status") or (run or {}).get("status") or "").lower()
    if status in _WAITING:
        return "waiting", "đang chờ nguồn", {}
    if status in _RUNNING:
        return "running", "đang chạy/đợi thực thi", {}
    if status in _FAILED:
        return "failed", "lượt/bảng chưa hoàn tất", {}
    if result is None:
        return ("unknown", "thiếu kết quả từng bảng", {}) if run else ("missing", "chưa có lượt chạy", {})
    if status not in {"success", "ready", "published"}:
        return "unknown", "trạng thái bảng chưa xác định", {}
    checks = {**((run or {}).get("checks") or {}), **(result.get("checks") or {})}
    normalized = {name: _check_status(checks.get(name)) for name in required}
    if "failed" in normalized.values():
        return "failed", "kiểm tra bắt buộc không đạt", normalized
    if result.get("published") is False:
        return "verifying", "chưa xác nhận publish hoàn tất", normalized
    if result.get("published") is not True:
        return "unknown", "thiếu bằng chứng publish đúng kỳ", normalized
    if "error" in normalized.values():
        return "verifying", "chưa lấy được kết quả kiểm tra bắt buộc", normalized
    if "unknown" in normalized.values():
        return "unknown", "thiếu bằng chứng kiểm tra bắt buộc", normalized
    if "pending" in normalized.values():
        return "verifying", "đang chờ kiểm tra bắt buộc", normalized
    return "ready", "đã publish; các kiểm tra bắt buộc đạt", normalized


def _evaluate_occurrence(config: dict, spec: dict, at: datetime, matching: list[dict], now: datetime,
                         deployment: str, default_deadline_minutes: int,
                         settled: dict[str, str] | None = None) -> dict:
    """``settled``: tables this occurrence owes nothing, with why — their slice
    was loaded earlier in the same cycle. Used only for a table no run of this
    occurrence attempted."""
    settled = settled or {}
    table_ids = [str(key) for key in spec.get("table_ids", config.get("table_ids") or ["__pipeline__"])]
    table_ids = list(dict.fromkeys(table_ids))
    created = config.get("table_created_at") or {}
    table_ids = [key for key in table_ids if not _datetime(created.get(key)) or _datetime(created[key]) <= at]
    required = list(dict.fromkeys(config.get("required_checks") or []))
    deadline = _datetime(spec.get("deadline_at")) or at + timedelta(
        minutes=float(spec.get("deadline_minutes", config.get("deadline_minutes", default_deadline_minutes))))
    latest: dict[str, tuple[dict | None, dict]] = {}
    had_failure = False
    matching.sort(key=lambda run: (
        _datetime(run.get("started_at") or run.get("created_at")) or at,
        _datetime(run.get("finished_at")) or at, str(run.get("id", "")),
    ))
    for run in matching:
        # A run that only waited for its source did not fail: a later load is
        # the source arriving, not the platform recovering from an error.
        waited = bool(run.get("source_wait"))
        had_failure = had_failure or (run.get("status") in _FAILED and not waited)
        results = run.get("table_results") or []
        if not results and table_ids == ["__pipeline__"] and "published" in run:
            results = [{"table_id": "__pipeline__", "status": run.get("status"),
                        "published": run.get("published"), "checks": run.get("checks") or {}}]
        for result in results:
            key = str(result.get("table_id", result.get("pipeline_table_id", "__pipeline__")))
            if key in table_ids:
                latest[key] = (result, run)
                had_failure = had_failure or (result.get("status") in _FAILED and not waited)
        # A queued subset must override only its own earlier failed results;
        # it must not overwrite a healthy sibling that it will not reload.
        assigned = run.get("table_ids")
        if assigned is None:
            metadata = run.get("metadata") or run.get("run_metadata") or {}
            assigned = (metadata.get("scheduled_readiness") or {}).get("table_ids")
        if assigned is None and not run.get("parent_run_id") and not run.get("is_retry"):
            assigned = table_ids
        for key in assigned or []:
            key = str(key)
            if key in table_ids and not any(str(r.get("table_id", r.get("pipeline_table_id", "__pipeline__"))) == key for r in results):
                latest[key] = (None, run)
    tables = []
    extra_required = config.get("table_required_checks") or {}
    for key in table_ids:
        result, run = latest.get(key, (None, None))
        table_required = list(dict.fromkeys([*required, *(extra_required.get(key) or [])]))
        if result is None and run is None and key in settled:
            tables.append({"table_id": key, "state": "ready", "reason": settled[key], "published": None,
                           "checks": {}, "reconciliation_status": None, "reconciliation_unmatch_count": None,
                           "reconciliation_error_count": None, "required_checks": [], "run_id": None,
                           "settled_in_cycle": True})
            continue
        state, reason, checks = _table_state(result, run, table_required)
        raw_reconciliation = {
            **((run or {}).get("checks") or {}), **((result or {}).get("checks") or {}),
        }.get("reconciliation")
        if isinstance(raw_reconciliation, dict):
            raw_reconciliation = raw_reconciliation.get("status")
        tables.append({"table_id": key, "state": state, "reason": reason,
                       "published": (result or {}).get("published"), "checks": checks,
                       "reconciliation_status": (result or {}).get("reconciliation_status") or raw_reconciliation,
                       **{name: (result or {}).get(name) for name in (
                           "reconciliation_unmatch_count", "reconciliation_error_count")},
                       "required_checks": table_required, "run_id": str(run["id"]) if run and run.get("id") else None})
    counts = Counter(table["state"] for table in tables)
    state = next((item for item in ("failed", "unknown", "running", "waiting", "missing", "verifying") if counts[item]), "ready")
    if not table_ids or config.get("evidence_errors") or spec.get("evidence_errors"):
        state = "unknown"
    reason_counts = ", ".join(f"{count} {_STATE_LABELS[key]}" for key, count in counts.items() if key != "ready")
    return {
        "key": f"{deployment}:{config['id']}:{_iso(at)}:{_scope(spec.get('scope', config.get('scope')))}",
        "deployment": deployment, "pipeline_id": str(config["id"]), "pipeline_name": config.get("name", str(config["id"])),
        "scheduled_at": _iso(at), "deadline_at": _iso(deadline), "scope": spec.get("scope", config.get("scope")),
        "state": state, "reason": reason_counts or ("đủ bảng publish và kiểm tra bắt buộc" if state == "ready" else "thiếu bằng chứng cấu hình"),
        "overdue": now >= deadline and state != "ready", "late_minutes": max(0, int((now - deadline).total_seconds() // 60)),
        "tables": tables, "tables_ready": counts["ready"], "tables_expected": len(table_ids),
        "required_checks": required, "recovered": state == "ready" and had_failure,
        "run_ids": [str(run.get("id")) for run in matching],
    }


def build_digest(
    *, pipelines: list[dict], runs: list[dict], now: datetime,
    window_start: datetime, window_end: datetime, deployment: str = "SS",
    observed_at: datetime | str | None = None, max_snapshot_age_seconds: int = 900,
    timezone_name: str = "Asia/Ho_Chi_Minh", default_deadline_minutes: int = 360,
) -> dict:
    """Account for expected runs in ``[window_start, window_end)``.

    Pipeline keys: id/name/schedule_type/cron_expression/table_ids and optional
    snapshot_windows, required_checks, table_required_checks, deadline_minutes,
    scope, occurrences, revisions. Runs are explicitly tied to an occurrence;
    a manual run without that identity can never satisfy a schedule. Subset
    retries may inherit identity from their parent but never its table results.
    Missing/stale collector observations force unknown, including prior green.
    """
    _aware(now, "now")
    _aware(window_start, "window_start")
    _aware(window_end, "window_end")
    if window_start >= window_end:
        raise ValueError("window_start must precede window_end")
    if default_deadline_minutes < 0 or max_snapshot_age_seconds < 0:
        raise ValueError("deadline and snapshot age must be non-negative")
    tz = ZoneInfo(timezone_name)
    observed = _datetime(observed_at)
    age = (now - observed).total_seconds() if observed else None
    fresh = age is not None and -60 <= age <= max_snapshot_age_seconds
    all_runs = {str(run.get("id")): run for run in runs if run.get("id") is not None}
    indexed: dict[tuple[str, str, str], list[dict]] = {}
    unverified: dict[str, list[dict]] = {}
    for run in runs:
        created = _datetime(run.get("created_at") or run.get("started_at"))
        finished = _datetime(run.get("finished_at"))
        if (created is not None and created > now) or (finished is not None and finished > now):
            continue
        if run.get("identity_unverified"):
            unverified.setdefault(str(run.get("pipeline_id")), []).append(run)
            continue
        identity = _run_identity(run, all_runs)
        if identity:
            indexed.setdefault((str(run.get("pipeline_id")), *identity), []).append(run)
    occurrences, not_due, warnings = [], [], []
    seen = set()
    for pipeline in pipelines:
        try:
            expected = list(_expected(pipeline, window_start, window_end, tz))
        except (ValueError, TypeError, OverflowError, KeyError) as exc:
            warnings.append(f"{pipeline.get('name', pipeline.get('id', '?'))}: không tính được lịch ({exc})")
            continue
        for at, config, spec in expected:
            identity = (str(config["id"]), _iso(at), _scope(spec.get("scope", config.get("scope"))))
            if identity in seen:
                continue
            seen.add(identity)
            item = _evaluate_occurrence(config, spec, at, indexed.get(identity, []), now,
                                        deployment, default_deadline_minutes)
            candidates = [run for run in unverified.get(str(config["id"]), [])
                          if _plausible_unverified(run, at, config, spec, tz)]
            _mark_unverified(item, candidates)
            if at > now:
                item.update(state="not_due", overdue=False, recovered=False)
                not_due.append(item)
                continue
            if not fresh:
                item.update(known_state=item["state"], state="unknown", recovered=False,
                            reason="nguồn trạng thái thiếu hoặc quá cũ")
            occurrences.append(item)
    occurrences.sort(key=lambda item: (item["scheduled_at"], item["pipeline_name"]))
    counts = Counter(item["state"] for item in occurrences)
    summary = {state: counts[state] for state in STATES}
    summary.update(
        expected=len(occurrences), not_due=len(not_due),
        overdue=sum(item["overdue"] for item in occurrences),
        recovered=sum(item["recovered"] for item in occurrences),
        tables_ready=sum(item["tables_ready"] for item in occurrences) if fresh else 0,
        tables_expected=sum(item["tables_expected"] for item in occurrences),
    )
    summary["all_complete"] = bool(occurrences) and fresh and not warnings and counts["ready"] == len(occurrences)
    return {
        "deployment": deployment, "timezone": timezone_name, "generated_at": _iso(now),
        "window_start": _iso(window_start), "window_end": _iso(window_end),
        "observed_at": _iso(observed) if observed else None,
        "coverage": {"fresh": fresh, "age_seconds": max(0, int(age)) if age is not None else None,
                     "status": "fresh" if fresh else "unknown"},
        "summary": summary, "occurrences": occurrences, "not_due": not_due, "warnings": warnings,
    }


def render_digest(snapshot: dict, *, title: str = "TỔNG QUAN ETL • 24 GIỜ",
                  max_exceptions: int = 5, detail_url: str | None = None) -> str:
    """Compact plain-text Telegram message, with failed/overdue work first."""
    summary = snapshot["summary"]
    tz = ZoneInfo(snapshot.get("timezone") or "Asia/Ho_Chi_Minh")
    start = _datetime(snapshot["window_start"]).astimezone(tz)
    end = _datetime(snapshot["window_end"]).astimezone(tz)
    green = summary.get("all_complete", False)
    icon = "✅" if green else "⚠️"
    lines = [f"{icon} {snapshot.get('deployment', '')} • {title}",
             f"Kỳ: {start:%d/%m %H:%M} → {end:%d/%m %H:%M}",
             f"{summary['ready']}/{summary['expected']} lượt đạt • {summary['tables_ready']}/{summary['tables_expected']} bảng đạt"]
    if not summary["expected"]:
        lines.append("Không có kỳ tự động đến lịch trong phạm vi này.")
    states = [f"{summary[state]} {_STATE_LABELS[state]}" for state in STATES if state != "ready" and summary[state]]
    if states:
        lines.append(" • ".join(states))
    if summary.get("not_due"):
        lines.append(f"{summary['not_due']} lượt chưa đến lịch (ngoài số cần hoàn tất).")
    if not snapshot.get("coverage", {}).get("fresh"):
        lines.append("⛔ Giám sát: nguồn trạng thái thiếu/quá cũ; cần kiểm tra.")
    exceptions = [item for item in snapshot["occurrences"] if item["state"] != "ready"]
    priority = {"failed": 0, "unknown": 1, "missing": 2, "waiting": 3, "running": 4, "verifying": 5}
    exceptions.sort(key=lambda item: (not item["overdue"], priority[item["state"]], item["deadline_at"]))
    if exceptions:
        lines.extend(["", "CẦN THEO DÕI"])
        for item in exceptions[:max(0, max_exceptions)]:
            deadline = _datetime(item["deadline_at"]).astimezone(tz)
            timing = f"quá hạn {item['late_minutes']} phút" if item["overdue"] else f"hạn {deadline:%d/%m %H:%M}"
            # Keep generated details short and strip line breaks from names.
            name = " ".join(str(item["pipeline_name"]).split())[:100]
            lines.append(f"• {name}: {_STATE_LABELS[item['state']]} • {timing}")
        if len(exceptions) > max_exceptions:
            lines.append(f"… còn {len(exceptions) - max(0, max_exceptions)} lượt cần theo dõi.")
    if summary.get("recovered"):
        lines.append(f"{summary['recovered']} lượt đã tự phục hồi (đã tính trong số đạt).")
    if snapshot.get("warnings"):
        lines.append(f"⚠️ {len(snapshot['warnings'])} cấu hình lịch chưa xác định; xem chi tiết.")
    lines.append("Đạt = đủ bảng publish + các kiểm tra bắt buộc đạt.")
    if detail_url:
        lines.append(f"Chi tiết: {detail_url}")
    return "\n".join(lines)
