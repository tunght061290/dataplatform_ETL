#!/usr/bin/env python3
"""Daily Telegram report of the automatic batch jobs, run on the host.

Every five minutes (systemd timer, deploy/digest/) it asks the worker container
for the day's jobs (`docker exec <worker> python3 -m app.services.etl_digest_cli`)
and keeps one message per day current in the Telegram groups routed to
"ETL Batch" (Settings → Telegram). Credentials stay in the container: this
script only sees the JSON the CLI prints.

Environment (optional):
  ETL_DIGEST_LABEL       name shown in the messages (default ETL)
  ETL_DIGEST_CONTAINER   worker container (default <STACK_PREFIX>_worker)
  ETL_DIGEST_INCLUDE_OPS also send to the "Hạ tầng" (infra) route: 1/true
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, time, timedelta
import fcntl
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
from zoneinfo import ZoneInfo

REPO = Path(__file__).resolve().parent.parent.parent
TZ = ZoneInfo("Asia/Ho_Chi_Minh")
# The day's report is created at 09:00 (user 30/10/2026: at 07:30 most jobs were still
# running or waiting for their source flags, so it opened with "0/18 done").
REPORT_START = time(9, 0)
# One deployment: label -> worker container. Set by configure_runtime().
STACKS = {"ETL": "etl_worker"}
# (chat scope, stack, route). The ETL Batch groups get the daily report; the
# operations (infra) groups too when ETL_DIGEST_INCLUDE_OPS is set.
SCOPES = (("ETL", "ETL", "batch"),)
LABELS = {"ready": "đã xong", "failed": "lỗi", "running": "đang chạy",
          "waiting": "chờ dữ liệu nguồn", "missing": "chưa có kết quả",
          "verifying": "chờ kiểm tra", "unknown": "chưa xác nhận xong",
          "not_due": "chưa đến giờ"}


def atomic_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    fd, temporary = tempfile.mkstemp(prefix=".digest-", dir=path.parent)
    try:
        with os.fdopen(fd, "w") as stream:
            json.dump(value, stream, ensure_ascii=False, indent=2, default=str)
            stream.write("\n")
        os.replace(temporary, path)
    finally:
        Path(temporary).unlink(missing_ok=True)


def configure_runtime(*, label="ETL", container="etl_worker", include_ops=False):
    global STACKS, SCOPES
    label = (label or "ETL").strip()[:16]
    STACKS = {label: container}
    scopes = [(label, label, "batch")]
    if include_ops:
        # Its own scope: receipts and close-out state are kept per scope.
        scopes.append((label + ":ops", label, "infra"))
    SCOPES = tuple(scopes)


def _default_report_scope():
    return next(iter(STACKS))


def container_action(container, action, *, payload=None, extra=()):
    cmd = ["docker", "exec", "-i", container, "python3", "-m",
           "app.services.etl_digest_cli", action, *extra]
    result = subprocess.run(
        cmd,
        input=json.dumps(payload, ensure_ascii=False) if payload is not None else "",
        capture_output=True, text=True, timeout=80)
    parsed = None
    for line in reversed(result.stdout.splitlines()):
        try:
            candidate = json.loads(line)
            if isinstance(candidate, dict):
                parsed = candidate
                break
        except ValueError:
            continue
    if result.returncode or parsed is None or parsed.get("status") == "error":
        # Tracebacks/HTTP URLs may contain credentials; never forward stderr.
        raise RuntimeError(f"{container}/{action}: {(parsed or {}).get('error_type', 'CommandFailed')}")
    return parsed


def report_day(now):
    local = now.astimezone(TZ)
    return local.date() if local.time() >= REPORT_START else local.date() - timedelta(days=1)


def collect_day(day, now):
    start = datetime.combine(day, time.min, TZ)
    end = start + timedelta(days=1)
    output = {}
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = {pool.submit(container_action, container, "collect_daily", extra=(
            "--deployment", label, "--start", start.isoformat(), "--end", end.isoformat(),
            "--now", now.isoformat(), "--report-date", day.isoformat())): label
            for label, container in STACKS.items()}
        for future in as_completed(futures):
            label = futures[future]
            try:
                output[label] = future.result()
            except Exception:
                output[label] = {
                    "deployment": label, "date": day.isoformat(), "coverage": {"fresh": False},
                    "summary": {"total_jobs": 0, "all_complete": False},
                    "jobs": [], "warnings": ["Chưa kết nối được hệ thống để đọc kết quả."]}
    return output


def scope_snapshots(snapshots, scope):
    # One deployment: every chat scope reports the same system.
    return {label: snapshots[label] for label in STACKS if label in snapshots}


def all_complete(snapshots):
    return sum(s.get("summary", {}).get("total_jobs", 0) for s in snapshots.values()) > 0 and all(
        s.get("coverage", {}).get("fresh") and not s.get("warnings")
        and not s.get("collector_warnings")
        and (not s["summary"].get("total_jobs") or s["summary"].get("all_complete"))
        for s in snapshots.values())


def signature(snapshots):
    value = {"format": 3}
    for label, snap in sorted(snapshots.items()):
        value[label] = {
            "date": snap.get("date"), "coverage": snap.get("coverage", {}).get("fresh"),
            "summary": snap.get("summary"), "warnings": snap.get("warnings"),
            "collector_warnings": snap.get("collector_warnings"),
            "schema": snap.get("schema_advisories"),
            "jobs": [{key: job.get(key) for key in (
                "pipeline_id", "state", "reason", "due_time", "next_run_at",
                "upcoming_times", "run_ids", "tables", "overdue")} for job in snap.get("jobs", [])]}
    return hashlib.sha256(json.dumps(value, sort_keys=True, default=str).encode()).hexdigest()


def job_reason(job):
    # Technical matching/accounting terms belong only in saved metadata.
    defaults = {"failed": "chạy lỗi", "waiting": "chờ dữ liệu nguồn",
                "missing": "chưa có kết quả hôm nay",
                "unknown": "chưa xác nhận xong kết quả hôm nay",
                "verifying": "đã nạp xong, đang chờ kết quả kiểm tra", "running": "đang chạy"}
    reason = str(job.get("reason") or "").strip()
    tables = job.get("tables") or []
    if tables and all(table.get("published") is True for table in tables):
        mismatch = any(
            str(table.get("reconciliation_status") or "").upper() in {"UNMATCH", "MISMATCH"}
            or (type(table.get("reconciliation_unmatch_count")) is int
                and table["reconciliation_unmatch_count"] > 0) for table in tables)
        unavailable = any(
            str(table.get("reconciliation_status") or "").upper() == "ERROR"
            or table.get("checks", {}).get("reconciliation") == "error" for table in tables)
        if mismatch:
            reason = "đã nạp xong, số dòng nguồn và đích chưa khớp"
        elif unavailable:
            reason = "đã nạp xong, chưa kiểm tra được số dòng"
    # Old cached payloads collapsed errors and mismatches into one failed
    # verdict. Without a raw verdict, that wording cannot establish a mismatch.
    reason = reason.replace("số liệu đối soát chưa khớp", "kết quả kiểm tra số dòng chưa đạt")
    if not reason or any(word in reason.lower() for word in
                         ("kỳ", "publish", "provenance", "metadata", "định danh", "bằng chứng", "lượt cũ")):
        reason = defaults.get(job["state"], LABELS.get(job["state"], "cần kiểm tra"))
    return " ".join(reason.split())[:160]


def headline(chosen):
    """The day's state in words; the icon alone said nothing about errors."""
    if not chosen or not all(s.get("coverage", {}).get("fresh") for s in chosen.values()):
        return "⚠️", "chưa đọc được kết quả"
    if all_complete(chosen):
        return "✅", "đã xong hết"
    if not any(s.get("summary", {}).get("total_jobs") for s in chosen.values()):
        return "ℹ️", "không có job tự động hằng ngày"
    jobs = [job for snap in chosen.values() for job in snap.get("jobs", [])]
    states = {job["state"] for job in jobs}
    if "failed" in states:
        return "❌", "có job lỗi"
    # A late source has its own message (source_alerts); it is not a platform
    # problem to watch.
    if states & {"missing", "unknown"} or any(
            job.get("overdue") and job["state"] != "waiting" for job in jobs):
        return "⚠️", "cần theo dõi"
    if states & {"running", "verifying"}:
        return "⏳", "đang chạy"
    if "waiting" in states:
        return "⏳", "còn job chờ dữ liệu nguồn"
    if any(job["state"] == "not_due" or job.get("upcoming_times") for job in jobs):
        return "⏳", "đúng tiến độ, còn job chạy sau"
    return "⚠️", "cần theo dõi"


def format_report(snapshots, day, now, *, scope=None):
    # One message per chat and day, edited in place: its first two lines must
    # say which day and how it stands now, since its Telegram time is 09:00.
    chosen = scope_snapshots(snapshots, scope)
    icon, state = headline(chosen)
    title = _default_report_scope()
    lines = [f"{icon} {title} • JOB TỰ ĐỘNG HẰNG NGÀY • {day:%d/%m}",
             f"Tình trạng lúc {now.astimezone(TZ):%H:%M}: {state}"]
    exceptions, upcoming = [], []
    for label, snap in chosen.items():
        if not snap.get("coverage", {}).get("fresh"):
            lines.append(f"{label}: chưa kết nối được để đọc kết quả.")
            continue
        summary = snap["summary"]
        parts = [f"{summary.get('ready', 0)}/{summary.get('total_jobs', 0)} job đã xong"] if summary.get("total_jobs") else []
        parts.extend(f"{summary.get(state, 0)} {LABELS[state]}" for state in LABELS
                     if state != "ready" and summary.get(state, 0))
        lines.append(f"{label}: " + (" • ".join(parts) if parts else "không có job tự động hằng ngày."))
        for job in snap.get("jobs", []):
            if job["state"] == "not_due":
                upcoming.append((label, job))
            elif job["state"] != "ready":
                exceptions.append((label, job))
    priority = {"failed": 0, "waiting": 1, "missing": 2, "unknown": 3, "running": 4, "verifying": 5}
    exceptions.sort(key=lambda item: (priority.get(item[1]["state"], 9), item[1]["pipeline_name"]))
    # One late source stops several jobs on both systems: one line per source
    # here; which flag and since when is in the late-source message.
    by_source = {}
    for label, job in exceptions:
        if job["state"] == "waiting" and job.get("source_wait"):
            source = ", ".join(job["source_wait"].get("sources") or []) or "nguồn"
            by_source.setdefault(source, []).append((label, job))
    exceptions = [item for item in exceptions
                  if not (item[1]["state"] == "waiting" and item[1].get("source_wait"))]
    if exceptions or by_source:
        lines.extend(["", "CẦN THEO DÕI"])
        for source, items in sorted(by_source.items()):
            names = sorted({" ".join(str(job["pipeline_name"]).split())[:60] for _, job in items})
            counts = {}
            for label, _ in items:
                counts[label] = counts.get(label, 0) + 1
            where = f"{len(items)} job"
            lines.append(f"• Chờ nguồn {source} ({where}): " + ", ".join(names))
        for label, job in exceptions[:5]:
            name = " ".join(str(job["pipeline_name"]).split())[:85]
            prefix = ""
            lines.append(f"• {prefix}{name}: {job_reason(job)}")
        if len(exceptions) > 5:
            lines.append(f"… còn {len(exceptions)-5} job; xem chi tiết.")
    # The team chat was told these failed; without this line the morning
    # report counts them as done and the two never meet.
    healed = [(label, job) for label, snap in chosen.items() for job in snap.get("jobs", [])
              if job["state"] == "ready" and job.get("recovered")]
    if healed:
        # A failed run someone re-ran by hand counts as done too (12/12/2026);
        # the line says who ran it again.
        by_hand = any(job.get("recovered_by") == "manual" for _, job in healed)
        lines.extend(["", "ĐÃ PHỤC HỒI" if by_hand else "ĐÃ TỰ PHỤC HỒI"])
        for label, job in healed[:5]:
            name = " ".join(str(job["pipeline_name"]).split())[:85]
            prefix = ""
            how = "đã chạy lại tay thành công" if job.get("recovered_by") == "manual" else "đã tự chạy lại thành công"
            lines.append(f"• {prefix}{name}: lần đầu lỗi, {how}")
        if len(healed) > 5:
            lines.append(f"… còn {len(healed)-5} job.")
    if upcoming:
        lines.extend(["", "CHƯA ĐẾN GIỜ CHẠY"])
        for label, job in upcoming[:3]:
            stamp = job.get("next_run_at")
            try:
                clock = datetime.fromisoformat(stamp).astimezone(TZ).strftime("%H:%M")
            except (TypeError, ValueError):
                clock = ""
            name = " ".join(str(job["pipeline_name"]).split())[:75]
            prefix = ""
            lines.append(f"• {prefix}{name}" + (f": {clock}" if clock else ""))
        if len(upcoming) > 3:
            lines.append(f"… còn {len(upcoming)-3} job chạy sau.")
    repeats = [(label, job) for label, snap in chosen.items() for job in snap.get("jobs", [])
               if job["state"] == "ready" and job.get("upcoming_times")]
    if repeats:
        parts = []
        for label, job in repeats[:2]:
            clock = datetime.fromisoformat(job["upcoming_times"][0]).astimezone(TZ).strftime("%H:%M")
            name = " ".join(str(job["pipeline_name"]).split())[:65]
            parts.append(f"{name} ({clock})")
        lines.append("Chạy tiếp hôm nay: " + ", ".join(parts))
    # New source tables/columns found by the catalog crawl. Advisory
    # only: they never block a job.
    found = []
    for label, snap in chosen.items():
        changes = snap.get("schema_advisories", [])
        totals = [(sum(int(a.get(key) or 0) for a in changes), noun)
                  for key, noun in (("new_tables", "bảng"), ("added_columns", "cột"))]
        if any(count for count, _ in totals):
            found.append(f"{label} dò thấy " + ", ".join(f"{count} {noun}" for count, noun in totals if count))
    if found:
        lines.append("\nNguồn có bảng/cột mới (chỉ để biết): " + " • ".join(found))
    for label, snap in chosen.items():
        if snap.get("detail_url"):
            lines.append(f"Chi tiết: {snap['detail_url']}")
    return "\n".join(lines)


def format_finish(snapshots, day, now, *, scope):
    """A reply under the day's report; the report itself already has the detail."""
    chosen = scope_snapshots(snapshots, scope)
    counts = [(label, snap["summary"].get("ready", 0), snap["summary"].get("total_jobs", 0))
              for label, snap in chosen.items()]
    detail = " • ".join(f"{ready}/{total} job" for _, ready, total in counts)
    return (f"✅ Đã xong hết job tự động hằng ngày {day:%d/%m} "
            f"(lúc {now.astimezone(TZ):%H:%M}): {detail}")


def send_reports(snapshots, day, now, state, *, final=False, scopes=None):
    results = {}
    for scope, stack, route in SCOPES:
        if scopes is not None and scope not in scopes:
            continue
        container = STACKS[stack]
        payload = {"report_key": "daily-final" if final else "daily-summary",
                   "report_date": day.isoformat(), "scope": scope, "route_key": route}
        if final:
            # Telegram does not notify an edit, so the finish is its own
            # message: quoted under the report, without sound (it lands
            # late in the day, after the last scheduled run).
            payload.update(text=format_finish(snapshots, day, now, scope=scope),
                           reply_to_report_key="daily-summary", silent=True)
        else:
            payload["text"] = format_report(snapshots, day, now, scope=scope)
            # The batch groups' report is the one morning ping; the copy for
            # the operations groups is silent. Edits never ring anyway.
            payload["silent"] = route != "batch"
        receipt_key = ("final:" if final else "summary:") + scope
        receipt = state.get("receipts", {}).get(receipt_key, {})
        fingerprint = signature(snapshots)
        if receipt.get("signature") == fingerprint and receipt.get("text"):
            payload["text"] = receipt["text"]
        try:
            result = container_action(container, "send", payload=payload)
        except Exception as exc:
            result = {"status": "failed", "error_type": type(exc).__name__}
        state.setdefault("receipts", {})[receipt_key] = {
            "signature": fingerprint, "text": payload["text"], "result": result}
        results[scope] = result
    return results


def closing_state(state):
    """Per chat: told the day was unfinished / sent the finish reply.

    Reports written before 01/11/2026 kept one flag for all three chats.
    """
    everyone = {scope: True for scope, _, _ in SCOPES}
    unfinished = state.setdefault(
        "unfinished_reported", dict(everyone) if state.get("reported_incomplete") else {})
    finished = state.setdefault(
        "finish_sent", dict(everyone) if state.get("final_delivered") else {})
    return unfinished, finished


def process_day(root, day, now, *, dry_run=False):
    path = root / "reports" / (day.isoformat() + ".json")
    state = json.loads(path.read_text()) if path.exists() else {}
    snapshots = collect_day(day, now)
    complete = all_complete(snapshots)
    report = {"generated_at": now.isoformat(), "date": day.isoformat(), "format_version": 2,
              "all_complete": complete, "snapshots": snapshots,
              "text": format_report(snapshots, day, now, scope=_default_report_scope())}
    if dry_run:
        return report
    results = send_reports(snapshots, day, now, state)
    delivered = all(r.get("status") == "delivered" for r in results.values())
    # Each chat scope closes on its own.
    unfinished, finished = closing_state(state)
    closing = []
    for scope, _, _ in SCOPES:
        chosen = scope_snapshots(snapshots, scope)
        if not chosen:
            continue
        if not all_complete(chosen):
            if results.get(scope, {}).get("status") == "delivered":
                unfinished[scope] = True
        elif unfinished.get(scope) and not finished.get(scope):
            closing.append(scope)
    final_results = None
    if closing:
        final_results = send_reports(snapshots, day, now, state, final=True, scopes=closing)
        for scope in closing:
            finished[scope] = final_results.get(scope, {}).get("status") == "delivered"
    state.update(format_version=3, date=day.isoformat(), all_complete=complete,
                 summary_delivered=state.get("summary_delivered", False) or delivered,
                 updated_at=now.isoformat())
    atomic_json(path, state)
    successful = delivered and all(finished.get(scope) for scope in closing)
    return {"ok": successful, "last_tick_at": now.isoformat(), "date": day.isoformat(),
            "all_complete": complete, "delivery": results,
            "final_delivery": final_results,
            "coverage": {k: s.get("coverage") for k, s in snapshots.items()}}, report


def job_alerts(root, snapshots, day, now):
    path = root / "current_alerts.json"
    state = json.loads(path.read_text()) if path.exists() else {}
    if state.get("date") != day.isoformat():
        state = {"date": day.isoformat(), "scopes": {}}
    receipts = {}
    for label, snap in snapshots.items():
        if not snap.get("coverage", {}).get("fresh"):
            continue
        # Only a scheduled time that produced nothing at all: a failed run is
        # posted by its own incident once its retries are spent, and a late
        # source by source_alerts. Every other state already has a message.
        attention = [j for j in snap.get("jobs", []) if j.get("overdue") and
                     j["state"] == "missing"]
        entry = state["scopes"].setdefault(label, {})
        if not attention and not entry.get("active"):
            continue
        by_id = {str(job["pipeline_id"]): job for job in snap.get("jobs", [])}
        # Preserve the job and its configured daily times. A later execution
        # of the same daily job may recover it; a changed configuration or a
        # disappeared job is not a successful retry.
        legacy_unconfirmed = entry.get("active") and "pending_jobs" not in entry
        if legacy_unconfirmed:
            entry["legacy_unconfirmed"] = True
        pending = entry.setdefault("pending_jobs", {})
        for job in attention:
            pending.setdefault(str(job["pipeline_id"]), {
                "due_time": job.get("due_time"), "scheduled_times": job.get("scheduled_times"),
            })
        for pid, target in list(pending.items()):
            current = by_id.get(pid)
            same_execution = bool(current and current.get("due_time") == target.get("due_time"))
            times = target.get("scheduled_times") or []
            if (current and not same_execution and current.get("due_time") in times
                    and target.get("due_time") in times):
                same_execution = times.index(current["due_time"]) >= times.index(target["due_time"])
            if (current and current["state"] == "ready"
                    and same_execution
                    and current.get("scheduled_times") == target.get("scheduled_times")):
                pending.pop(pid)
        if not attention and (pending or legacy_unconfirmed or entry.get("legacy_unconfirmed")):
            entry.update(active=True, legacy_unconfirmed=bool(legacy_unconfirmed or entry.get("legacy_unconfirmed")))
            continue
        recovering = not attention and not pending
        reply = {}
        if recovering:
            message = f"✅ {label} • JOB ĐÃ HOẠT ĐỘNG TRỞ LẠI\nCác job cần theo dõi đã chạy xong."
            key = "daily-job-recovery-" + str(entry.get("episode", 1))
            # The answer to the alert, under it and without sound.
            reply = {"reply_to_report_key": "daily-job-attention-" + str(entry.get("episode", 1)),
                     "silent": True}
        else:
            if not entry.get("active"):
                entry["episode"] = entry.get("episode", 0) + 1
            key = "daily-job-attention-" + str(entry["episode"])
            lines = [f"⚠️ {label} • JOB TỰ ĐỘNG CẦN KIỂM TRA"]
            for job in attention[:5]:
                name = " ".join(str(job["pipeline_name"]).split())[:85]
                lines.append(f"• {name}: {job_reason(job)}")
            if len(attention) > 5:
                lines.append(f"… còn {len(attention)-5} job.")
            message = "\n".join(lines)
        if snap.get("detail_url"):
            message += "\nChi tiết: " + snap["detail_url"]
        try:
            result = container_action(STACKS[label], "send", payload={
                "report_key": key, "report_date": day.isoformat(), "scope": label,
                "route_key": "batch", "text": message, **reply})
        except Exception as exc:
            result = {"status": "failed", "error_type": type(exc).__name__}
        entry.update(active=not recovering or result.get("status") != "delivered", delivery=result)
        receipts[label] = result
    atomic_json(path, state)
    return receipts


SOURCE_STATES = {"waiting": 0, "loading": 1, "failed": 2, "ready": 3}


def _clock_of(stamp):
    try:
        return datetime.fromisoformat(stamp).astimezone(TZ).strftime("%H:%M")
    except (TypeError, ValueError):
        return "?"


def format_source_alert(entries, day):
    """One message for every job kept waiting by a late source.

    The text depends only on what changed, so an unchanged situation is
    never edited (Telegram shows each edit).
    """
    open_count = sum(1 for e in entries.values() if e["state"] != "ready")
    head = (f"🟡 NGUỒN CHƯA CÓ DỮ LIỆU • {day:%d/%m}" if open_count
            else f"✅ NGUỒN ĐÃ CÓ LẠI DỮ LIỆU • {day:%d/%m}")
    lines = [head]
    by_source = {}
    for entry in entries.values():
        by_source.setdefault(entry.get("source") or "nguồn", []).append(entry)
    for source in sorted(by_source):
        lines.append(f"Nguồn {source}:")
        groups = {}
        for entry in by_source[source]:
            groups.setdefault((entry["name"], entry["state"], entry.get("check") or ""), []).append(entry)
        for (name, state, check), items in sorted(groups.items(), key=lambda kv: (SOURCE_STATES[kv[0][1]], kv[0][0])):
            items.sort(key=lambda e: list(STACKS).index(e["label"]) if e["label"] in STACKS else len(STACKS))
            if state == "ready":
                systems = ", ".join(f"{e['label']} {_clock_of(e.get('changed_at'))}" for e in items)
                lines.append(f"• ✅ {name} ({systems}): đã có nguồn, đã nạp xong")
            elif state == "loading":
                systems = ", ".join(e["label"] for e in items)
                lines.append(f"• ⏳ {name} ({systems}): đã có nguồn, đang nạp")
            elif state == "failed":
                systems = ", ".join(e["label"] for e in items)
                lines.append(f"• 🔴 {name} ({systems}): đã có nguồn nhưng nạp lỗi — xem tin lỗi của job")
            else:
                systems = ", ".join(e["label"] for e in items)
                since = min(items, key=lambda e: e.get("since") or "")["since"]
                lines.append(f"• {name} ({systems}) — chờ từ {_clock_of(since)}" + (f": {check}" if check else ""))
    if open_count:
        lines.append("Hệ thống tự kiểm lại nguồn 30 phút/lần và chạy ngay khi có; không có thì lượt lịch "
                     "kế tiếp tự lấy bù. Chỉ cần báo đơn vị quản lý nguồn nếu cần dữ liệu gấp.")
    return "\n".join(lines)


def source_alerts(root, snapshots, day, now):
    """Keep the day's late-source message in the operations chat current.

    A job enters when its source wait outlasts the job's deadline or the
    scheduler's gate gave up on it; a normal morning wait sends nothing.
    Once listed it stays for the day, so the message ends by saying the
    source came back.
    """
    path = root / "source_alerts.json"
    state = json.loads(path.read_text()) if path.exists() else {}
    if state.get("date") != day.isoformat():
        state = {"date": day.isoformat(), "jobs": {}}
    jobs = state["jobs"]
    before = json.dumps(jobs, sort_keys=True)
    for label, snap in snapshots.items():
        if not snap.get("coverage", {}).get("fresh"):
            continue
        for job in snap.get("jobs", []):
            key = f"{label}:{job['pipeline_id']}"
            wait = job.get("source_wait")
            if job["state"] == "waiting" and wait and (job.get("overdue") or wait.get("expired")):
                entry = jobs.setdefault(key, {"label": label, "pipeline_id": str(job["pipeline_id"]),
                                              "since": wait.get("since") or job.get("due_time")})
                entry.update(name=" ".join(str(job["pipeline_name"]).split())[:70],
                             source=", ".join(wait.get("sources") or []) or None,
                             check="; ".join(wait.get("checks") or [])[:120] or None)
                if entry.get("state") != "waiting":
                    entry.update(state="waiting", changed_at=now.isoformat())
            elif key in jobs:
                # Other states (a run just being created, its own short check)
                # say nothing new about the source: keep the line as it was.
                new = {"ready": "ready", "failed": "failed", "running": "loading",
                       "verifying": "loading"}.get(job["state"])
                if new and jobs[key].get("state") != new:
                    jobs[key].update(state=new, changed_at=now.isoformat())
    if not jobs:
        return None
    label = _default_report_scope()
    # Late sources go to the operations groups when they get the report,
    # otherwise to the ETL Batch groups.
    route = "infra" if any(r == "infra" for _, _, r in SCOPES) else "batch"
    if json.dumps(jobs, sort_keys=True) == before and state.get("delivery", {}).get("status") == "delivered":
        return state["delivery"]
    try:
        result = container_action(STACKS[label], "send", payload={
            "report_key": "source-wait", "report_date": day.isoformat(), "scope": label,
            "route_key": route, "text": format_source_alert(jobs, day), "silent": True})
    except Exception as exc:
        result = {"status": "failed", "error_type": type(exc).__name__}
    state["delivery"] = result
    atomic_json(path, state)
    return result


def tick(root, now, *, dry_run=False):
    day = report_day(now)
    if dry_run:
        return process_day(root, day, now, dry_run=True)
    today = now.astimezone(TZ).date()
    existing = root / "reports" / (day.isoformat() + ".json")
    if day < today and not existing.exists():
        # Before the morning publication time, update yesterday only when
        # its report already exists. A fresh installation must not backfill
        # a new historical Telegram message during the night.
        snapshots = collect_day(today, now)
        report = {"generated_at": now.isoformat(), "date": today.isoformat(), "format_version": 2,
                  "all_complete": all_complete(snapshots), "snapshots": snapshots,
                  "text": format_report(snapshots, today, now, scope=_default_report_scope()), "published": False}
        status = {"ok": True, "last_tick_at": now.isoformat(), "date": today.isoformat(),
                  "summary_skipped": "waiting_for_morning", "all_complete": report["all_complete"],
                  "delivery": {}, "coverage": {k: s.get("coverage") for k, s in snapshots.items()}}
    else:
        status, report = process_day(root, day, now)
    snapshots = report["snapshots"] if day == today or status.get("summary_skipped") else collect_day(today, now)
    status["current_alerts"] = job_alerts(root, snapshots, today, now)
    if any(r.get("status") != "delivered" for r in status["current_alerts"].values()):
        status["ok"] = False
    status["source_alert"] = source_alerts(root, snapshots, today, now)
    if status["source_alert"] and status["source_alert"].get("status") != "delivered":
        status["ok"] = False
    atomic_json(root / "latest.json", report)
    atomic_json(root / "status.json", status)
    return status


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-dir", type=Path, default=REPO / "backups/etl_digest")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--now")
    parser.add_argument("--label", default=os.environ.get("ETL_DIGEST_LABEL", "ETL"),
                        help="Name shown in the messages (default ETL)")
    parser.add_argument("--container", default=os.environ.get(
        "ETL_DIGEST_CONTAINER", os.environ.get("STACK_PREFIX", "etl") + "_worker"),
                        help="Worker container (default <STACK_PREFIX>_worker)")
    parser.add_argument("--include-ops", action="store_true",
                        default=os.environ.get("ETL_DIGEST_INCLUDE_OPS", "").lower() in ("1", "true", "yes"),
                        help="Also deliver to the infra/operations route")
    args = parser.parse_args()
    configure_runtime(label=args.label, container=args.container, include_ops=args.include_ops)
    if args.now and not args.dry_run:
        parser.error("--now requires --dry-run")
    now = datetime.fromisoformat(args.now) if args.now else datetime.now(TZ)
    if now.tzinfo is None:
        parser.error("--now requires an explicit timezone")
    args.state_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (args.state_dir / ".lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print(json.dumps({"ok": True, "skipped": "already_running"}))
            return
        try:
            result = tick(args.state_dir, now, dry_run=args.dry_run)
        except Exception as exc:
            result = {"ok": False, "error_type": type(exc).__name__, "last_tick_at": now.isoformat()}
            if not args.dry_run:
                atomic_json(args.state_dir / "status.json", result)
        print(json.dumps(result, ensure_ascii=False, default=str))
        if result.get("ok") is False:
            raise SystemExit(1)


if __name__ == "__main__":
    main()

