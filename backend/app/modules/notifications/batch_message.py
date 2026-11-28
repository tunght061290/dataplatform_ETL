"""How a batch run reads in a team chat, and which message it belongs under.

Operators complained the alerts were "hard to read". Measured over a week:

* one bad morning on one pipeline arrived as four identical "❌ thất bại"
  messages — the scheduled run, its automatic retry and two reconciler
  catch-ups — with nothing saying which attempt each was, or when;
* nothing ever said it was fixed, because success messages are muted, so the
  chat could not tell an open problem from one healed an hour later;
* a run stopped by the source-readiness gate sent nothing at all.

So a run's alerts form one *incident* per pipeline, the way Alertmanager
groups an alert with its resolution: the message that opens it is the one a
person has to act on, later attempts on the same scheduled occurrence reply to
it quietly, and the first success replies "Đã ổn" and closes it. The decision
is a pure function here; `operational` owns delivery and the incident store.

Still too much (01/11/2026: 31 messages, 19 with sound, for two source-side
causes and no platform fault). What is held back now:

* a failure the platform will still retry by itself — Databricks' "Mute
  notifications until the last retry", Dagster+'s "only be sent after all
  retries complete". The chat hears of it once the retries are spent; a
  failure healed by a retry is a line in the daily report, not a message;
* a run that stopped because the source had not published yet. That is not a
  platform failure (Airflow's soft_fail marks it SKIPPED) and one late source
  stops several pipelines on both systems at once, so the daily report script,
  which sees SS and SR together, posts one quiet message per day for it.
"""
from __future__ import annotations

import html
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

from app.core.config import settings

BATCH_RUN_EVENTS = frozenset(
    {"PIPELINE_FAILED", "PIPELINE_PARTIAL_SUCCESS", "PIPELINE_SUCCESS"}
)

_TZ = ZoneInfo("Asia/Ho_Chi_Minh")
# Replies about a run without a scheduled occurrence (manual, legacy) join an
# open incident only while it is this fresh; older ones start a new message.
_SAME_EPISODE_HOURS = 18
# From this many days of the same pipeline failing, a new day's failure still
# posts — it is new missing data — but without a ping: the team knows.
_CHRONIC_DAYS = 3
_TABLE_LINES = 8


def is_batch_run_event(event) -> bool:
    return (
        event.event_type in BATCH_RUN_EVENTS
        and str(event.resource_type or "") == "pipeline"
        and bool(event.resource_id)
    )


def _esc(value) -> str:
    return html.escape(str(value), quote=False)


def _local(value) -> datetime | None:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(_TZ)


def _clock(value, reference: datetime | None = None) -> str:
    """`06:15`, or `06:15 28/10` when it is not the reference day."""
    moment = _local(value)
    if moment is None:
        return "?"
    text = moment.strftime("%H:%M")
    if reference is not None and moment.date() != reference.date():
        text += moment.strftime(" %d/%m")
    return text


def vn_number(value) -> str:
    return f"{int(value or 0):,}".replace(",", ".")


def _vn_numbers(text: str) -> str:
    return re.sub(r"\d{1,3}(?:,\d{3})+", lambda m: m.group(0).replace(",", "."), text)


def _span(seconds: float) -> str:
    minutes = int(max(0, seconds) // 60)
    if minutes < 1:
        return "dưới 1 phút"
    hours, minutes = divmod(minutes, 60)
    if hours >= 24:
        days, hours = divmod(hours, 24)
        return f"{days} ngày {hours} giờ" if hours else f"{days} ngày"
    if hours:
        return f"{hours} giờ {minutes} phút" if minutes else f"{hours} giờ"
    return f"{minutes} phút"


# SeaTunnel and the run engine speak English; the chat should not.
_PLAIN = (
    (re.compile(r"Không có tiến độ rows_read/rows_written trong (\d+)s[^\[]*", re.I),
     lambda m: f"Job đứng yên {int(m.group(1)) // 60} phút không đọc/ghi thêm dòng nào. "),
    (re.compile(r"snapshot too old[^\[]*", re.I),
     lambda m: "Oracle hết vùng undo khi đọc lâu (snapshot too old) "),
)


def plain_reason(text: str | None) -> str:
    out = str(text or "").strip()
    for pattern, repl in _PLAIN:
        out = pattern.sub(repl, out)
    out = re.sub(r"ORA-\d{5}:\s*(?=Oracle)", "", out)
    return re.sub(r"\s+", " ", out).strip()


def _alert(event) -> dict:
    return dict((event.event_metadata or {}).get("alert") or {})


def _name(event) -> str:
    if event.resource_name:
        return str(event.resource_name)
    return re.sub(r"^\S+\s+[^:]*:\s*", "", str(event.title or "")) or "pipeline"


def _status(event, alert: dict) -> tuple[str, str]:
    if event.event_type == "PIPELINE_SUCCESS":
        return "✅", "ĐÃ XONG"
    if alert.get("kind") == "source_not_ready":
        return "🟡", "CHỜ NGUỒN"
    if event.event_type == "PIPELINE_PARTIAL_SUCCESS":
        return "🟠", "THIẾU BẢNG"
    return "🔴", "LỖI"


def _attempt(alert: dict) -> str:
    """Which attempt this run was, in the operator's words."""
    trigger = alert.get("trigger") or ""
    occurrence = alert.get("occurrence")
    finished = _local(alert.get("finished_at"))
    slot = f"lượt lịch {_clock(occurrence, finished)}" if occurrence else ""
    if trigger == "schedule":
        return slot[:1].upper() + slot[1:] if slot else "Lượt lịch"
    if trigger == "reconcile":
        n, most = alert.get("attempt"), alert.get("max_attempts")
        if _exhausted(alert):
            # The message that opens the incident: say what was tried.
            head = slot[:1].upper() + slot[1:] if slot else "Lượt lịch"
            return f"{head} · đã tự chạy lại {n}/{most} lần"
        label = f"Đối soát chạy bù lần {n}/{most}" if n and most else "Đối soát chạy bù"
        return label + (f" ({slot})" if slot else "")
    if trigger == "auto_retry":
        return "Tự thử lại" + (f" ({slot})" if slot else "")
    if trigger in {"manual", "api"}:
        who = alert.get("user")
        label = "Chạy lại bảng lỗi" if alert.get("is_retry") else "Chạy tay"
        return label + (f" bởi {who}" if who else "")
    return f"Lượt {trigger}" if trigger else "Lượt chạy"


def _timing(alert: dict) -> str:
    started, finished = _local(alert.get("started_at")), _local(alert.get("finished_at"))
    if started is None or finished is None:
        return ""
    return f"{_clock(started, finished)}–{_clock(finished)} ({_span((finished - started).total_seconds())})"


def _source_wait_text(alert: dict) -> str:
    """How long the source has kept this load waiting.

    A scheduled run only starts once the start-condition gate has given up
    (hours after its scheduled time); its own ten-minute wait is the tail of
    that, so the wait is counted from the scheduled time.
    """
    check = alert.get("readiness_check")
    finished = _local(alert.get("finished_at"))
    occurrence = _local(alert.get("occurrence"))
    waited = alert.get("readiness_wait_s")
    if occurrence is not None and finished is not None and finished > occurrence:
        since = f"đã chờ {_span((finished - occurrence).total_seconds())} (từ {_clock(occurrence, finished)})"
    elif waited:
        since = f"đã chờ {_span(waited)}"
    else:
        since = ""
    text = "Nguồn chưa có dữ liệu" + (f": {check}" if check else "")
    return text + (f" — {since}" if since else "") + ". Chưa đọc/ghi dòng nào."


def _exhausted(alert: dict) -> bool:
    n, most = alert.get("attempt"), alert.get("max_attempts")
    return alert.get("trigger") == "reconcile" and bool(n) and bool(most) and n >= most


def _will_retry(alert: dict) -> bool:
    """Whether the reconciler will run this occurrence again by itself.

    It only reloads cron pipelines that have loaded on their own before
    (`batch_freshness_reconciler._behind`); `reconcilable` carries that.
    """
    return (
        alert.get("trigger") in {"schedule", "auto_retry", "reconcile"}
        and bool(alert.get("scheduled"))
        and bool(alert.get("reconcile_enabled"))
        and alert.get("reconcilable") is True
        and not _exhausted(alert)
    )


def _next_step(event, alert: dict) -> str:
    if event.event_type == "PIPELINE_SUCCESS":
        return ""
    if alert.get("trigger") in {"manual", "api"}:
        return "Chạy tay: hệ thống không tự chạy lại."
    if alert.get("kind") == "source_not_ready":
        if alert.get("scheduled") and alert.get("reconcile_enabled"):
            return ("Hệ thống tự kiểm lại nguồn 30 phút/lần và chạy ngay khi nguồn có; "
                    "không có thì lượt lịch kế tiếp tự lấy bù.")
        return ""
    if _exhausted(alert):
        return f"⚠️ <b>Hệ thống đã tự chạy lại hết {alert['max_attempts']} lần — cần người xử lý.</b>"
    if _will_retry(alert):
        return "Hệ thống sẽ tự chạy lại; kết quả trả lời ngay dưới tin này."
    return "⚠️ <b>Hệ thống không tự chạy lại job này — cần người xử lý.</b>"


def batch_alert_hold(event) -> str | None:
    """Why this run's outcome is not posted to the team chat, or None.

    Only failures are held; a success still closes whatever is open. An
    event without run context (older producers) is posted as before.
    """
    if event.event_type not in {"PIPELINE_FAILED", "PIPELINE_PARTIAL_SUCCESS"}:
        return None
    alert = _alert(event)
    if not alert or alert.get("trigger") in {"manual", "api"}:
        return None
    if alert.get("kind") == "source_not_ready":
        return "source_wait"
    if _will_retry(alert):
        return "will_retry"
    return None


def _run_cause(event) -> tuple[str, str]:
    from app.services.batch_failure import describe_batch_failure

    meta = event.event_metadata or {}
    raw = meta.get("error") or (event.body if event.event_type == "PIPELINE_FAILED" else "")
    if not raw:
        return "", ""
    described = describe_batch_failure(raw)
    code = "" if described.code == "BATCH_EXECUTION_FAILED" else f" [{described.code}]"
    return plain_reason(described.summary + code), described.action


def _table_lines(alert: dict, fallback_names: list[str]) -> list[str]:
    failed = alert.get("failed") or [{"table": name} for name in fallback_names]
    if not failed:
        return []
    finished = _local(alert.get("finished_at"))
    # Tables failing for the same reason share one line: forty tables of one
    # source going down at once is one problem, not forty.
    grouped: dict[str, list[dict]] = {}
    for item in failed:
        grouped.setdefault(plain_reason(item.get("reason")), []).append(item)
    lines, shown = [], 0
    for reason, items in list(grouped.items())[:_TABLE_LINES]:
        names = ", ".join(_esc(item.get("table") or "?") for item in items[:6])
        shown += min(len(items), 6)
        line = f"• {names}"
        if reason:
            line += f" — {_esc(reason)}"
        # Since when the data is stale is the impact; only one table's worth
        # fits on a line.
        if len(items) == 1 and "last_success_at" in items[0]:
            last = items[0]["last_success_at"]
            line += (f" · nạp được gần nhất {_clock(last, finished)}" if last
                     else " · chưa từng nạp thành công")
        lines.append(line)
    hidden = int(alert.get("failed_count") or len(failed)) - shown
    if hidden > 0:
        lines.append(f"• … và {hidden} bảng khác")
    return lines


def _link(event, alert: dict) -> str:
    url = event.action_url or ""
    if not url:
        return ""
    if url.startswith("/"):
        url = settings.APP_BASE_URL.rstrip("/") + "/" + url.lstrip("/")
    number = alert.get("run_number")
    label = f"Mở run #{number}" if number else "Mở chi tiết"
    return f'<a href="{html.escape(url, quote=True)}">{label}</a>'


def format_batch_alert(event, *, since: str | None = None, chronic_days: int = 0) -> str:
    """The message that opens an incident (or stands alone for a success)."""
    alert = _alert(event)
    icon, label = _status(event, alert)
    system = alert.get("system") or getattr(settings, "TELEGRAM_SYSTEM_LABEL", "")
    head = f"{icon} <b>{label}</b> · <b>{_esc(_name(event))}</b>" + (f" · {_esc(system)}" if system else "")
    lines = [head]
    when = " · ".join(part for part in (_attempt(alert) if alert else "", _timing(alert)) if part)
    if when:
        lines.append(_esc(when))
    if chronic_days >= 2 and since:
        lines.append(f"⚠️ Lỗi lặp lại ngày thứ {chronic_days} (từ {_clock(since)})")

    meta = event.event_metadata or {}
    if event.event_type == "PIPELINE_SUCCESS":
        if event.body:
            lines.append(_esc(_vn_numbers(event.body[:1600])))
    elif alert.get("kind") == "source_not_ready":
        lines.append(_esc(_source_wait_text(alert)))
    else:
        total = alert.get("tables_total") or 0
        tables = _table_lines(alert, list(meta.get("failed_tables") or []))
        cause, action = _run_cause(event)
        if tables:
            count = alert.get("failed_count") or len(meta.get("failed_tables") or []) or len(tables)
            lines.append(f"Bảng chưa cập nhật {count}/{total}:" if total else "Bảng chưa cập nhật:")
            lines.extend(tables)
        reasons = " ".join(tables)
        if cause and _esc(cause) not in reasons:
            lines.append(f"Nguyên nhân: {_esc(cause)}")
        if action:
            lines.append(f"Gợi ý: {_esc(action)}")
    step = _next_step(event, alert)
    if step:
        lines.append(step)
    link = _link(event, alert)
    if link:
        lines.append(link)
    return "\n".join(lines)


def format_batch_update(event, *, opened_at: str | None = None) -> str:
    """One line under the incident: a further attempt, or the recovery."""
    alert = _alert(event)
    finished = _local(alert.get("finished_at"))
    attempt = _attempt(alert) if alert else "Lượt chạy"
    link = _link(event, alert)
    if event.event_type == "PIPELINE_SUCCESS":
        ok, total = alert.get("tables_ok"), alert.get("tables_total")
        rows = (event.event_metadata or {}).get("rows_written")
        parts = [f"✅ <b>Đã ổn</b> lúc {_clock(finished)}", _esc(attempt)]
        if total:
            parts.append(f"{ok}/{total} bảng")
        if rows is not None:
            parts.append(f"{vn_number(rows)} dòng")
        text = " · ".join(parts)
        opened = _local(opened_at)
        if opened is not None and finished is not None:
            text += f"\nSự cố kéo dài {_span((finished - opened).total_seconds())}."
        return text + (f"\n{link}" if link else "")
    icon, label = _status(event, alert)
    if alert.get("kind") == "source_not_ready":
        detail = "nguồn vẫn chưa sẵn sàng"
    else:
        failed = alert.get("failed") or []
        first = plain_reason(failed[0].get("reason")) if failed else ""
        cause = first or _run_cause(event)[0]
        detail = "vẫn lỗi" + (f": {cause}" if cause else "")
    text = f"↪ {icon} {_clock(finished)} {_esc(attempt)} — {_esc(detail)}"
    step = _next_step(event, alert)
    if _exhausted(alert) and step:
        text += f"\n{step}"
    return text + (f"\n{link}" if link else "")


@dataclass(frozen=True)
class Plan:
    """What to post for one destination, and what it does to the incident."""
    text: str
    reply_to: int | None
    silent: bool
    # The incident to keep after a successful send; None closes it.
    incident: dict | None


def _same_episode(incident: dict, alert: dict, now: datetime) -> bool:
    mine, theirs = alert.get("occurrence"), incident.get("occurrence")
    if mine and theirs:
        return _local(mine) == _local(theirs)
    opened = _local(incident.get("updated_at") or incident.get("opened_at"))
    return opened is not None and (now - opened).total_seconds() < _SAME_EPISODE_HOURS * 3600


def plan_batch_message(event, incident: dict | None, *, now: datetime | None = None) -> Plan | None:
    """Decide one destination's message; None means there is nothing to say.

    `incident` is what this chat was last told about this pipeline.
    """
    now = (now or datetime.now(timezone.utc)).astimezone(_TZ)
    alert = _alert(event)
    manual = alert.get("trigger") in {"manual", "api"}
    if event.event_type == "PIPELINE_SUCCESS":
        if incident and incident.get("message_id"):
            return Plan(format_batch_update(event, opened_at=incident.get("since") or incident.get("opened_at")),
                        int(incident["message_id"]), True, None)
        return None
    stamp = now.isoformat()
    if incident and incident.get("message_id") and _same_episode(incident, alert, now):
        kept = {**incident, "updated_at": stamp}
        return Plan(format_batch_update(event), int(incident["message_id"]),
                    not _exhausted(alert), kept)
    since = (incident or {}).get("since") or stamp
    days = 0
    if incident:
        start = _local(since)
        days = (now.date() - start.date()).days + 1 if start else 0
    text = format_batch_alert(event, since=since if incident else None, chronic_days=days)
    fresh = {
        "message_id": None,
        "opened_at": stamp,
        "updated_at": stamp,
        "since": since,
        "occurrence": alert.get("occurrence"),
        "run_id": (event.event_metadata or {}).get("run_id"),
    }
    return Plan(text, None, manual or days >= _CHRONIC_DAYS, fresh)



# ---------------------------------------------------------------------------
# Late data (PIPELINE_FRESHNESS_LATE)
#
# 02/11/2026 the chat read "Bảng chậm nhất đã 16068 phút chưa có lần nạp thành
# công; ngưỡng 4320 phút" — no table, minutes nobody converts, nothing about
# why or who acts — as a fresh ping beside the pipeline's own failure thread.
# It now names the late tables, says since when and what their last attempt
# did, and joins the pipeline's open incident instead of opening a second one.
# ---------------------------------------------------------------------------

FRESHNESS_EVENT = "PIPELINE_FRESHNESS_LATE"
_REASON_CHARS = 120


def is_freshness_event(event) -> bool:
    return (
        event.event_type == FRESHNESS_EVENT
        and str(event.resource_type or "") == "pipeline"
        and bool(event.resource_id)
        and bool(_freshness(event))
    )


def _freshness(event) -> dict:
    return dict((event.event_metadata or {}).get("freshness") or {})


def duration_text(minutes) -> str:
    """`3 ngày`, `26 giờ`: a threshold in the unit the wizard showed it in."""
    minutes = int(minutes or 0)
    if minutes and minutes % (24 * 60) == 0:
        return f"{minutes // (24 * 60)} ngày"
    if minutes and minutes % 60 == 0:
        return f"{minutes // 60} giờ"
    return f"{minutes} phút"


def _short(text: str | None) -> str:
    text = plain_reason(text)
    return text if len(text) <= _REASON_CHARS else text[:_REASON_CHARS - 1].rstrip() + "…"


def _last_attempt(item: dict, now: datetime) -> str:
    """What the table's most recent run did — the reason it is late."""
    last = item.get("last") or {}
    status = last.get("status")
    if not status and not item.get("last_success_at"):
        return "Chưa chạy lần nào"
    # A late table whose newest attempt is a success has had no attempt since.
    if not status or status == "success":
        return "Chưa chạy lại lần nào từ đó"
    run = f"#{last['run_number']} " if last.get("run_number") else ""
    when = f"Lần chạy {run}lúc {_clock(last.get('finished_at'), now)}"
    if status == "canceled":
        return f"{when} bị huỷ"
    reason = _short(last.get("reason"))
    return f"{when} lỗi" + (f": {reason}" if reason else "")


def freshness_lines(event, *, now: datetime | None = None) -> list[tuple[str, str]]:
    """Per late table: what is stale since when, and what its last run did.

    Plain text; the caller escapes it.
    """
    now = (now or datetime.now(timezone.utc)).astimezone(_TZ)
    data = _freshness(event)
    lines = []
    for item in data.get("late") or []:
        last_ok = _local(item.get("last_success_at"))
        if last_ok is None:
            since = "chưa từng nạp thành công"
        else:
            since = (f"nạp được gần nhất {_clock(last_ok, now)} "
                     f"({_span((now - last_ok).total_seconds())} trước)")
        lines.append((f"{item.get('table') or '?'} — {since}", _last_attempt(item, now)))
    hidden = int(data.get("late_count") or 0) - len(lines)
    if hidden > 0:
        lines.append((f"… và {hidden} bảng khác", ""))
    return lines


def freshness_body(event, *, now: datetime | None = None) -> str:
    """The in-app text of a late-data alert."""
    return "\n".join(
        head + (f"\n  {detail}" if detail else "")
        for head, detail in freshness_lines(event, now=now)
    )


def freshness_title(name: str, data: dict) -> str:
    return f"{name}: dữ liệu trễ quá {duration_text(data.get('threshold_minutes'))}"


def format_freshness_alert(event, *, now: datetime | None = None) -> str:
    """The message that opens the pipeline's incident about late data."""
    now = (now or datetime.now(timezone.utc)).astimezone(_TZ)
    data = _freshness(event)
    system = data.get("system") or getattr(settings, "TELEGRAM_SYSTEM_LABEL", "")
    lines = [f"⏰ <b>DỮ LIỆU TRỄ</b> · <b>{_esc(_name(event))}</b>"
             + (f" · {_esc(system)}" if system else "")]
    count, total = data.get("late_count") or 0, data.get("tables_total") or 0
    lines.append(
        f"Quá {duration_text(data.get('threshold_minutes'))} chưa có dữ liệu mới: "
        f"{count}/{total} bảng" if total else
        f"Quá {duration_text(data.get('threshold_minutes'))} chưa có dữ liệu mới:"
    )
    for head, detail in freshness_lines(event, now=now):
        lines.append(f"• {_esc(head)}")
        if detail:
            lines.append(f"   ↳ {_esc(detail)}")
    following = _local(data.get("next_run_at"))
    if following is not None:
        lines.append(f"Lượt lịch kế tiếp: {_clock(following, now)}.")
    if data.get("source_wait"):
        lines.append("Lần chạy gần nhất dừng vì nguồn chưa có dữ liệu — kiểm tra phía nguồn.")
    else:
        lines.append("⚠️ <b>Không có lượt nào đang chạy hay chờ tự chạy lại — cần người xử lý.</b>")
    url = event.action_url or ""
    if url:
        if url.startswith("/"):
            url = settings.APP_BASE_URL.rstrip("/") + "/" + url.lstrip("/")
        lines.append(f'<a href="{html.escape(url, quote=True)}">Mở pipeline</a>')
    return "\n".join(lines)


def format_freshness_update(event, *, now: datetime | None = None) -> str:
    """The same news as one line under an incident already open."""
    data = _freshness(event)
    tables = [item.get("table") or "?" for item in data.get("late") or []][:3]
    more = int(data.get("late_count") or 0) - len(tables)
    names = ", ".join(tables) + (f" và {more} bảng khác" if more > 0 else "")
    return (f"↪ ⏰ Dữ liệu trễ quá {duration_text(data.get('threshold_minutes'))}: "
            f"{_esc(names)}")


def plan_freshness_message(event, incident: dict | None, *, now: datetime | None = None) -> Plan:
    """Join the pipeline's open incident quietly, or open one.

    Opening it as a batch incident is what lets the pipeline's next success
    reply "Đã ổn" under it and close it, exactly as for a failed run.
    """
    now = (now or datetime.now(timezone.utc)).astimezone(_TZ)
    stamp = now.isoformat()
    if incident and incident.get("message_id"):
        return Plan(format_freshness_update(event, now=now), int(incident["message_id"]), True,
                    {**incident, "updated_at": stamp})
    fresh = {
        "message_id": None,
        "opened_at": stamp,
        "updated_at": stamp,
        "since": stamp,
        "occurrence": None,
        "run_id": None,
    }
    # A source that has not published is not the platform's to fix: the
    # message stays in the chat but does not ring.
    return Plan(format_freshness_alert(event, now=now), None,
                bool(_freshness(event).get("source_wait")), fresh)


# ---------------------------------------------------------------------------
# Loaded periods that differ from the source (period audit, OpenSpec 012)
#
# 02/11/2026 both chats got "Kiểm kỳ đã nạp: 3 kỳ lệch nguồn" every ten
# minutes for hours. The source had rewritten two columns over 25 days of one
# table; the audit reloads one period per tick, and every tick that queued a
# reload posted. A table now opens one message when its periods differ from
# the source, gets a reply with sound only when a period needs a person, and a
# quiet reply when none differs any more. The reloads themselves post nothing.
# ---------------------------------------------------------------------------

PERIOD_AUDIT_EVENT = "RECONCILIATION_UNMATCH"
_PERIODS_LISTED = 6
_COLUMNS_LISTED = 6


def is_period_audit_event(event) -> bool:
    return (
        event.event_type == PERIOD_AUDIT_EVENT
        and str(event.resource_type or "") == "pipeline_table"
        and bool(event.resource_id)
        and bool(_period_audit(event).get("phase"))
    )


def _period_audit(event) -> dict:
    return dict((event.event_metadata or {}).get("period_audit") or {})


def period_text(period) -> str:
    """`07/10`, `09/2026`, `toàn bảng`: a period the way the team says it."""
    p = str(period or "")
    if p == "*":
        return "toàn bảng"
    if len(p) == 8 and p.isdigit():
        return f"{p[6:]}/{p[4:6]}"
    if len(p) == 6 and p.isdigit():
        return f"{p[4:]}/{p[:4]}"
    return p


def periods_text(periods) -> str:
    """A few periods by name; many as `n kỳ (first → last)`."""
    items = [period_text(p) for p in sorted(periods or [])]
    if len(items) <= _PERIODS_LISTED:
        return ", ".join(items)
    return f"{len(items)} kỳ ({items[0]} → {items[-1]})"


def _needs_person_lines(data: dict) -> list[str]:
    by_why: dict[str, list] = {}
    for item in data.get("stuck") or []:
        by_why.setdefault(item.get("why") or "cần xem", []).append(item.get("period"))
    return [f"kỳ {periods_text(periods)}: {why}" for why, periods in by_why.items()]


def period_audit_lines(data: dict) -> list[str]:
    """The message without its heading, as plain text (the inbox body)."""
    phase, table = data.get("phase"), data.get("table") or "?"
    if phase == "closed":
        line = f"Hết lệch nguồn · {table}: {int(data.get('fixed') or 0)} kỳ đã khớp lại."
        left = data.get("left") or []
        if left:
            line += (f" Còn {periods_text(left)} cũ hơn {data.get('lookback_days')} ngày vẫn lệch,"
                     " không kiểm nữa — cần thì Nạp bù (=) tay.")
        return [line]
    if phase == "stuck":
        return ([f"Cần người xem · {table}:"]
                + [f"• {line}" for line in _needs_person_lines(data)]
                + ["Kiểm tra phía nguồn (có thể đang ghi dở), rồi Nạp bù (=) các kỳ đó trên UI."])
    periods = data.get("periods") or []
    lines = [f"Bảng {table}: {len(periods)} kỳ đã nạp khác nguồn hiện tại — kỳ {periods_text(periods)}."
             if len(periods) <= _PERIODS_LISTED else
             f"Bảng {table}: {periods_text(periods)} đã nạp khác nguồn hiện tại."]
    columns = list(data.get("columns") or [])
    rows_differ = int(data.get("rows_differ") or 0)
    shown = ", ".join(columns[:_COLUMNS_LISTED]) + (
        f" và {len(columns) - _COLUMNS_LISTED} cột khác" if len(columns) > _COLUMNS_LISTED else "")
    if rows_differ:
        lines.append(f"Số dòng khác ở {rows_differ} kỳ" + (f"; cột khác: {shown}." if columns else "."))
    elif columns:
        lines.append(f"Số dòng vẫn khớp; khác ở cột {shown}.")
    if data.get("mode") == "repair":
        lines.append(f"Hệ thống tự nạp lại từng kỳ (tối đa {data.get('per_day')} lượt/ngày), "
                     "không cần làm gì — xong sẽ trả lời một dòng ở đây.")
    else:
        lines.append("Chế độ chỉ báo cáo: không tự nạp lại — Nạp bù (=) từng kỳ trên UI.")
    stuck = _needs_person_lines(data)
    if stuck:
        lines.append("⚠️ Cần người xem: " + "; ".join(stuck) + ".")
    return lines


def period_audit_title(data: dict) -> str:
    table, phase = data.get("table") or "?", data.get("phase")
    if phase == "closed":
        return f"{table}: hết lệch nguồn"
    if phase == "stuck":
        return f"{table}: {len(data.get('stuck') or [])} kỳ lệch nguồn cần người xem"
    return f"{table}: {len(data.get('periods') or [])} kỳ lệch nguồn"


def format_period_audit_alert(event) -> str:
    data = _period_audit(event)
    body = [_esc(line) for line in period_audit_lines(data)]
    if data.get("phase") == "closed":
        return "✅ " + "\n".join(body)
    if data.get("phase") == "stuck":
        return "↪ ⚠️ " + "\n".join(body)
    system = data.get("system") or getattr(settings, "TELEGRAM_SYSTEM_LABEL", "")
    lines = [f"🔍 <b>LỆCH NGUỒN</b> · <b>{_esc(data.get('pipeline') or _name(event))}</b>"
             + (f" · {_esc(system)}" if system else "")] + body
    url = event.action_url or ""
    if url:
        if url.startswith("/"):
            url = settings.APP_BASE_URL.rstrip("/") + "/" + url.lstrip("/")
        lines.append(f'<a href="{html.escape(url, quote=True)}">Mở pipeline</a>')
    return "\n".join(lines)


def plan_period_audit_message(event, incident: dict | None, *, now: datetime | None = None) -> Plan:
    """One thread per audited table: opened, replied to when a person is needed, closed quietly."""
    stamp = (now or datetime.now(timezone.utc)).astimezone(_TZ).isoformat()
    phase = _period_audit(event).get("phase")
    text = format_period_audit_alert(event)
    if phase == "open":
        return Plan(text, None, False, {"message_id": None, "opened_at": stamp, "updated_at": stamp})
    reply_to = int(incident["message_id"]) if incident and incident.get("message_id") else None
    if phase == "closed":
        return Plan(text, reply_to, True, None)
    return Plan(text, reply_to, False, {**incident, "updated_at": stamp} if reply_to else None)
