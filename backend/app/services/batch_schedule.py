"""One cron contract for API validation, schedule preview and execution."""

from datetime import datetime
from zoneinfo import ZoneInfo

from croniter import croniter
from app.core.config import settings


def validate_cron(value: str | None) -> str | None:
    if value is None:
        return None
    value = value.strip()
    if len(value.split()) != 5 or not croniter.is_valid(value):
        raise ValueError("Cron phải có 5 trường hợp lệ: phút, giờ, ngày, tháng, thứ.")
    try:
        croniter(value, datetime.now(ZoneInfo(settings.APP_TIMEZONE))).get_next(
            datetime
        )
    except (ValueError, OverflowError) as exc:
        raise ValueError(
            "Cron không có lần chạy hợp lệ trong khoảng thời gian hỗ trợ."
        ) from exc
    return value


def next_occurrences(value: str, count: int = 5):
    validated = validate_cron(value)
    iterator = croniter(validated, datetime.now(ZoneInfo(settings.APP_TIMEZONE)))
    return [iterator.get_next(datetime) for _ in range(count)]


def previous_occurrence(value: str, now: datetime | None = None) -> datetime:
    """The most recent time this cron was due, at or before ``now``.

    Freshness is judged against the schedule rather than against the calendar
    day. "No data today" is the wrong question for anything that does not run
    daily — two of the live pipelines fire on days 2 and 4, or 5, 7 and 9, of
    the month — and asking it would report them behind every other day of
    their normal cycle.
    """
    validated = validate_cron(value)
    tz = ZoneInfo(settings.APP_TIMEZONE)
    reference = now.astimezone(tz) if now else datetime.now(tz)
    return croniter(validated, reference).get_prev(datetime)
