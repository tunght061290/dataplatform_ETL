"""Which slices a sliced incremental table should hold (pure, no database)."""
from datetime import date, datetime
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest

from app.services import backfill_slices as slices
from app.services.backfill_gate import default_policy, in_quiet_window

VN = ZoneInfo("Asia/Ho_Chi_Minh")
T2 = "{{ to_yyyymmdd(run_date_offset(days=-2)) }}"
LAST_MONTH_FIRST_DAY = "{{ to_yyyymmdd(first_day_of_month(run_date_offset(months=-1))) }}"
LAST_MONTH = "{{ to_yyyymm(run_date_offset(months=-1)) }}"
TWO_DAY_WINDOW = "{{ run_date_offset(days=-1) }}..{{ run_date }}"


def table(expression, kind, **extra):
    return SimpleNamespace(
        id="t", sync_mode="incremental", watermark_column="DAY_KEY",
        watermark_initial=expression, watermark_value_kind=kind, **extra,
    )


def pipe(cron=None):
    return SimpleNamespace(
        sync_mode="incremental", schedule_type="cron" if cron else "manual",
        cron_expression=cron,
    )


def test_values_follow_the_column_grain():
    assert slices.enumerate_values("20240228", "20240301", "yyyymmdd") == [
        "20240228", "20240229", "20240301",
    ]
    assert slices.enumerate_values("202511", "202602", "yyyymm") == [
        "202511", "202512", "202601", "202602",
    ]
    assert slices.enumerate_values("2026-09-30", "2026-10-01", "iso_date") == [
        "2026-09-30", "2026-10-01",
    ]


def test_a_daily_t2_schedule_expects_one_day_per_fire():
    now = datetime(2026, 10, 1, 10, 0, tzinfo=VN)
    expected = slices.expected_values(
        pipe("30 3 * * *"), table(T2, "yyyymmdd"), date(2026, 9, 27), date(2026, 10, 1), now
    )
    assert sorted(expected) == ["20260925", "20260926", "20260927", "20260928", "20260929"]
    assert expected["20260929"] == datetime(2026, 10, 1, 3, 30, tzinfo=VN)


def test_a_fire_later_today_is_not_expected_yet():
    now = datetime(2026, 10, 1, 2, 0, tzinfo=VN)
    expected = slices.expected_values(
        pipe("30 3 * * *"), table(T2, "yyyymmdd"), date(2026, 9, 30), date(2026, 10, 1), now
    )
    assert sorted(expected) == ["20260928"]


def test_a_monthly_period_is_expected_once_and_scheduled_ahead():
    monthly = pipe("0 19 5,7,9 * *")
    t = table(LAST_MONTH, "yyyymm")
    now = datetime(2026, 10, 1, 10, 0, tzinfo=VN)
    expected = slices.expected_values(monthly, t, date(2026, 8, 1), date(2026, 10, 1), now)
    assert sorted(expected) == ["202607", "202608"]
    # Fired on the 5th, 7th and 9th: the slice belongs to the last of them.
    assert expected["202608"] == datetime(2026, 9, 9, 19, 0, tzinfo=VN)
    upcoming = slices.upcoming_values(monthly, t, now)
    assert upcoming["202609"] == datetime(2026, 10, 5, 19, 0, tzinfo=VN)


def test_without_a_cron_every_day_is_expected():
    now = datetime(2026, 10, 1, 10, 0, tzinfo=VN)
    expected = slices.expected_values(
        pipe(), table(T2, "yyyymmdd"), date(2026, 9, 30), date(2026, 10, 1), now
    )
    assert sorted(expected) == ["20260928", "20260929"]


def test_a_window_slice_expects_every_day_it_covers():
    now = datetime(2026, 10, 1, 10, 0, tzinfo=VN)
    expected = slices.expected_values(
        pipe("0 1 * * *"), table(TWO_DAY_WINDOW, "iso_date"),
        date(2026, 9, 30), date(2026, 10, 1), now,
    )
    assert sorted(expected) == ["2026-09-29", "2026-09-30", "2026-10-01"]


def test_a_range_is_split_the_way_the_schedule_cuts_it():
    # A monthly period stored as YYYYMMDD: one part per month, not thirty.
    monthly = table(LAST_MONTH_FIRST_DAY, "yyyymmdd")
    assert slices.slice_parts(monthly, "20251201", "20260301") == [
        ("20251201", "20251201"), ("20260101", "20260101"),
        ("20260201", "20260201"), ("20260301", "20260301"),
    ]
    daily = table(T2, "yyyymmdd")
    assert [lo for lo, _ in slices.slice_parts(daily, "20260930", "20261002")] == [
        "20260930", "20261001", "20261002",
    ]
    with pytest.raises(ValueError, match="không có lát"):
        slices.slice_parts(monthly, "20260102", "20260130")
    with pytest.raises(ValueError, match="không nạp theo lát"):
        slices.slice_parts(table("20260101", "yyyymmdd"), "20260101", "20260102")
    with pytest.raises(ValueError, match="định dạng"):
        slices.slice_parts(daily, "2026-09-30", "20261002")


def test_listed_slices_are_checked_deduplicated_and_ordered():
    assert slices.listed_parts(["20260929", "20260927", "20260929"], "yyyymmdd") == [
        ("20260927", "20260927"), ("20260929", "20260929"),
    ]
    for bad in ["2026-09-29", "20260230", "2026092", "x"]:
        with pytest.raises(ValueError):
            slices.listed_parts([bad], "yyyymmdd")
    with pytest.raises(ValueError):
        slices.listed_parts(["20260929"], "integer")


def test_only_dynamic_slices_of_a_known_grain_are_supported():
    p = pipe("0 3 * * *")
    assert slices.unsupported_reason(p, table(T2, "yyyymmdd")) is None
    assert slices.unsupported_reason(p, table("20260101", "yyyymmdd")) == "cursor"
    assert slices.unsupported_reason(p, table(T2, "integer")) == "value_kind"
    full_load = SimpleNamespace(
        sync_mode="full_load", watermark_column=None, watermark_initial=None,
        watermark_value_kind=None,
    )
    assert slices.unsupported_reason(p, full_load) == "not_incremental"


def test_quiet_window_including_one_across_midnight():
    policy = {"quiet_from": "00:00", "quiet_to": "07:30"}
    assert in_quiet_window(policy, datetime(2026, 10, 1, 3, 0, tzinfo=VN))
    assert not in_quiet_window(policy, datetime(2026, 10, 1, 7, 30, tzinfo=VN))
    night = {"quiet_from": "22:00", "quiet_to": "06:00"}
    assert in_quiet_window(night, datetime(2026, 10, 1, 23, 0, tzinfo=VN))
    assert in_quiet_window(night, datetime(2026, 10, 1, 5, 59, tzinfo=VN))
    assert not in_quiet_window(night, datetime(2026, 10, 1, 12, 0, tzinfo=VN))
    assert not in_quiet_window({"quiet_from": None, "quiet_to": None}, datetime.now(VN))


def test_default_policy_reads_the_deployment_setting(monkeypatch):
    from app.core.config import settings

    monkeypatch.setattr(settings, "BATCH_BACKFILL_QUIET_WINDOW", "23:00-06:30")
    monkeypatch.setattr(settings, "BATCH_BACKFILL_YIELD_MINUTES", 45)
    assert default_policy() == {"quiet_from": "23:00", "quiet_to": "06:30", "yield_minutes": 45}
    monkeypatch.setattr(settings, "BATCH_BACKFILL_QUIET_WINDOW", "")
    assert default_policy()["quiet_from"] is None
