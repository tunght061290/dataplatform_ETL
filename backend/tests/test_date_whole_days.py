"""A range on a DATE/TIMESTAMP watermark is whole days, both ends included.

29/10/2026, BSS CSS.GHTT_CHUYENDOI.NGAY_CN (Oracle DATE with a time of
day). The run-date window `T-1..T` was read as `>= T-1 00:00 AND <= T 00:00`:
yesterday plus the rows stamped at midnight today, and all of today on a
date-only column. Everything that counts days — reload slices, gaps, sync
flags — read the same window as two days, and a reload slice `(28, 28)` read
only the rows stamped at midnight. A bare-date bound now ends its day: the
read, the target delete and the count stop before 00:00 of the next day.
"""
from datetime import date
from types import SimpleNamespace

import pytest

from app.services import backfill_slices as slices
from app.services import reconciliation_service as r
from app.services.pipeline_run_service import _substitute_placeholders
from app.services.watermark_template import day_after

SINK = "BSS_CSS_GHTT_CHUYENDOI"
WHERE = f"NGAY_CN > '${{LAST_WATERMARK__{SINK}}}'"


def _sub(kind: str, rng: tuple[str, str], db: str = "oracle") -> str:
    return _substitute_placeholders(
        WHERE,
        source_password="",
        sink_password="",
        last_watermark="",
        backfill_ranges_by_sink={SINK: rng},
        per_table_value_kinds={SINK: kind},
        source_db_type=db,
    )


@pytest.mark.parametrize("kind,value,expected", [
    ("iso_date", "2026-10-28", "2026-10-29"),
    ("iso_datetime", "2026-10-31", "2026-11-01"),
    ("iso_date", " 2026-12-31 ", "2027-01-01"),
    # An instant is a bound as written.
    ("iso_datetime", "2026-10-28 18:00:00", None),
    ("iso_date", "2026-10-28T00:00:00", None),
    # Keys and counters name values, not days.
    ("yyyymmdd", "20261028", None),
    ("integer", "2026-10-28", None),
    (None, "2026-10-28", None),
    ("iso_date", None, None),
    ("iso_date", "2026-02-30", None),
])
def test_day_after(kind, value, expected):
    assert day_after(kind, value) == expected


def test_one_day_of_an_oracle_date_is_read_from_midnight_to_midnight():
    assert _sub("iso_date", ("2026-10-28", "2026-10-28")) == (
        "NGAY_CN >= TO_DATE('2026-10-28 00:00:00', 'YYYY-MM-DD HH24:MI:SS') "
        "AND NGAY_CN < TO_DATE('2026-10-29 00:00:00', 'YYYY-MM-DD HH24:MI:SS')"
    )


def test_a_timestamp_window_of_seven_days_ends_before_the_eighth():
    assert _sub("iso_datetime", ("2026-10-22", "2026-10-28")) == (
        "NGAY_CN >= TO_DATE('2026-10-22 00:00:00', 'YYYY-MM-DD HH24:MI:SS') "
        "AND NGAY_CN < TO_DATE('2026-10-29 00:00:00', 'YYYY-MM-DD HH24:MI:SS')"
    )


def test_other_sources_compare_text_the_same_way():
    assert _sub("iso_date", ("2026-10-28", "2026-10-28"), db="postgresql") == (
        "NGAY_CN >= '2026-10-28' AND NGAY_CN < '2026-10-29'"
    )


def test_a_bound_with_a_time_stays_inclusive():
    assert _sub("iso_datetime", ("2026-10-28 06:00:00", "2026-10-28 18:00:00")) == (
        "NGAY_CN >= TO_DATE('2026-10-28 06:00:00', 'YYYY-MM-DD HH24:MI:SS') "
        "AND NGAY_CN <= TO_DATE('2026-10-28 18:00:00', 'YYYY-MM-DD HH24:MI:SS')"
    )


def test_a_day_key_is_untouched():
    assert _sub("yyyymmdd", ("20261028", "20261028")) == (
        "NGAY_CN >= '20261028' AND NGAY_CN <= '20261028'"
    )


def test_the_count_stops_where_the_run_did():
    run = SimpleNamespace(run_metadata={"ingest_windows": {"T": {
        "mode": "incremental", "watermark_column": "NGAY_CN", "lo": "2026-10-28",
        "hi": "2026-10-28", "hi_exclusive": "2026-10-29", "lower_inclusive": True,
    }}})
    pt = SimpleNamespace(sync_mode="incremental", sink_table="T", watermark_column="NGAY_CN")
    assert r._published_window_condition(run, pt) == (
        "`NGAY_CN` >= '2026-10-28' AND `NGAY_CN` < '2026-10-29'"
    )


def test_a_window_recorded_before_keeps_its_bounds():
    run = SimpleNamespace(run_metadata={"ingest_windows": {"T": {
        "mode": "incremental", "watermark_column": "NGAY_CN", "lo": "2026-10-27",
        "hi": "2026-10-28", "lower_inclusive": True,
    }}})
    pt = SimpleNamespace(sync_mode="incremental", sink_table="T", watermark_column="NGAY_CN")
    assert r._published_window_condition(run, pt) == (
        "`NGAY_CN` >= '2026-10-27' AND `NGAY_CN` <= '2026-10-28'"
    )


@pytest.mark.parametrize("kind", ["iso_date", "iso_datetime"])
def test_yesterday_on_a_date_column_is_one_day(kind):
    # The expression GHTT_CHUYENDOI runs with from 29/10/2026.
    expression = "{{ run_date_offset(days=-1) }}"
    assert slices.slice_window(expression, date(2026, 10, 29)) == ("2026-10-28", "2026-10-28")
    assert slices.slice_values(expression, kind, date(2026, 10, 29)) == ["2026-10-28"]


def test_a_timestamp_column_is_sliced_by_day():
    table = SimpleNamespace(
        sync_mode="incremental", watermark_column="NGAY_CN", watermark_value_kind="iso_datetime",
        watermark_initial="{{ run_date_offset(days=-7) }}..{{ run_date_offset(days=-1) }}",
    )
    assert slices.unsupported_reason(SimpleNamespace(sync_mode="incremental"), table) is None
    assert slices.enumerate_values("2026-10-27", "2026-10-28 23:59:59", "iso_datetime") == [
        "2026-10-27", "2026-10-28",
    ]
    assert slices.slice_parts(table, "2026-10-26", "2026-10-28") == [
        ("2026-10-26", "2026-10-26"), ("2026-10-27", "2026-10-27"), ("2026-10-28", "2026-10-28"),
    ]
    assert slices.listed_parts(["2026-10-28", "2026-10-27"], "iso_datetime") == [
        ("2026-10-27", "2026-10-27"), ("2026-10-28", "2026-10-28"),
    ]


def test_a_timestamp_reload_is_planned_one_day_per_part():
    from app.services.pipeline_operations import backfill_plan

    table = SimpleNamespace(
        id="t1", source_table="GHTT_CHUYENDOI", sink_table=SINK, sync_mode="incremental",
        watermark_column="NGAY_CN", watermark_value_kind="iso_datetime",
        watermark_initial="{{ run_date_offset(days=-1) }}",
    )
    asked = SimpleNamespace(table_id="t1", backfill_from="2026-10-26", backfill_to="2026-10-28",
                            partition_by="day", values=None)
    plan = backfill_plan([table], [asked])
    assert [(p["backfill_from"], p["backfill_to"]) for p in plan] == [
        ("2026-10-26", "2026-10-26"), ("2026-10-27", "2026-10-27"), ("2026-10-28", "2026-10-28"),
    ]
