"""Deciding which tables are behind their own schedule.

The auto-retry sensor only fires on error signatures someone has listed. Three
nights in a row a load was lost to an error that was not on the list, and each
time the gap was found by a person reading row counts. This sensor asks about
the data instead, so a new and unrecognised failure costs nothing extra.

These tests pin the decision, which is the part that can quietly do damage:
reloading something that is fine wastes an hour of source capacity, and
skipping something that is stale is the failure it exists to prevent.
"""
from __future__ import annotations

from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import pytest

from app.core.config import settings
from app.services.batch_schedule import previous_occurrence
from orchestration.sensors import batch_freshness_reconciler as rec


@pytest.fixture(autouse=True)
def _catalog_answers(monkeypatch):
    # The loop asks the lake catalog first; the suite has none. Its own tests:
    # test_reconcile_rerun_and_catalog_outage.py.
    from unittest.mock import AsyncMock

    monkeypatch.setattr(rec, "_catalog_ready", AsyncMock(return_value=(True, "")))


TZ = ZoneInfo(settings.APP_TIMEZONE)
DAILY_0330 = "30 3 * * *"


def _now(hour: int, minute: int = 0, day: int = 15) -> datetime:
    return datetime(2026, 9, day, hour, minute, tzinfo=TZ)


def _row(**kw):
    base = {
        "pipeline_id": "p1", "name": "TTS", "cron": DAILY_0330,
        "created_by": None, "table_id": "t1", "ordinal": 0,
        "source_table": "A", "last_success_at": None, "in_flight": 0,
    }
    base.update(kw)
    return base


# ─── The previous-occurrence contract ────────────────────────────────────
def test_freshness_is_measured_from_the_schedule_not_the_calendar_day():
    """Two live pipelines run on days 2 and 4, or 5, 7 and 9, of the month.

    Asking "did it load today" would report them behind on every other day of
    their cycle and reload them for nothing.
    """
    monthly = "0 18 2,4 * *"

    due = previous_occurrence(monthly, _now(10, day=5))

    assert (due.day, due.hour) == (4, 18)


def test_the_occurrence_is_the_one_that_has_already_passed():
    assert previous_occurrence(DAILY_0330, _now(4, 0)).hour == 3
    # Before today's 03:30, the load that should be present is yesterday's.
    assert previous_occurrence(DAILY_0330, _now(2, 0)).day == 14


# ─── What counts as behind ───────────────────────────────────────────────
def test_a_table_loaded_after_its_scheduled_time_is_not_behind():
    rows = [_row(last_success_at=_now(4, 8))]

    assert rec._behind(rows, _now(7, 0)) == []


def test_a_table_still_carrying_yesterdays_load_is_behind():
    rows = [_row(last_success_at=_now(4, 8, day=14))]

    behind = rec._behind(rows, _now(7, 0))

    assert [c["tables"] for c in behind] == [["A"]]


def test_a_failed_run_whose_data_landed_is_left_alone():
    """The 15/09 shape: every run marked failed, every table actually current.

    An error-driven retry would have reloaded all of them — hours of source
    work to rewrite data that was already correct. Asking about the data gives
    the right answer without knowing anything about the failure.
    """
    rows = [
        _row(ordinal=0, source_table="A", last_success_at=_now(4, 8)),
        _row(ordinal=1, source_table="B", last_success_at=_now(4, 30)),
    ]

    assert rec._behind(rows, _now(7, 0)) == []


def test_only_the_tables_behind_are_selected():
    """A pipeline whose other tables landed must not pay for them again."""
    rows = [
        _row(ordinal=0, source_table="A", last_success_at=_now(4, 8)),
        _row(ordinal=1, source_table="B", last_success_at=_now(4, 8, day=14)),
        _row(ordinal=2, source_table="C", last_success_at=_now(4, 9)),
    ]

    behind = rec._behind(rows, _now(7, 0))

    assert behind[0]["ordinals"] == [1]
    assert behind[0]["total_tables"] == 3


# ─── When it must hold back ──────────────────────────────────────────────
def test_nothing_happens_inside_the_grace_period():
    """A run that is merely still going must not be raced by a reload."""
    rows = [_row(last_success_at=_now(4, 8, day=14))]
    just_after_due = _now(3, 31)

    assert rec._behind(rows, just_after_due) == []


def test_the_grace_period_outlasts_a_run_plus_its_auto_retries():
    """Otherwise this sensor and the auto-retry chain reload the same tables."""
    retry_window = (
        settings.BATCH_PARTIAL_SUCCESS_AUTO_RETRY_DELAY_MIN
        * settings.BATCH_PARTIAL_SUCCESS_AUTO_RETRY_MAX_ATTEMPTS
    )

    assert settings.BATCH_FRESHNESS_GRACE_MIN >= retry_window


def test_a_pipeline_with_a_run_in_flight_is_skipped():
    rows = [_row(last_success_at=_now(4, 8, day=14), in_flight=1)]

    assert rec._behind(rows, _now(7, 0)) == []


def test_an_unparseable_cron_is_left_to_the_scheduler():
    rows = [_row(cron="not a cron", last_success_at=None)]

    assert rec._behind(rows, _now(7, 0)) == []


def test_the_trigger_label_fits_the_column():
    """`pipeline_runs.triggered_by` is varchar(20); a longer value would throw."""
    assert len(rec._TRIGGERED_BY) <= 20


def test_a_pipeline_that_has_never_loaded_is_left_for_a_person():
    """Restoring freshness is not the same as bootstrapping a broken config.

    A pipeline with no successful load anywhere in its history has never
    worked; reloading it on a schedule would not fix that and would surprise
    whoever configured it. One such pipeline is live now, eleven days past due
    and never once loaded — it needs a person, not a retry.
    """
    rows = [
        _row(ordinal=0, source_table="A", last_success_at=None),
        _row(ordinal=1, source_table="B", last_success_at=None),
    ]

    assert rec._behind(rows, _now(7, 0)) == []


def test_a_table_that_missed_its_slot_is_loaded_even_if_it_never_has_been():
    """The never-loaded rule is per pipeline, not per table.

    A table that was on the schedule when the slot came round and got nothing
    from it is behind, whether or not it ever loaded before — that is what
    keeps a first month's failed load from waiting for a person.
    """
    rows = [
        _row(ordinal=0, source_table="A", last_success_at=_now(4, 8),
             joined_at=_now(1, 0, day=1)),
        _row(ordinal=1, source_table="B", last_success_at=None,
             joined_at=_now(1, 0, day=1)),
    ]

    behind = rec._behind(rows, _now(7, 0))

    assert [c["tables"] for c in behind] == [["B"]]


def test_a_table_added_after_the_slot_did_not_miss_it():
    """Adding tables is not a request to load them at once.

    On 28/09 tables whose data another loader had already delivered were
    added to working pipelines; counting them as a slot behind reloaded two
    of them within the hour. A new table loads at its first scheduled run, or
    when someone runs it.
    """
    rows = [
        _row(ordinal=0, source_table="A", last_success_at=_now(4, 8),
             joined_at=_now(1, 0, day=1)),
        _row(ordinal=1, source_table="NEW", last_success_at=None,
             joined_at=_now(10, 0)),
    ]

    assert rec._behind(rows, _now(12, 0)) == []
    # From its first slot on, it is owed like any other table.
    assert [c["tables"] for c in rec._behind(rows, _now(7, 0, day=16))] == [["A", "NEW"]]


def test_a_manual_run_does_not_switch_the_sensor_on_for_other_tables():
    """What a person runs by hand concerns the tables they chose.

    A pipeline that has never loaded on its own is left for a person. Letting
    one hand-run table count as proof that it works handed every sibling to
    this sensor: two BSS tables run by hand on 28/09 would have had it
    reload the other nineteen.
    """
    rows = [
        _row(ordinal=0, source_table="FIXED", last_success_at=_now(6, 0),
             automatic_success_at=None, joined_at=_now(1, 0, day=1)),
        _row(ordinal=1, source_table="OTHER", last_success_at=None,
             automatic_success_at=None, joined_at=_now(1, 0, day=1)),
    ]

    assert rec._behind(rows, _now(7, 0)) == []

    rows[0]["automatic_success_at"] = _now(3, 50)
    assert [c["tables"] for c in rec._behind(rows, _now(7, 0))] == [["OTHER"]]


def _history(*entries):
    return [{"at": at.isoformat(), "cron": cron, "schedule_type": "cron"} for at, cron in entries]


def test_a_new_cron_does_not_owe_slots_from_before_it_existed():
    """BSS_MONTHLY on 28/09: cron changed from days 2,4 to 2,3,4,5,10.

    The new cron's previous occurrence is 10/09, a day the pipeline was never
    scheduled to run. Treating it as owed would reload a month of data the
    old loader already delivered the moment any single table succeeded.
    """
    history = _history(
        (datetime(2026, 9, 9, 14, 9, tzinfo=TZ), "0 18 2,4 * *"),
        (datetime(2026, 9, 28, 10, 25, tzinfo=TZ), "0 18 2,3,4,5,10 * *"),
    )
    now = datetime(2026, 9, 28, 15, 0, tzinfo=TZ)
    assert rec.owed_occurrence("0 18 2,3,4,5,10 * *", history, now) is None

    rows = [
        _row(cron="0 18 2,3,4,5,10 * *", schedule_history=history,
             ordinal=0, source_table="FIXED", last_success_at=now - timedelta(hours=1),
             automatic_success_at=now - timedelta(hours=1)),
        _row(cron="0 18 2,3,4,5,10 * *", schedule_history=history,
             ordinal=1, source_table="DBTB", last_success_at=None),
    ]
    assert rec._behind(rows, now) == []


def test_a_slot_missed_under_the_old_schedule_is_still_owed():
    """Editing the cron must not launder a real miss."""
    history = _history(
        (datetime(2026, 9, 1, 9, 0, tzinfo=TZ), "0 4 * * *"),
        (datetime(2026, 9, 15, 10, 0, tzinfo=TZ), "0 5 * * *"),
    )
    now = datetime(2026, 9, 15, 12, 0, tzinfo=TZ)
    owed = rec.owed_occurrence("0 5 * * *", history, now)
    assert owed == datetime(2026, 9, 15, 4, 0, tzinfo=TZ)

    rows = [_row(cron="0 5 * * *", schedule_history=history,
                 last_success_at=datetime(2026, 9, 14, 4, 20, tzinfo=TZ))]
    assert [c["tables"] for c in rec._behind(rows, now)] == [["A"]]


def test_a_table_change_keeps_the_slot_owed_by_the_tables_already_there():
    """A version bump for a table change keeps the same cron, so today's slot
    is still owed by the tables that were on it — only the newcomer is not."""
    history = _history(
        (datetime(2026, 9, 1, 9, 0, tzinfo=TZ), DAILY_0330),
        (datetime(2026, 9, 15, 10, 0, tzinfo=TZ), DAILY_0330),
    )
    rows = [
        _row(schedule_history=history, ordinal=0, source_table="OLD",
             last_success_at=_now(3, 50, day=14), joined_at=_now(9, 0, day=1)),
        _row(schedule_history=history, ordinal=1, source_table="NEW",
             last_success_at=None, joined_at=_now(10, 0)),
    ]
    assert [c["tables"] for c in rec._behind(rows, _now(12, 0))] == [["OLD"]]


def test_a_period_on_a_manual_schedule_owes_nothing():
    history = [
        {"at": datetime(2026, 9, 1, 9, 0, tzinfo=TZ).isoformat(), "cron": DAILY_0330,
         "schedule_type": "manual"},
        {"at": datetime(2026, 9, 15, 10, 0, tzinfo=TZ).isoformat(), "cron": DAILY_0330,
         "schedule_type": "cron"},
    ]
    assert rec.owed_occurrence(DAILY_0330, history, _now(12, 0)) is None


def test_history_arriving_as_json_text_is_understood():
    """asyncpg hands jsonb back as text unless a codec is registered."""
    import json

    history = json.dumps(_history((datetime(2026, 9, 1, 9, 0, tzinfo=TZ), DAILY_0330)))
    assert rec.owed_occurrence(DAILY_0330, history, _now(7, 0)) == _now(3, 30)


def test_a_full_load_loaded_but_never_published_is_behind():
    """The table run says success, but the process died before promotion
    started: `_v2` holds the load, readers still see the previous table. With
    no publish intent, only the unreset `sink_version` tells the two apart."""
    now = _now(9, 0)
    fresh_but_unpublished = _row(
        last_success_at=now - timedelta(hours=5), sync_mode="full_load", sink_version=2,
    )
    published = _row(
        ordinal=1, source_table="B", last_success_at=now - timedelta(hours=5),
        sync_mode="full_load", sink_version=1,
    )
    behind = rec._behind([fresh_but_unpublished, published], now)
    assert len(behind) == 1 and behind[0]["tables"] == ["A"]


def test_an_incremental_table_is_not_judged_by_sink_version():
    now = _now(9, 0)
    row = _row(last_success_at=now - timedelta(hours=5), sync_mode="incremental", sink_version=2)
    assert rec._behind([row], now) == []



# ── attempts are spaced out (24/09) ───────────────────────────────────────

def test_the_first_attempt_goes_at_once():
    assert rec._backoff_remaining(0, None, _now(6)) == timedelta(0)


def test_the_next_attempt_waits_longer_each_time(monkeypatch):
    monkeypatch.setattr(settings, "BATCH_FRESHNESS_RETRY_BACKOFF_MIN", 20)
    now = _now(7)
    assert rec._backoff_remaining(1, now - timedelta(minutes=5), now) == timedelta(minutes=15)
    assert rec._backoff_remaining(2, now - timedelta(minutes=25), now) == timedelta(minutes=15)
    assert rec._backoff_remaining(2, now - timedelta(minutes=41), now) == timedelta(0)


def _candidate():
    return {
        "pipeline_id": "05c47323-7005-425a-96be-55dc9d5a754e",
        "name": "BSS_QLSC_VIEWS_FULLLOAD_DAILY",
        "due_at": _now(4, 30),
        "occurrence": _now(4, 30).isoformat(),
        "ordinals": [0, 1],
        "total_tables": 2,
        "tables": ["V_A", "V_B"],
        "created_by": None,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("minutes_ago, launched", [(5, 0), (25, 1)])
async def test_a_retry_too_soon_after_the_last_is_deferred_not_spent(
    monkeypatch, minutes_ago, launched,
):
    from unittest.mock import AsyncMock

    now = datetime.now(ZoneInfo(settings.APP_TIMEZONE))
    monkeypatch.setattr(settings, "BATCH_FRESHNESS_RECONCILE_ENABLED", True)
    monkeypatch.setattr(settings, "BATCH_FRESHNESS_RETRY_BACKOFF_MIN", 20)
    monkeypatch.setattr(rec, "_fetch_schedules", AsyncMock(return_value=[]))
    monkeypatch.setattr(rec, "_behind", lambda *_a: [_candidate()])
    monkeypatch.setattr(rec, "_attempts_since", AsyncMock(return_value=1))
    monkeypatch.setattr(
        rec, "_last_attempt_at", AsyncMock(return_value=now - timedelta(minutes=minutes_ago))
    )
    # No start condition: the test is about spacing, not the source (and the
    # suite's database has no tables outside a db_session test).
    monkeypatch.setattr(rec, "_start_conditions", AsyncMock(return_value=[]))
    enqueue = AsyncMock(return_value="run-1")
    monkeypatch.setattr(rec, "_enqueue", enqueue)

    summary = await rec._run()

    assert summary["launched"] == launched
    assert summary["deferred"] == 1 - launched
    assert enqueue.await_count == launched


def test_readiness_wait_is_owned_by_the_scheduler_without_spending_reconcile_attempts():
    row = _row(last_success_at=_now(4, 8, day=14), next_run_at=_now(7, 5))
    assert rec._behind([row], _now(7)) == []
    # Once the scheduler consumes the occurrence, normal recovery can handle
    # an actual failed load. The next regular cron time is not a hold.
    row['next_run_at'] = _now(3, 30, day=16)
    assert rec._behind([row], _now(7))[0]['ordinals'] == [0]


@pytest.mark.asyncio
async def test_a_catch_up_run_reloads_the_slice_its_occurrence_owed(monkeypatch):
    # 27/10/2026 00:12: catch-ups of the 26/10 ACCS slot cut 27/10's window.
    captured = {}

    class _Svc:
        def __init__(self, **_kw):
            pass

        async def enqueue(self, *_a, **kw):
            captured.update(kw)
            return type("Run", (), {"id": "run-1"})()

        async def aclose(self):
            pass

    class _Db:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_a):
            return False

        async def commit(self):
            pass

    monkeypatch.setattr(rec, "AsyncSessionLocal", _Db)
    monkeypatch.setattr(rec, "PipelineRunService", _Svc)
    candidate = {**_candidate(), "attempt": 1}

    await rec._enqueue(candidate)

    assert captured["scheduled_occurrence"] == candidate["occurrence"]


# ─── A late source is waited for, not retried blindly (01/11/2026) ────────
def _source_gate(monkeypatch, *, claim=True, blocked=frozenset()):
    from unittest.mock import AsyncMock

    monkeypatch.setattr(settings, "BATCH_FRESHNESS_RECONCILE_ENABLED", True)
    monkeypatch.setattr(rec, "_fetch_schedules", AsyncMock(return_value=[]))
    monkeypatch.setattr(rec, "_behind", lambda *_a: [_candidate()])
    monkeypatch.setattr(rec, "_attempts_since", AsyncMock(return_value=0))
    monkeypatch.setattr(rec, "_last_attempt_at", AsyncMock(return_value=None))
    monkeypatch.setattr(rec, "_start_conditions", AsyncMock(return_value=[{"ordinal": 0}]))
    monkeypatch.setattr(rec, "_claim_source_probe", AsyncMock(return_value=claim))
    unready = AsyncMock(return_value=(set(blocked), ["Cờ BI SUBSCRIPTION_LOG"]))
    monkeypatch.setattr(rec, "_unready_ordinals", unready)
    enqueue = AsyncMock(return_value="run-1")
    monkeypatch.setattr(rec, "_enqueue", enqueue)
    return enqueue, unready


@pytest.mark.asyncio
async def test_a_source_still_late_costs_no_attempt(monkeypatch):
    # Three blind catch-ups each waited ten minutes on a flag that was not
    # there, then the chat was told a person had to step in.
    enqueue, _ = _source_gate(monkeypatch, blocked={0, 1})
    summary = await rec._run()
    assert summary["launched"] == 0 and summary["deferred"] == 1
    enqueue.assert_not_awaited()


@pytest.mark.asyncio
async def test_tables_whose_source_arrived_go_at_once(monkeypatch):
    enqueue, _ = _source_gate(monkeypatch, blocked={1})
    summary = await rec._run()
    assert summary["launched"] == 1
    assert enqueue.await_args.args[0]["ordinals"] == [0]
    assert enqueue.await_args.args[0]["attempt"] == 1


@pytest.mark.asyncio
async def test_the_source_is_looked_at_once_per_poll_interval(monkeypatch):
    enqueue, unready = _source_gate(monkeypatch, claim=False)
    summary = await rec._run()
    assert summary["deferred"] == 1
    unready.assert_not_awaited()
    enqueue.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_pipeline_without_start_conditions_is_retried_as_before(monkeypatch):
    from unittest.mock import AsyncMock

    enqueue, unready = _source_gate(monkeypatch)
    monkeypatch.setattr(rec, "_start_conditions", AsyncMock(return_value=[]))
    summary = await rec._run()
    assert summary["launched"] == 1
    unready.assert_not_awaited()
    assert enqueue.await_args.args[0]["ordinals"] == [0, 1]


@pytest.mark.asyncio
async def test_start_conditions_are_rendered_for_the_owed_occurrence(monkeypatch):
    from types import SimpleNamespace

    probed = []

    async def probe(conn, sql):
        probed.append(sql)
        return (1, None) if "20260914" in sql else (None, "chưa có")

    class _Rows:
        def scalars(self):
            return self

        def all(self):
            return [SimpleNamespace(id="c1")]

    class _Db:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_a):
            return False

        async def execute(self, _stmt):
            return _Rows()

    monkeypatch.setattr("app.modules.pipeline.readiness_service._probe_check", probe)
    monkeypatch.setattr(rec, "AsyncSessionLocal", _Db)
    window = "{{ to_yyyymmdd(run_date_offset(days=-7)) }}..{{ to_yyyymmdd(run_date_offset(days=-1)) }}"
    conditions = [
        {"table_id": "t0", "ordinal": 0, "sync_mode": "incremental", "watermark_initial": window,
         "check_name": "Cờ T-1", "connection_id": "c1",
         "check_sql": "SELECT 1 FROM DUAL WHERE {{ slice_to }} = 20260914"},
        {"table_id": "t1", "ordinal": 1, "sync_mode": "incremental", "watermark_initial": window,
         "check_name": "Cờ hôm nay", "connection_id": "c1",
         "check_sql": "SELECT 1 FROM DUAL WHERE {{ to_yyyymmdd(run_date) }} = 1"},
        {"table_id": "t1", "ordinal": 1, "sync_mode": "incremental", "watermark_initial": window,
         "check_name": "Cờ hỏng", "connection_id": "c1", "check_sql": "{{ khong_co }}"},
    ]
    candidate = {**_candidate(), "due_at": _now(8, 0)}  # occurrence 15/09 ⇒ T-1 = 14/09
    blocked, names = await rec._unready_ordinals(candidate, conditions)
    assert blocked == {1}
    assert names == ["Cờ hôm nay", "Cờ hỏng"]
    assert any("20260914 = 20260914" in sql for sql in probed)


# ─── A slice the schedule loads on several evenings (06/11/2026) ─────────
# BI_MONTHLY_INCREMENTAL loads last month at 19:00 on the 9th-15th. Between
# those evenings this sensor asked BI for the flags every 30 minutes; the next
# evening asks anyway, and after the last one the scheduler reports the miss.
MONTHLY = "0 19 9-15 * *"


def _monthly(**kw):
    return _row(cron=MONTHLY, sync_mode="incremental",
                watermark_initial="{{ to_yyyymm(run_date_offset(months=-1)) }}",
                last_success_at=datetime(2026, 8, 12, 19, 30, tzinfo=TZ), **kw)


def test_a_slice_a_later_evening_loads_again_is_left_to_the_schedule():
    assert rec._behind([_monthly()], _now(23, 0, day=10)) == []


def test_the_last_evening_is_retried_when_its_load_started_and_failed():
    row = _monthly(last_attempt_at=_now(19, 5))
    # Inside the scheduler's wait and after it: a load that ran and failed is owed.
    assert [c["tables"] for c in rec._behind([row], _now(23, 0))] == [["A"]]
    assert [c["tables"] for c in rec._behind([row], _now(7, 0, day=16))] == [["A"]]


def test_a_slice_the_scheduler_reported_missed_is_not_chased():
    wait = settings.BATCH_READINESS_SCHEDULE_WAIT_MINUTES
    after_wait = _now(19, 0) + timedelta(minutes=wait + 5)
    row = _monthly(last_attempt_at=datetime(2026, 8, 12, 19, 0, tzinfo=TZ))
    assert rec._behind([row], after_wait) == []
    assert rec._behind([_monthly()], after_wait) == []


def test_a_daily_slice_is_still_caught_up():
    rows = [_row(sync_mode="incremental", last_success_at=_now(4, 8, day=14),
                 watermark_initial="{{ to_yyyymmdd(run_date_offset(days=-1)) }}")]
    assert [c["tables"] for c in rec._behind(rows, _now(7, 0))] == [["A"]]
