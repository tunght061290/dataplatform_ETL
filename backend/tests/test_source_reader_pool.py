"""Pipelines of one source share its reader budget (20/10/2026).

Until then a source ran one pipeline at a time, however few readers each
used; Airflow/Dagster pools, AWS DMS and Fivetran bound a shared source by a
budget instead.
"""
from __future__ import annotations

import json

from app.services.source_reader_pool import ReaderNeed, allocate, run_reader_need


def _job(*readers: int, enumerator: bool = False) -> str:
    return json.dumps({"source": [
        {"plugin_name": "Jdbc", "parallelism": r,
         **({"partition_column": "ID"} if enumerator else {})}
        for r in readers
    ]})


def test_a_run_needs_the_readers_of_its_largest_job():
    assert run_reader_need([_job(4)], independent=False) == ReaderNeed(4, 4)
    # Waves run one after another: the largest at once.
    assert run_reader_need([_job(2), _job(4), _job(1)], independent=False) == ReaderNeed(4, 4)
    # A split read that finds its own bounds opens one session more.
    assert run_reader_need([_job(4, enumerator=True)], independent=False) == ReaderNeed(5, 5)


def test_table_jobs_would_use_every_table_at_once():
    assert run_reader_need([_job(2), _job(4), _job(1)], independent=True) == ReaderNeed(4, 7)


def test_a_single_job_fits_or_waits():
    assert allocate(budget=10, used=4, need=ReaderNeed(4, 4), independent=False) == 4
    assert allocate(budget=10, used=7, need=ReaderNeed(4, 4), independent=False) is None


def test_a_run_bigger_than_the_budget_runs_alone():
    assert allocate(budget=4, used=0, need=ReaderNeed(6, 6), independent=False) == 4
    assert allocate(budget=4, used=1, need=ReaderNeed(6, 6), independent=False) is None


def test_table_jobs_take_what_is_free_up_to_half_the_budget():
    # Free source: half the budget, so a second pipeline still has room.
    assert allocate(budget=10, used=0, need=ReaderNeed(4, 20), independent=True) == 5
    # Less free than half: what is free, if its largest table fits.
    assert allocate(budget=10, used=7, need=ReaderNeed(2, 20), independent=True) == 3
    assert allocate(budget=10, used=7, need=ReaderNeed(4, 20), independent=True) is None
    # Never more than the tables would use.
    assert allocate(budget=10, used=0, need=ReaderNeed(1, 3), independent=True) == 3
    # A largest table above half the budget still gets its readers.
    assert allocate(budget=10, used=0, need=ReaderNeed(8, 12), independent=True) == 8


def test_the_tts_cap_is_shared_not_exceeded():
    # TTS cũ: SESSIONS_PER_USER 5 → budget 4.
    assert allocate(budget=4, used=2, need=ReaderNeed(2, 2), independent=False) == 2
    assert allocate(budget=4, used=3, need=ReaderNeed(2, 2), independent=False) is None
