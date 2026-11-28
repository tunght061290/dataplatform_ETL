"""The 6-hourly catalog crawl schedule must emit runs on every tick.

29/09/2026: on the SS stack every tick failed with "Future attached to a
different loop" (two asyncio.run calls sharing the app engine's pool), and on
the lake the schedule sat STOPPED although the settings flag said "on". Only
the 20:00 heavy-source schedule was crawling anything.
"""
import asyncio

import pytest
from dagster import DefaultScheduleStatus, build_schedule_context

from app.core.config import settings
from app.core.security import encrypt_password
from app.models.connection import Connection
from orchestration.schedules.catalog import catalog_sync_schedule


@pytest.mark.asyncio
async def test_consecutive_ticks_in_one_process_both_emit_crawls(db_session, admin_user, monkeypatch):
    ct, iv = encrypt_password("pwd")
    conn = Connection(
        name="sched_src", slug="sched_src", db_type="postgresql", host="src", port=5432,
        database_name="sales", username="u", encrypted_password=ct, password_iv=iv,
        roles=["source"], created_by=admin_user.id, last_test_status="untested",
    )
    heavy = Connection(
        name="sched_heavy", slug="sched_heavy", db_type="oracle", host="src", port=1521,
        database_name="ORCL", username="u", encrypted_password=ct, password_iv=iv,
        roles=["source"], created_by=admin_user.id, last_test_status="untested",
        crawl_filter={"auto_crawl_disabled": True},
    )
    db_session.add_all([conn, heavy])
    await db_session.commit()
    monkeypatch.setattr(settings, "CATALOG_SCHEDULE_ENABLED", True)

    for _ in range(2):
        requests = await asyncio.to_thread(catalog_sync_schedule, build_schedule_context())
        ids = {r.tags["connection_id"] for r in requests}
        assert str(conn.id) in ids
        assert str(heavy.id) not in ids  # left to the 20:00 schedule


@pytest.mark.asyncio
async def test_disabled_flag_skips_the_tick(monkeypatch):
    monkeypatch.setattr(settings, "CATALOG_SCHEDULE_ENABLED", False)
    assert await asyncio.to_thread(catalog_sync_schedule, build_schedule_context()) == []


def test_schedule_runs_unless_the_settings_flag_turns_it_off():
    assert catalog_sync_schedule.default_status == DefaultScheduleStatus.RUNNING
