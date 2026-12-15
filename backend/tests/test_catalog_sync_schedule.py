"""The source catalog scan follows the cron saved in Settings → Quét nguồn.

29/09/2026: on one stack every tick failed with "Future attached to a
different loop" (two asyncio.run calls sharing the app engine's pool), and on
another the schedule sat STOPPED although the settings flag said "on".

05/12/2026: the cron saved in the UI was never read — Dagster ran the env
`CATALOG_SCHEDULE_CRON` fixed at daemon start, while the UI showed a
hard-coded default. The schedule now polls every 5 minutes and evaluates the
stored cron (falling back to the env value) on each tick.
"""
import asyncio
from datetime import datetime
from zoneinfo import ZoneInfo

import pytest
import pytest_asyncio
from dagster import DefaultScheduleStatus, build_schedule_context
from sqlalchemy import text

from app.core.config import settings
from app.core.exceptions import ValidationException
from app.core.security import encrypt_password
from app.models.connection import Connection
from app.modules.settings.service import SettingsService
from orchestration.schedules import catalog
from orchestration.schedules.catalog import catalog_sync_schedule


@pytest_asyncio.fixture(autouse=True)
async def _no_saved_schedule(engine):
    """db_session cleanup truncates users only; a saved section would leak."""
    async def clear():
        async with engine.begin() as conn:
            await conn.execute(text("DELETE FROM system_settings WHERE section = 'catalog_scheduling'"))

    await clear()
    yield
    await clear()


def _tick_at(hour: int, minute: int):
    when = datetime(2026, 12, 5, hour, minute, tzinfo=ZoneInfo(settings.APP_TIMEZONE))
    return build_schedule_context(scheduled_execution_time=when)


async def _add_sources(db_session, admin_user):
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
    return conn, heavy


@pytest.mark.asyncio
async def test_consecutive_ticks_in_one_process_both_emit_crawls(db_session, admin_user, monkeypatch):
    conn, heavy = await _add_sources(db_session, admin_user)
    monkeypatch.setattr(settings, "CATALOG_SCHEDULE_ENABLED", True)
    monkeypatch.setattr(settings, "CATALOG_SCHEDULE_CRON", "*/5 * * * *")

    for minute in (0, 5):
        requests = await asyncio.to_thread(catalog_sync_schedule, _tick_at(2, minute))
        ids = {r.tags["connection_id"] for r in requests}
        assert str(conn.id) in ids
        assert str(heavy.id) not in ids  # left to the heavy-source schedule


@pytest.mark.asyncio
async def test_scan_skips_sources_the_crawler_cannot_read(db_session, admin_user, monkeypatch):
    """15/12/2026: a snapshot_folder source failed its catalog run every
    night ("catalog_crawler chưa support db_type=snapshot_folder")."""
    conn, _ = await _add_sources(db_session, admin_user)
    ct, iv = encrypt_password("pwd")
    folder = Connection(
        name="sched_folder", slug="sched_folder", db_type="snapshot_folder", host="sftp",
        port=22, database_name="", username="u", encrypted_password=ct, password_iv=iv,
        roles=["source"], created_by=admin_user.id, last_test_status="untested",
        extra={"kind": "snapshot_folder"},
    )
    db_session.add(folder)
    await db_session.commit()
    monkeypatch.setattr(settings, "CATALOG_SCHEDULE_ENABLED", True)
    monkeypatch.setattr(settings, "CATALOG_SCHEDULE_CRON", "0 2 * * *")

    requests = await asyncio.to_thread(catalog_sync_schedule, _tick_at(2, 0))
    ids = {r.tags["connection_id"] for r in requests}
    assert str(conn.id) in ids
    assert str(folder.id) not in ids


@pytest.mark.asyncio
async def test_disabled_flag_skips_the_tick(monkeypatch):
    monkeypatch.setattr(settings, "CATALOG_SCHEDULE_ENABLED", False)
    monkeypatch.setattr(settings, "CATALOG_SCHEDULE_CRON", "*/5 * * * *")
    assert await asyncio.to_thread(catalog_sync_schedule, _tick_at(2, 0)) == []


@pytest.mark.asyncio
async def test_tick_between_fire_times_emits_nothing(db_session, admin_user, monkeypatch):
    await _add_sources(db_session, admin_user)
    monkeypatch.setattr(settings, "CATALOG_SCHEDULE_ENABLED", True)
    monkeypatch.setattr(settings, "CATALOG_SCHEDULE_CRON", "0 2 * * *")
    assert await asyncio.to_thread(catalog_sync_schedule, _tick_at(3, 0)) == []
    assert await asyncio.to_thread(catalog_sync_schedule, _tick_at(2, 0)) != []


@pytest.mark.asyncio
async def test_cron_saved_in_settings_overrides_env_without_restart(db_session, admin_user, monkeypatch):
    await _add_sources(db_session, admin_user)
    monkeypatch.setattr(settings, "CATALOG_SCHEDULE_ENABLED", False)
    monkeypatch.setattr(settings, "CATALOG_SCHEDULE_CRON", "0 1 * * *")

    svc = SettingsService(db_session)
    await svc.upsert_section("catalog_scheduling", {"enabled": True, "cron": "30 14 * * *"})
    await svc.commit()

    assert await asyncio.to_thread(catalog_sync_schedule, _tick_at(1, 0)) == []
    assert await asyncio.to_thread(catalog_sync_schedule, _tick_at(14, 30)) != []


def test_due_fire_time_window_is_half_open():
    tz = ZoneInfo(settings.APP_TIMEZONE)
    # Fires exactly on the tick → due on this tick, not the next one.
    assert catalog._due_fire_time("0 2 * * *", datetime(2026, 12, 5, 2, 0, tzinfo=tz)) is not None
    assert catalog._due_fire_time("0 2 * * *", datetime(2026, 12, 5, 2, 5, tzinfo=tz)) is None
    # Off-grid minute → picked up by the next tick.
    assert catalog._due_fire_time("3 2 * * *", datetime(2026, 12, 5, 2, 5, tzinfo=tz)) is not None


@pytest.mark.asyncio
async def test_settings_api_returns_effective_defaults_and_rejects_bad_cron(db_session, monkeypatch):
    monkeypatch.setattr(settings, "CATALOG_SCHEDULE_ENABLED", True)
    monkeypatch.setattr(settings, "CATALOG_SCHEDULE_CRON", "0 1 * * *")
    svc = SettingsService(db_session)

    out = await svc.get_section("catalog_scheduling")
    assert out.items == {"enabled": True, "cron": "0 1 * * *"}

    with pytest.raises(ValidationException):
        await svc.upsert_section("catalog_scheduling", {"cron": "every day"})
    with pytest.raises(ValidationException):
        await svc.upsert_section("catalog_scheduling", {"cron": "0 2 * * * *"})


def test_schedule_runs_unless_the_settings_flag_turns_it_off():
    assert catalog_sync_schedule.default_status == DefaultScheduleStatus.RUNNING
    assert catalog_sync_schedule.cron_schedule == catalog.TICK_CRON
