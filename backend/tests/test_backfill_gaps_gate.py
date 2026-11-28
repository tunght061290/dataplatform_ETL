"""Reload campaigns: when a part may start, and which slices are missing."""
from datetime import datetime, timedelta, timezone
from uuid import uuid4
from zoneinfo import ZoneInfo

import pytest
from sqlalchemy import select

from app.models.connection import Connection
from app.models.pipeline import Pipeline
from app.models.pipeline_operations import BatchBackfill
from app.models.pipeline_run import PipelineRun
from app.models.pipeline_table import PipelineTable, PipelineTableRun
from app.services.backfill_gate import wait_reason

VN = ZoneInfo("Asia/Ho_Chi_Minh")
NOON = datetime(2026, 10, 1, 12, 0, tzinfo=VN)
OPEN = {"quiet_from": None, "quiet_to": None, "yield_minutes": 60}
T2 = "{{ to_yyyymmdd(run_date_offset(days=-2)) }}"
TWO_DAY_WINDOW = "{{ run_date_offset(days=-1) }}..{{ run_date }}"


async def connection(db):
    conn = Connection(
        name=f"gate-{uuid4()}", slug=f"g{uuid4().hex[:10]}", db_type="postgresql",
        host="unreachable-test-source", port=5432, database_name="source",
        username="test", roles=["source"],
    )
    db.add(conn)
    await db.flush()
    return conn


async def pipeline(db, user, conn, **extra):
    pipe = Pipeline(
        name=f"gate-{uuid4()}", source_connection_id=conn.id, source_schema="BI",
        source_table="A", sink_database="batch_test", sink_schema="batch_test",
        sink_table="A", sync_mode="incremental", status="active", created_by=user.id,
        **extra,
    )
    db.add(pipe)
    await db.flush()
    return pipe


async def campaign(db, pipe, *, policy=OPEN, created_at=None, status="running"):
    row = BatchBackfill(
        pipeline_id=pipe.id, name=f"c-{uuid4().hex[:6]}", pipeline_version=pipe.version,
        plan=[{"table_id": str(uuid4()), "source_table": "A", "sink_table": "A",
               "backfill_from": "20260927", "backfill_to": "20260927"}],
        policy=policy, status=status,
    )
    if created_at:
        row.created_at = created_at
    db.add(row)
    await db.flush()
    return row


@pytest.mark.asyncio
async def test_a_part_starts_only_when_nothing_on_its_source_claims_the_time(
    db_session, admin_user
):
    conn, other_conn = await connection(db_session), await connection(db_session)
    pipe = await pipeline(db_session, admin_user, conn)
    # Pinned to the test's clock: the "younger" and "older" siblings below are
    # placed around NOON, so a campaign stamped with the real now() made the
    # test fail on any day after 02/10/2026.
    mine = await campaign(db_session, pipe, created_at=NOON)
    assert await wait_reason(db_session, mine, pipe, NOON) is None

    # 1. Quiet window, in the deployment's timezone.
    mine.policy = {"quiet_from": "00:00", "quiet_to": "07:30", "yield_minutes": 60}
    assert "Ngoài giờ" in await wait_reason(db_session, mine, pipe, NOON.replace(hour=3))
    mine.policy = OPEN

    # 2. One queue per connection: an older running campaign goes first;
    # one on another connection, a paused one or a younger one does not count.
    sibling = await pipeline(db_session, admin_user, conn)
    elsewhere = await pipeline(db_session, admin_user, other_conn)
    await campaign(db_session, elsewhere, created_at=NOON - timedelta(days=1))
    await campaign(db_session, sibling, created_at=NOON - timedelta(days=1), status="paused")
    await campaign(db_session, sibling, created_at=NOON + timedelta(days=1))
    assert await wait_reason(db_session, mine, pipe, NOON) is None
    older = await campaign(db_session, sibling, created_at=mine.created_at - timedelta(hours=1))
    assert "Xếp hàng sau đợt" in await wait_reason(db_session, mine, pipe, NOON)
    older.status = "completed"

    # 3. A schedule on the connection due within the yield, or held past it.
    sibling.schedule_type, sibling.cron_expression = "cron", "30 3 * * *"
    sibling.next_run_at = NOON + timedelta(minutes=30)
    assert "Nhường lịch" in await wait_reason(db_session, mine, pipe, NOON)
    sibling.next_run_at = NOON - timedelta(minutes=10)
    assert "chờ điều kiện nguồn" in await wait_reason(db_session, mine, pipe, NOON)
    sibling.next_run_at = NOON + timedelta(minutes=90)
    assert await wait_reason(db_session, mine, pipe, NOON) is None

    # 4. Any run on the source connection, from any pipeline.
    db_session.add(PipelineRun(pipeline_id=sibling.id, run_number=1, status="running"))
    await db_session.flush()
    assert "Nguồn đang được" in await wait_reason(db_session, mine, pipe, NOON)


@pytest.mark.asyncio
async def test_the_sensor_holds_a_part_back_and_says_why(db_session, admin_user):
    from orchestration.sensors.batch_backfill import advance_campaign

    conn = await connection(db_session)
    pipe = await pipeline(db_session, admin_user, conn)
    sibling = await pipeline(db_session, admin_user, conn)
    busy = PipelineRun(pipeline_id=sibling.id, run_number=1, status="running")
    db_session.add(busy)
    mine = await campaign(db_session, pipe)
    await db_session.commit()

    assert await advance_campaign(db_session, mine.id) is None
    await db_session.commit()
    assert "Nguồn đang được" in mine.wait_reason and mine.waiting_since is not None
    assert mine.run_ids == []
    since = mine.waiting_since

    assert await advance_campaign(db_session, mine.id) is None
    assert mine.waiting_since == since

    busy.status = "success"
    await db_session.commit()
    run = await advance_campaign(db_session, mine.id)
    await db_session.commit()
    assert run is not None and run.status == "queued"
    assert mine.wait_reason is None and mine.waiting_since is None


async def _sliced_pipeline(db, user):
    conn = await connection(db)
    pipe = await pipeline(
        db, user, conn, schedule_type="cron", cron_expression="30 3 * * *",
    )
    pipe.created_at = datetime(2026, 9, 27, 9, 0, tzinfo=VN)
    daily = PipelineTable(
        pipeline_id=pipe.id, source_schema="BI", source_table="DAILY", sink_table="DAILY",
        ordinal=0, sync_mode="incremental", watermark_column="DAY_KEY",
        watermark_initial=T2, watermark_value_kind="yyyymmdd",
    )
    window = PipelineTable(
        pipeline_id=pipe.id, source_schema="BI", source_table="WIN", sink_table="WIN",
        ordinal=1, sync_mode="incremental", watermark_column="NGAY",
        watermark_initial=TWO_DAY_WINDOW, watermark_value_kind="iso_date",
    )
    cursor = PipelineTable(
        pipeline_id=pipe.id, source_schema="BI", source_table="CUR", sink_table="CUR",
        ordinal=2, sync_mode="incremental", watermark_column="UPDATED_AT",
        watermark_initial="2026-01-01 00:00:00", watermark_value_kind="iso_datetime",
    )
    for table in (daily, window, cursor):
        table.created_at = pipe.created_at  # created with the pipeline
    db.add_all([daily, window, cursor])
    await db.flush()

    async def attempt(number, created, status, windows, rows):
        run = PipelineRun(
            pipeline_id=pipe.id, run_number=number, status=status, triggered_by="schedule",
            created_at=created,
            run_metadata={"ingest_windows": {
                sink: {"mode": "incremental", "lo": lo, "hi": hi, "lower_inclusive": True}
                for sink, (lo, hi) in windows.items()
            }},
        )
        db.add(run)
        await db.flush()
        for sink, _ in windows.items():
            table = daily if sink == "DAILY" else window
            db.add(PipelineTableRun(
                run_id=run.id, pipeline_table_id=table.id, ordinal=table.ordinal,
                source_schema="BI", source_table=table.source_table, sink_table=sink,
                status=status, rows_written=rows,
            ))
        await db.flush()

    # 28/09 loaded 20260926 but read nothing; 29/09 failed on 20260927;
    # 30/09 03:31 is the last scheduled run that finished.
    await attempt(1, datetime(2026, 9, 28, 3, 31, tzinfo=VN), "success",
                  {"DAILY": ("20260926", "20260926")}, 0)
    await attempt(2, datetime(2026, 9, 29, 3, 31, tzinfo=VN), "failed",
                  {"DAILY": ("20260927", "20260927")}, 0)
    await attempt(3, datetime(2026, 9, 30, 3, 31, tzinfo=VN), "success",
                  {"DAILY": ("20260928", "20260928")}, 500)
    await db.commit()
    return pipe, [daily, window, cursor]


@pytest.mark.asyncio
async def test_gaps_tell_missing_from_pending_and_scheduled(db_session, admin_user, monkeypatch):
    from app.services import backfill_gaps

    pipe, tables = await _sliced_pipeline(db_session, admin_user)
    held = {"DAILY": {"20260925", "20260928"}, "WIN": {"2026-09-27"}}
    asked = {}

    async def target(_ns, sink, _col, _kind, lo, hi):
        asked[sink] = (lo, hi)
        return held[sink], "read"

    monkeypatch.setattr(backfill_gaps, "query_watermark_values", target)
    now = datetime(2026, 10, 1, 10, 0, tzinfo=VN)
    since, until = backfill_gaps.default_window(pipe, now)
    report = await backfill_gaps.pipeline_gaps(db_session, pipe, tables, since, until, now)

    daily, window, cursor = report["tables"]
    assert asked["DAILY"] == ("20260925", "20260929")
    assert (daily["expected"], daily["present"]) == (5, 2)
    missing = {m["value"]: m for m in daily["missing"]}
    assert set(missing) == {"20260926", "20260927"}
    assert missing["20260926"]["source_empty"] is True
    assert missing["20260927"]["last_attempt"]["status"] == "failed"
    assert missing["20260927"]["source_empty"] is False
    # Fired at 03:30 today; no scheduled run has finished since.
    assert [p["value"] for p in daily["pending"]] == ["20260929"]

    assert [s["value"] for s in window["scheduled"]] == ["2026-10-01"]
    assert [p["value"] for p in window["pending"]] == ["2026-09-30"]
    assert [m["value"] for m in window["missing"]] == ["2026-09-26", "2026-09-28", "2026-09-29"]

    assert cursor["supported"] is False and cursor["reason"] == "cursor"


@pytest.mark.asyncio
async def test_an_unreadable_target_is_reported_not_guessed(db_session, admin_user, monkeypatch):
    from app.services import backfill_gaps

    pipe, tables = await _sliced_pipeline(db_session, admin_user)

    async def down(*_args):
        return None, "unknown"

    monkeypatch.setattr(backfill_gaps, "query_watermark_values", down)
    now = datetime(2026, 10, 1, 10, 0, tzinfo=VN)
    report = await backfill_gaps.pipeline_gaps(
        db_session, pipe, tables[:1], now.date() - timedelta(days=3), now.date(), now
    )
    assert report["tables"][0]["error"] and report["tables"][0]["missing"] == []
    with pytest.raises(ValueError):
        await backfill_gaps.pipeline_gaps(db_session, pipe, tables, now.date(), now.date() - timedelta(days=1), now)


async def _login(client):
    response = await client.post(
        "/api/v1/auth/login", json={"username": "admin", "password": "Admin@123456"}
    )
    return {"Authorization": f"Bearer {response.json()['access_token']}"}


@pytest.mark.asyncio
async def test_reload_api_gaps_plans_and_policy(client, db_session, admin_user, monkeypatch):
    from app.services import backfill_gaps

    async def target(_ns, sink, *_args):
        return {"20260925", "20260928"} if sink == "DAILY" else set(), "read"

    monkeypatch.setattr(backfill_gaps, "query_watermark_values", target)
    pipe, tables = await _sliced_pipeline(db_session, admin_user)
    for run in (await db_session.execute(
        select(PipelineRun).where(PipelineRun.pipeline_id == pipe.id)
    )).scalars():
        run.started_at = run.finished_at = run.created_at
    await db_session.commit()
    headers = await _login(client)
    base = f"/api/v1/pipelines/{pipe.id}"

    gaps = await client.get(
        base + "/backfills/gaps", headers=headers,
        params={"since": "2026-09-27", "until": "2026-09-30"},
    )
    assert gaps.status_code == 200, gaps.text
    daily = gaps.json()["tables"][0]
    assert daily["sink_table"] == "DAILY" and daily["grain"] == "day"
    bad = await client.get(
        base + "/backfills/gaps", headers=headers,
        params={"since": "2026-09-30", "until": "2026-09-27"},
    )
    assert bad.status_code in (400, 422)

    payload = {
        "name": "lát thiếu", "expected_version": pipe.version,
        "tables": [{"table_id": str(tables[0].id), "values": ["20260927", "20260926"]}],
        "policy": {"quiet_from": "22:00", "quiet_to": "06:00", "yield_minutes": 30},
    }
    preview = await client.post(base + "/backfills/preview", headers=headers, json=payload)
    assert preview.status_code == 200, preview.text
    assert [p["backfill_from"] for p in preview.json()["partitions"]] == ["20260926", "20260927"]

    by_slice = {
        "name": "theo lát", "expected_version": pipe.version,
        "tables": [{"table_id": str(tables[0].id), "backfill_from": "20260901",
                    "backfill_to": "20260903", "partition_by": "slice"}],
    }
    split = await client.post(base + "/backfills/preview", headers=headers, json=by_slice)
    assert split.status_code == 200 and split.json()["total"] == 3, split.text
    assert split.json()["policy"]["quiet_from"] == "00:00"

    half = {**payload, "policy": {"quiet_from": "22:00", "yield_minutes": 30}}
    refused = await client.post(base + "/backfills/preview", headers=headers, json=half)
    assert refused.status_code == 422

    created = await client.post(base + "/backfills", headers=headers, json=payload)
    assert created.status_code == 201, created.text
    body = created.json()
    assert body["policy"] == {"quiet_from": "22:00", "quiet_to": "06:00", "yield_minutes": 30}
    assert body["total"] == 2 and body["wait_reason"] is None

    operations = await client.get(base + "/operations", headers=headers)
    assert operations.status_code == 200
    assert operations.json()["backfill_defaults"]["quiet_to"] == "07:30"
    assert operations.json()["campaigns"][0]["policy"]["quiet_from"] == "22:00"


# ─── 13/10 audit F08: owed by the schedule of the time, from when the table joined ──


async def _finished_schedule(db, pipe, at):
    db.add(PipelineRun(pipeline_id=pipe.id, run_number=99, status="success",
                       triggered_by="schedule", created_at=at))
    await db.flush()


async def _revision(db, pipe, version, at, cron, tables):
    from app.models.pipeline_operations import PipelineRevision

    db.add(PipelineRevision(
        pipeline_id=pipe.id, version=version, created_at=at,
        config={
            "schedule_type": "cron", "cron_expression": cron, "sync_mode": "incremental",
            "tables": [{
                "source_schema": t.source_schema, "source_table": t.source_table,
                "sink_table": t.sink_table, "sync_mode": "incremental",
                "watermark_column": t.watermark_column, "watermark_initial": t.watermark_initial,
                "watermark_value_kind": t.watermark_value_kind,
            } for t in tables],
        },
    ))
    await db.flush()


@pytest.mark.asyncio
async def test_slices_a_former_schedule_never_owed_are_not_missing(db_session, admin_user, monkeypatch):
    """Monthly on the 2nd and 4th until 13/10, daily since: the days before
    13/10 owed nothing but those two fires."""
    from app.services import backfill_gaps

    conn = await connection(db_session)
    pipe = await pipeline(db_session, admin_user, conn, schedule_type="cron",
                          cron_expression="0 2 * * *", version=2)
    pipe.created_at = datetime(2026, 9, 25, 9, 0, tzinfo=VN)
    table = PipelineTable(
        pipeline_id=pipe.id, source_schema="BI", source_table="D", sink_table="D", ordinal=0,
        sync_mode="incremental", watermark_column="DAY_KEY", watermark_initial=T2,
        watermark_value_kind="yyyymmdd", created_at=pipe.created_at,
    )
    db_session.add(table)
    await db_session.flush()
    await _revision(db_session, pipe, 1, pipe.created_at, "0 2 2,4 * *", [table])
    await _revision(db_session, pipe, 2, datetime(2026, 10, 13, 8, 0, tzinfo=VN), "0 2 * * *", [table])
    await _finished_schedule(db_session, pipe, datetime(2026, 10, 16, 2, 0, tzinfo=VN))
    await db_session.commit()

    async def target(_ns, _sink, _col, _kind, lo, hi):
        return set(), "read"

    monkeypatch.setattr(backfill_gaps, "query_watermark_values", target)
    now = datetime(2026, 10, 16, 10, 0, tzinfo=VN)
    report = await backfill_gaps.pipeline_gaps(
        db_session, pipe, [table], datetime(2026, 10, 1).date(), now.date(), now,
    )

    owed = {m["value"] for m in report["tables"][0]["missing"]}
    # 02/10 and 04/10 under the old cron (T-2), then 14–16/10 daily.
    assert owed == {"20260930", "20261002", "20261012", "20261013", "20261014"}
    assert report["tables"][0]["unknown"] == []


@pytest.mark.asyncio
async def test_a_table_owes_nothing_from_before_it_joined(db_session, admin_user, monkeypatch):
    from app.services import backfill_gaps

    conn = await connection(db_session)
    pipe = await pipeline(db_session, admin_user, conn, schedule_type="cron",
                          cron_expression="0 2 * * *")
    pipe.created_at = datetime(2026, 9, 25, 9, 0, tzinfo=VN)
    table = PipelineTable(
        pipeline_id=pipe.id, source_schema="BI", source_table="LATE", sink_table="LATE",
        ordinal=0, sync_mode="incremental", watermark_column="DAY_KEY", watermark_initial=T2,
        watermark_value_kind="yyyymmdd", created_at=datetime(2026, 10, 12, 9, 0, tzinfo=VN),
    )
    db_session.add(table)
    await _finished_schedule(db_session, pipe, datetime(2026, 10, 14, 2, 0, tzinfo=VN))
    await db_session.commit()

    async def target(_ns, _sink, _col, _kind, lo, hi):
        return set(), "read"

    monkeypatch.setattr(backfill_gaps, "query_watermark_values", target)
    now = datetime(2026, 10, 14, 10, 0, tzinfo=VN)
    report = await backfill_gaps.pipeline_gaps(
        db_session, pipe, [table], datetime(2026, 10, 1).date(), now.date(), now,
    )

    # Joined at 09:00 on 12/10: owed from that day's 02:00 fire on.
    assert {m["value"] for m in report["tables"][0]["missing"]} == {"20261010", "20261011", "20261012"}


@pytest.mark.asyncio
async def test_unrecorded_history_is_reported_unknown_not_missing(db_session, admin_user, monkeypatch):
    """Edited before revisions were kept: the old schedule cannot be told."""
    from app.services import backfill_gaps

    conn = await connection(db_session)
    pipe = await pipeline(db_session, admin_user, conn, schedule_type="cron",
                          cron_expression="0 2 * * *", version=4)
    pipe.created_at = datetime(2026, 9, 1, 9, 0, tzinfo=VN)
    table = PipelineTable(
        pipeline_id=pipe.id, source_schema="BI", source_table="OLD", sink_table="OLD",
        ordinal=0, sync_mode="incremental", watermark_column="DAY_KEY", watermark_initial=T2,
        watermark_value_kind="yyyymmdd", created_at=pipe.created_at,
    )
    db_session.add(table)
    await db_session.flush()
    await _revision(db_session, pipe, 4, datetime(2026, 10, 10, 9, 0, tzinfo=VN), "0 2 * * *", [table])
    await _finished_schedule(db_session, pipe, datetime(2026, 10, 13, 2, 0, tzinfo=VN))
    await db_session.commit()

    async def target(_ns, _sink, _col, _kind, lo, hi):
        return set(), "read"

    monkeypatch.setattr(backfill_gaps, "query_watermark_values", target)
    now = datetime(2026, 10, 13, 10, 0, tzinfo=VN)
    report = await backfill_gaps.pipeline_gaps(
        db_session, pipe, [table], datetime(2026, 10, 5).date(), now.date(), now,
    )
    row = report["tables"][0]

    assert {m["value"] for m in row["missing"]} == {"20261009", "20261010", "20261011"}
    # Fires of 05–10/10 02:00, before the configuration known from 09:00 on 10/10.
    assert {u["value"] for u in row["unknown"]} == {
        "20261003", "20261004", "20261005", "20261006", "20261007", "20261008",
    }
    assert row["history_from"].astimezone(VN) == datetime(2026, 10, 10, 9, 0, tzinfo=VN)
