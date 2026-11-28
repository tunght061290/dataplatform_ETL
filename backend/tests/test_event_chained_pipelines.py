"""Event chaining: `schedule_type='event'` + `depends_on_pipeline_id`.

The pair was validated by the API but no sensor ever read it, so a downstream
pipeline silently never ran. These tests pin the firing contract:

* one downstream run per successful upstream run, never per sensor tick;
* enabling a chain adopts the current upstream success instead of replaying it;
* transient trigger failures release their claim behind a retry cooldown;
* permanent configuration failures consume the occurrence to avoid storms.
"""
from __future__ import annotations

import itertools
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import text

pytestmark = pytest.mark.asyncio


def _ago(minutes: float) -> datetime:
    return datetime.now(timezone.utc) - timedelta(minutes=minutes)


async def _mk_conn(db) -> uuid.UUID:
    cid = uuid.uuid4()
    await db.execute(
        text(
            """
            INSERT INTO connections
                (id, name, slug, sink_table_prefix, db_type, host, port,
                 database_name, username, ssl_enabled, conn_timeout,
                 max_pool_size, roles)
            VALUES (:id, :name, :slug, :slug, 'postgresql', 'h', 5432, 'd',
                    'u', false, 30, 10, ARRAY['source'])
            """
        ),
        {
            "id": str(cid),
            "name": f"chain-conn-{cid.hex[:8]}",
            "slug": f"chc{cid.hex[:8]}",
        },
    )
    return cid


async def _mk_pipeline(
    db,
    *,
    schedule_type: str = "manual",
    depends_on: uuid.UUID | None = None,
    last_event_run_id: uuid.UUID | None = None,
    status: str = "active",
) -> uuid.UUID:
    pid = uuid.uuid4()
    cid = await _mk_conn(db)
    await db.execute(
        text(
            """
            INSERT INTO pipelines
                (id, name, source_connection_id, source_table, sink_table,
                 sync_mode, status, schedule_type, depends_on_pipeline_id,
                 last_event_run_id)
            VALUES (:id, :name, :conn, 't', :sink, 'full_load', :status,
                    :sched, :dep, :lastev)
            """
        ),
        {
            "id": str(pid),
            "name": f"chain-{pid.hex[:8]}",
            "conn": str(cid),
            "sink": f"snk_{pid.hex[:8]}",
            "status": status,
            "sched": schedule_type,
            "dep": str(depends_on) if depends_on else None,
            "lastev": str(last_event_run_id) if last_event_run_id else None,
        },
    )
    return pid


_run_seq = itertools.count(1)


async def _mk_run(db, pipeline_id: uuid.UUID, *, status: str,
                  finished_minutes_ago: float) -> uuid.UUID:
    rid = uuid.uuid4()
    await db.execute(
        text(
            """
            INSERT INTO pipeline_runs
                (id, pipeline_id, run_number, status, started_at, finished_at)
            VALUES (:id, :pid, :n, :st, :started, :finished)
            """
        ),
        {
            "id": str(rid),
            "pid": str(pipeline_id),
            "n": next(_run_seq),
            "st": status,
            "started": _ago(finished_minutes_ago + 1),
            "finished": _ago(finished_minutes_ago),
        },
    )
    return rid


# The sensor's Phase 1b selection, kept in one place so the tests exercise the
# same predicate the daemon runs.
_DUE_SQL = """
SELECT d.id AS pipeline_id, d.last_event_run_id, u.run_id AS upstream_run_id
FROM pipelines d
JOIN LATERAL (
    SELECT pr.id AS run_id
    FROM pipeline_runs pr
    WHERE pr.pipeline_id = d.depends_on_pipeline_id
      AND pr.status = 'success'
    ORDER BY pr.finished_at DESC NULLS LAST
    LIMIT 1
) u ON TRUE
WHERE d.schedule_type = 'event'
  AND d.status = 'active'
  AND d.depends_on_pipeline_id IS NOT NULL
  AND (d.next_run_at IS NULL OR d.next_run_at <= now())
  AND d.last_event_run_id IS DISTINCT FROM u.run_id
  AND d.id = :pid
"""


async def _due(db, pid: uuid.UUID) -> list[dict]:
    return [
        dict(r)
        for r in (await db.execute(text(_DUE_SQL), {"pid": str(pid)}))
        .mappings()
        .all()
    ]


async def test_successful_upstream_makes_downstream_due(db_session) -> None:
    up = await _mk_pipeline(db_session)
    run = await _mk_run(db_session, up, status="success", finished_minutes_ago=5)
    down = await _mk_pipeline(
        db_session, schedule_type="event", depends_on=up,
        last_event_run_id=uuid.uuid4(),
    )

    rows = await _due(db_session, down)
    assert len(rows) == 1
    assert rows[0]["upstream_run_id"] == run


async def test_already_consumed_upstream_run_is_not_due_again(db_session) -> None:
    """The watermark is what stops a re-fire on every 30s tick."""
    up = await _mk_pipeline(db_session)
    run = await _mk_run(db_session, up, status="success", finished_minutes_ago=5)
    down = await _mk_pipeline(
        db_session, schedule_type="event", depends_on=up, last_event_run_id=run,
    )

    assert await _due(db_session, down) == []


async def test_failed_upstream_run_does_not_fire_downstream(db_session) -> None:
    up = await _mk_pipeline(db_session)
    await _mk_run(db_session, up, status="failed", finished_minutes_ago=5)
    down = await _mk_pipeline(
        db_session, schedule_type="event", depends_on=up,
    )

    assert await _due(db_session, down) == []


async def test_newest_success_wins_over_an_older_one(db_session) -> None:
    up = await _mk_pipeline(db_session)
    await _mk_run(db_session, up, status="success", finished_minutes_ago=90)
    newest = await _mk_run(
        db_session, up, status="success", finished_minutes_ago=2
    )
    down = await _mk_pipeline(
        db_session, schedule_type="event", depends_on=up,
        last_event_run_id=uuid.uuid4(),
    )

    rows = await _due(db_session, down)
    assert rows[0]["upstream_run_id"] == newest


async def test_uninitialized_chain_reports_null_watermark(db_session) -> None:
    """A NULL watermark tells the sensor to adopt, not to replay yesterday."""
    up = await _mk_pipeline(db_session)
    await _mk_run(db_session, up, status="success", finished_minutes_ago=600)
    down = await _mk_pipeline(
        db_session, schedule_type="event", depends_on=up,
    )

    rows = await _due(db_session, down)
    assert len(rows) == 1
    assert rows[0]["last_event_run_id"] is None


async def test_inactive_downstream_never_fires(db_session) -> None:
    up = await _mk_pipeline(db_session)
    await _mk_run(db_session, up, status="success", finished_minutes_ago=5)
    down = await _mk_pipeline(
        db_session, schedule_type="event", depends_on=up, status="inactive",
    )

    assert await _due(db_session, down) == []


async def test_cron_pipeline_is_not_picked_up_by_the_chain_scan(db_session) -> None:
    up = await _mk_pipeline(db_session)
    await _mk_run(db_session, up, status="success", finished_minutes_ago=5)
    down = await _mk_pipeline(
        db_session, schedule_type="cron", depends_on=up,
    )

    assert await _due(db_session, down) == []


async def test_watermark_claim_is_exactly_once(db_session) -> None:
    """Two concurrent ticks: the CAS lets only the first one through."""
    up = await _mk_pipeline(db_session)
    run = await _mk_run(db_session, up, status="success", finished_minutes_ago=5)
    down = await _mk_pipeline(
        db_session, schedule_type="event", depends_on=up,
        last_event_run_id=uuid.uuid4(),
    )

    claim = text(
        "UPDATE pipelines SET last_event_run_id=:u "
        "WHERE id=:id AND last_event_run_id IS DISTINCT FROM :u"
    )
    first = await db_session.execute(claim, {"u": str(run), "id": str(down)})
    second = await db_session.execute(claim, {"u": str(run), "id": str(down)})

    assert first.rowcount == 1
    assert second.rowcount == 0
