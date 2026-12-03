"""A failed file-snapshot run must not make the flags forget the tables.

24/11/2026: HRM_DAILY_SNAPSHOT_SSH #199 failed before reconciling and wrote
`table_reconciliation: []`; the flag builder took its table list from the
newest run that had the key, saw none, and the next maintenance pruned 38
tables x 2 days of flags on both stores. The list now comes from the newest
run that reconciled at least one table.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

import asyncpg
import pytest

from app.core.config import settings
from app.core.security import encrypt_password
from app.models.connection import Connection
from app.models.pipeline import Pipeline
from app.models.pipeline_run import PipelineRun
from orchestration.assets import _sync_flag as sf


@pytest.mark.asyncio
async def test_an_empty_reconciliation_does_not_drop_the_tables(db_session, admin_user):
    ct, iv = encrypt_password("x")
    conn = Connection(
        name="snapshot_ssh", slug="snapshot_ssh", db_type="postgresql", host="h", port=22,
        database_name="d", username="u", encrypted_password=ct, password_iv=iv,
        ssl_enabled=False, conn_timeout=10, max_pool_size=1, roles=["source"],
        created_by=admin_user.id, last_test_status="untested",
    )
    db_session.add(conn)
    await db_session.flush()
    pipe = Pipeline(
        name="HRM_DAILY_SNAPSHOT_SSH", source_connection_id=conn.id, source_table="*",
        sink_table="*", status="active", pipeline_type="batch", created_by=admin_user.id,
        snapshot_config={"kind": "snapshot_ssh", "operating_mode": "direct",
                         "expected_windows": ["1200"], "source_code": "HRM"},
    )
    db_session.add(pipe)
    await db_session.flush()
    pipe.created_at = datetime(2026, 11, 1, tzinfo=timezone.utc)
    t0 = datetime(2026, 11, 23, 5, tzinfo=timezone.utc)
    db_session.add_all([
        PipelineRun(pipeline_id=pipe.id, run_number=1, status="success", created_at=t0,
                    run_metadata={"table_reconciliation": [{"table": "hr_a"}, {"table": "hr_b"}]}),
        PipelineRun(pipeline_id=pipe.id, run_number=2, status="failed",
                    created_at=t0 + timedelta(days=1), run_metadata={"table_reconciliation": []}),
    ])
    await db_session.commit()

    dsn = settings.TEST_DATABASE_URL.replace("postgresql+asyncpg://", "postgresql://")
    pg = await asyncpg.connect(dsn)
    try:
        out = await sf._scheduled(pg, [date(2026, 11, 24)])
    finally:
        await pg.close()
    assert {k[0] for k in out} >= {"HRM_PUBLIC_HR_A", "HRM_PUBLIC_HR_B"}
