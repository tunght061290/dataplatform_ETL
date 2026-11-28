"""Regression tests for batch recovery contracts, persistence and API validation."""

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace as Row
from uuid import uuid4, uuid5, NAMESPACE_URL

import pytest
from pydantic import ValidationError

from app.core.exceptions import ConflictException, ValidationException
from app.models.connection import Connection
from app.models.pipeline import Pipeline
from app.models.pipeline_run import PipelineRun
from app.models.pipeline_table import PipelineTable, PipelineTableRun
from app.repositories.pipeline_run_repository import PipelineRunRepository
from app.repositories.pipeline_table_repository import (
    PipelineTableRepository,
    PipelineTableRunRepository,
)
from app.schemas.pipeline import PipelineUpdate
from app.services.batch_run_contract import run_contract, resolve_retry_tables
from app.services.batch_schedule import next_occurrences
from app.services.pipeline_operations import backfill_plan, data_health, record_revision
from app.models.pipeline_operations import (
    BatchBackfill,
    PipelineRevision,
    PipelineOperationPolicy,
)
from sqlalchemy import select, func


@pytest.fixture(autouse=True)
def _managed_database_is_the_seeded_one(monkeypatch):
    """Every pipeline this module seeds lives in physical database `batch_test`.

    Ownership claims and config restore resolve the target through
    `managed_lakehouse_database()`, i.e. `LAKEHOUSE_DATABASE`. Left to the
    environment, that is whatever the machine running the suite is configured
    for — `raw_daily` on the SS stack — and the claims came back empty and
    the restore was refused as "no longer matching the current convention".
    """
    from app.core.config import settings

    monkeypatch.setattr(settings, "LAKEHOUSE_DATABASE", "batch_test")


def table(name, ordinal):
    return Row(
        id=uuid4(),
        source_schema="BI",
        source_table=name,
        sink_table=name,
        ordinal=ordinal,
        sync_mode="full_load",
        watermark_column=None,
        watermark_initial=None,
        where_filter=None,
        field_mappings=[],
        delete_handling="none",
    )


def contract_fixture():
    now = datetime.now(timezone.utc)
    a, b = table("A", 0), table("B", 1)
    pipe = Row(
        version=1,
        source_connection_id=uuid4(),
        sink_database="lake",
        sink_schema="lake",
        updated_at=now,
    )
    parent = Row(
        run_metadata={"config_snapshot": run_contract(pipe, [a, b])}, created_at=now
    )
    failed = Row(
        pipeline_table_id=b.id, source_schema="BI", source_table="B", status="failed"
    )
    return pipe, parent, a, b, failed


def test_retry_follows_identity_after_removing_and_reordering_tables():
    pipe, parent, a, b, failed = contract_fixture()
    b.ordinal = 0
    c = table("C", 1)
    assert resolve_retry_tables(pipe, [b, c], parent, [failed]) == [b]


@pytest.mark.parametrize(
    "field,value",
    [
        ("sink_table", "OTHER"),
        ("sync_mode", "incremental"),
        ("where_filter", "id > 100"),
        ("watermark_column", "updated_at"),
    ],
)
def test_retry_rejects_changed_data_contract(field, value):
    pipe, parent, a, b, failed = contract_fixture()
    setattr(b, field, value)
    with pytest.raises(ConflictException):
        resolve_retry_tables(pipe, [a, b], parent, [failed])


def test_retry_never_falls_back_to_reused_ordinal():
    pipe, parent, a, b, failed = contract_fixture()
    with pytest.raises(ConflictException):
        resolve_retry_tables(pipe, [a, table("C", 1)], parent, [failed])


@pytest.mark.parametrize("dialect", ["singlestore", "starrocks"])
def test_retry_schema_alias_respects_physical_namespace(monkeypatch, dialect):
    from app.core.config import settings

    monkeypatch.setattr(settings, "DATALAKE_DIALECT", dialect)
    pipe, parent, a, b, failed = contract_fixture()
    parent.run_metadata["config_snapshot"]["sink_schema"] = "raw"
    if dialect == "singlestore":
        assert resolve_retry_tables(pipe, [a, b], parent, [failed]) == [b]
        pipe.sink_database = "another_database"
    with pytest.raises(ConflictException):
        resolve_retry_tables(pipe, [a, b], parent, [failed])


@pytest.mark.parametrize(
    "cron", ["99 99 * * *", "every day", "0 0 0 * * *", "0 0 31 2 *"]
)
def test_api_rejects_invalid_or_impossible_cron(cron):
    with pytest.raises(ValidationError):
        PipelineUpdate(cron_expression=cron)


def test_cron_preview_is_ordered_and_timezone_aware():
    dates = next_occurrences("0 2 * * *")
    assert len(dates) == 5 and dates == sorted(dates)
    assert all(d.hour == 2 and d.tzinfo is not None for d in dates)


async def seed(db, user):
    conn = Connection(
        name=f"completion-{uuid4()}",
        slug=f"c{uuid4().hex[:10]}",
        db_type="postgresql",
        host="unreachable-test-source",
        port=5432,
        database_name="source",
        username="test",
        roles=["source"],
    )
    db.add(conn)
    await db.flush()
    pipe = Pipeline(
        name=f"completion-{uuid4()}",
        source_connection_id=conn.id,
        source_schema="BI",
        source_table="A",
        sink_database="batch_test",
        sink_schema="batch_test",
        sink_table="A",
        sync_mode="full_load",
        status="inactive",
        created_by=user.id,
    )
    db.add(pipe)
    await db.flush()
    return pipe


@pytest.mark.asyncio
async def test_table_edits_preserve_id_and_history_after_reorder(
    db_session, admin_user
):
    pipe = await seed(db_session, admin_user)
    repo = PipelineTableRepository(db_session)
    original = await repo.replace_for_pipeline(
        pipe.id,
        [
            PipelineTable(source_schema="BI", source_table=n, sink_table=n, ordinal=i)
            for i, n in enumerate(["A", "B"])
        ],
    )
    b_id = original[1].id
    run = PipelineRun(pipeline_id=pipe.id, run_number=1, status="failed")
    db_session.add(run)
    await db_session.flush()
    tr = PipelineTableRun(
        run_id=run.id,
        pipeline_table_id=b_id,
        ordinal=1,
        source_schema="BI",
        source_table="B",
        sink_table="B",
        status="failed",
        rows_written=7,
    )
    db_session.add(tr)
    await db_session.flush()
    updated = await repo.replace_for_pipeline(
        pipe.id,
        [
            PipelineTable(source_schema="BI", source_table=n, sink_table=n, ordinal=i)
            for i, n in enumerate(["B", "C"])
        ],
    )
    assert updated[0].id == b_id
    await db_session.refresh(tr)
    assert tr.pipeline_table_id == b_id
    statuses = await PipelineTableRunRepository(db_session).latest_terminal_per_ordinal(
        pipe.id
    )
    assert next(r for r in statuses if r["ordinal"] == 0)["status"] == "failed"
    assert next(r for r in statuses if r["ordinal"] == 1)["status"] == "pending"


@pytest.mark.asyncio
async def test_history_filters_apply_before_pagination_and_count(
    db_session, admin_user
):
    pipe = await seed(db_session, admin_user)
    now = datetime.now(timezone.utc)
    for i in range(21):
        db_session.add(
            PipelineRun(
                pipeline_id=pipe.id,
                run_number=i + 1,
                status="failed" if i == 0 else "success",
                created_at=now - timedelta(minutes=21 - i),
            )
        )
    await db_session.flush()
    repo = PipelineRunRepository(db_session)
    rows, total = await repo.list_by_pipeline(pipe.id, status="failed", limit=20)
    assert total == 1 and rows[0].run_number == 1
    rows, total = await repo.list_by_pipeline(
        pipe.id, since=now - timedelta(minutes=3), oldest_first=True
    )
    assert total == 3 and [r.run_number for r in rows] == [19, 20, 21]


@pytest.mark.asyncio
async def test_scheduled_preparation_failure_has_one_durable_envelope(
    db_session, admin_user, monkeypatch
):
    from orchestration.jobs.pipeline_trigger import (
        _dispatch,
        _fail_envelope,
        PipelineTriggerConfig,
    )
    from app.services.pipeline_run_service import PipelineRunService

    pipe = await seed(db_session, admin_user)
    pipe.status = "active"
    await db_session.commit()
    dispatch_id = str(uuid4())
    rid = uuid5(NAMESPACE_URL, f"batch-dispatch:{dispatch_id}")

    async def fail(*args, **kwargs):
        raise ValidationException("source unavailable during preparation")

    monkeypatch.setattr(PipelineRunService, "trigger", fail)
    cfg = PipelineTriggerConfig(pipeline_id=str(pipe.id), pipeline_run_id=str(rid))
    for _ in range(2):
        with pytest.raises(ValidationException):
            await _dispatch(cfg, dispatch_id)
    await _fail_envelope(str(rid), "source unavailable during preparation")
    rows, total = await PipelineRunRepository(db_session).list_by_pipeline(pipe.id)
    assert total == 1 and rows[0].id == rid and rows[0].status == "failed"
    assert rows[0].finished_at is not None


def request_for(t, lo, hi, kind="range"):
    return Row(table_id=t.id, backfill_from=lo, backfill_to=hi, partition_by=kind)


@pytest.mark.asyncio
async def test_dispatch_rechecks_reviewed_backfill_version(
    db_session, admin_user, monkeypatch
):
    from orchestration.jobs.pipeline_trigger import _dispatch, PipelineTriggerConfig
    from app.services.pipeline_run_service import PipelineRunService

    pipe = await seed(db_session, admin_user)
    pipe.status = "active"
    campaign = BatchBackfill(
        pipeline_id=pipe.id,
        name="Stale plan",
        pipeline_version=pipe.version - 1,
        plan=[{}],
    )
    db_session.add(campaign)
    await db_session.flush()
    run = PipelineRun(
        pipeline_id=pipe.id,
        run_number=1,
        status="queued",
        run_metadata={"backfill_campaign_id": str(campaign.id)},
    )
    db_session.add(run)
    await db_session.commit()

    async def forbidden_trigger(*args, **kwargs):
        pytest.fail("Stale campaign must not prepare or access a source")

    monkeypatch.setattr(PipelineRunService, "trigger", forbidden_trigger)
    with pytest.raises(ValidationException, match="cấu hình đã thay đổi"):
        await _dispatch(
            PipelineTriggerConfig(pipeline_id=str(pipe.id), pipeline_run_id=str(run.id))
        )


def test_backfill_calendar_and_limits_are_validated_before_any_run():
    t = table("A", 0)
    t.sync_mode = "incremental"
    t.watermark_column = "DAY_KEY"
    t.watermark_value_kind = "yyyymmdd"
    plan = backfill_plan([t], [request_for(t, "20240228", "20240301", "day")])
    assert [p["backfill_from"] for p in plan] == ["20240228", "20240229", "20240301"]
    for lo, hi, kind in [
        ("20240230", "20240301", "range"),
        ("20250101", "20240101", "day"),
        ("20240101", "20251231", "day"),
    ]:
        with pytest.raises(ValidationException):
            backfill_plan([t], [request_for(t, lo, hi, kind)])
    with pytest.raises(ValidationException):
        backfill_plan([t], [request_for(t, "20240101", "20240101")] * 2)


@pytest.mark.asyncio
async def test_campaign_replays_same_envelope_and_pauses_on_failure(
    db_session, admin_user
):
    from orchestration.sensors.batch_backfill import advance_campaign

    pipe = await seed(db_session, admin_user)
    pipe.status = "active"
    plan = [
        {
            "table_id": str(uuid4()),
            "source_table": "A",
            "sink_table": "A",
            "backfill_from": str(i),
            "backfill_to": str(i),
        }
        for i in [1, 2]
    ]
    campaign = BatchBackfill(
        pipeline_id=pipe.id,
        created_by=admin_user.id,
        name="Recovery",
        pipeline_version=pipe.version,
        plan=plan,
        # Any hour: the quiet window is tested on its own.
        policy={"quiet_from": None, "quiet_to": None, "yield_minutes": 0},
    )
    db_session.add(campaign)
    await db_session.commit()
    first = await advance_campaign(db_session, campaign.id)
    await db_session.commit()
    repeated = await advance_campaign(db_session, campaign.id)
    assert first.id == repeated.id and len(campaign.run_ids) == 1
    first.status = "success"
    await db_session.commit()
    second = await advance_campaign(db_session, campaign.id)
    await db_session.commit()
    assert second.id != first.id and campaign.cursor == 1
    assert (
        second.run_metadata["trigger_request"]["backfill_tables"][0]["backfill_from"]
        == "2"
    )
    second.status = "failed"
    second.error_message = "Source unavailable"
    await db_session.commit()
    assert await advance_campaign(db_session, campaign.id) is None
    assert (
        campaign.status == "paused"
        and campaign.cursor == 1
        and "Source unavailable" in campaign.error
    )
    campaign.active_run_id = None
    campaign.status = "running"
    await db_session.commit()
    retried = await advance_campaign(db_session, campaign.id)
    assert retried.id != second.id and campaign.cursor == 1
    retried.status = "success"
    await db_session.commit()
    assert await advance_campaign(db_session, campaign.id) is None
    assert campaign.status == "completed" and campaign.cursor == 2


@pytest.mark.asyncio
async def test_campaign_does_not_advance_after_configuration_changes(
    db_session, admin_user
):
    from orchestration.sensors.batch_backfill import advance_campaign

    pipe = await seed(db_session, admin_user)
    pipe.status = "active"
    campaign = BatchBackfill(
        pipeline_id=pipe.id,
        name="Old plan",
        pipeline_version=pipe.version - 1,
        plan=[{}],
    )
    db_session.add(campaign)
    await db_session.commit()
    assert await advance_campaign(db_session, campaign.id) is None
    assert campaign.status == "paused" and campaign.active_run_id is None


@pytest.mark.asyncio
async def test_freshness_uses_oldest_current_table_and_alerts_once(
    db_session, admin_user
):
    from orchestration.sensors.batch_freshness import check_freshness
    from app.modules.notifications.models import Notification, SubscriptionMatrix

    pipe = await seed(db_session, admin_user)
    pipe.status = "active"
    tables = await PipelineTableRepository(db_session).replace_for_pipeline(
        pipe.id,
        [
            PipelineTable(source_table=n, sink_table=n, ordinal=i)
            for i, n in enumerate(["A", "B"])
        ],
    )
    now = datetime.now(timezone.utc)
    for i, t in enumerate(tables):
        run = PipelineRun(
            pipeline_id=pipe.id,
            run_number=i + 1,
            status="success",
            finished_at=now - timedelta(minutes=120 if i == 0 else 1),
        )
        db_session.add(run)
        await db_session.flush()
        db_session.add(
            PipelineTableRun(
                run_id=run.id,
                pipeline_table_id=t.id,
                ordinal=i,
                source_table=t.source_table,
                sink_table=t.sink_table,
                status="success",
            )
        )
    db_session.add(PipelineOperationPolicy(pipeline_id=pipe.id, freshness_minutes=60))
    db_session.add(
        SubscriptionMatrix(
            role_name="admin", event_type="PIPELINE_FRESHNESS_LATE", scope="all"
        )
    )
    await db_session.flush()
    health = await data_health(db_session, pipe)
    assert health["state"] == "late" and health["age_minutes"] >= 120
    assert await check_freshness(db_session, pipe.id) == 1
    assert await check_freshness(db_session, pipe.id) == 0
    assert await db_session.scalar(select(func.count(Notification.id))) == 1


@pytest.mark.asyncio
async def test_revision_and_optimistic_lock_with_cycle_rejection(
    db_session, admin_user
):
    from app.api.v1.pipelines import _svc

    pipe = await seed(db_session, admin_user)
    await PipelineTableRepository(db_session).replace_for_pipeline(
        pipe.id,
        [
            PipelineTable(
                source_table="A", source_schema="BI", sink_table="A", ordinal=0
            )
        ],
    )
    await record_revision(db_session, pipe)
    old_version = pipe.version
    updated = await _svc(db_session).update(
        pipe.id,
        PipelineUpdate(description="Reviewed change", expected_version=old_version),
    )
    assert updated.version == old_version + 1
    revisions = (
        await db_session.scalars(
            select(PipelineRevision)
            .where(PipelineRevision.pipeline_id == pipe.id)
            .order_by(PipelineRevision.version)
        )
    ).all()
    assert (
        len(revisions) == 2
        and revisions[0].config["description"] is None
        and revisions[1].config["description"] == "Reviewed change"
    )
    with pytest.raises(ConflictException):
        await _svc(db_session).update(
            pipe.id,
            PipelineUpdate(description="Stale browser", expected_version=old_version),
        )
    other = await seed(db_session, admin_user)
    other.depends_on_pipeline_id = pipe.id
    await db_session.flush()
    with pytest.raises(ValidationException):
        await _svc(db_session).update(
            pipe.id,
            PipelineUpdate(
                depends_on_pipeline_id=other.id,
                schedule_type="event",
                expected_version=updated.version,
            ),
        )


@pytest.mark.asyncio
async def test_queued_campaign_can_be_canceled_before_dispatch(db_session, admin_user):
    from app.api.v1.pipelines import _run_svc

    pipe = await seed(db_session, admin_user)
    run = PipelineRun(pipeline_id=pipe.id, run_number=1, status="queued")
    db_session.add(run)
    await db_session.commit()
    service = _run_svc(db_session)
    try:
        result = await service.cancel_run(pipe.id, run.id)
        assert result.status == "canceled" and result.finished_at is not None
    finally:
        await service.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize("legacy_schema", [False, True])
async def test_operations_api_preview_policy_and_restore_with_audit(
    client, db_session, admin_user, monkeypatch, tmp_path, legacy_schema
):
    from app.core.config import settings
    from app.services import singlestore_target_guard
    from app.api.v1.pipelines import _svc
    from app.modules.audit.models import AuditLog

    monkeypatch.setattr(settings, "DBT_PROJECT_DIR", str(tmp_path))
    monkeypatch.setattr(
        settings, "LAKEHOUSE_URL", "mysql://test:test@unreachable:3306/batch_test"
    )
    monkeypatch.setattr(
        settings, "STARROCKS_URL", "mysql://test:test@unreachable:3306/batch_test"
    )

    async def no_targets(_names):
        return []

    monkeypatch.setattr(singlestore_target_guard, "existing_managed_tables", no_targets)
    pipe = await seed(db_session, admin_user)
    connection = await db_session.get(Connection, pipe.source_connection_id)
    connection.sink_table_prefix = "TEST"
    pipe.sink_table = "TEST_BI_A"
    tables = await PipelineTableRepository(db_session).replace_for_pipeline(
        pipe.id,
        [
            PipelineTable(
                source_schema="BI",
                source_table="A",
                sink_table="TEST_BI_A",
                ordinal=0,
                sync_mode="incremental",
                watermark_column="DAY_KEY",
                watermark_value_kind="yyyymmdd",
            )
        ],
    )
    pipe.sync_mode = "incremental"
    pipe.watermark_column = "DAY_KEY"
    await record_revision(db_session, pipe)
    if legacy_schema:
        await db_session.flush()
        revision = await db_session.scalar(
            select(PipelineRevision).where(
                PipelineRevision.pipeline_id == pipe.id,
                PipelineRevision.version == 1,
            )
        )
        revision.config = {**revision.config, "sink_schema": "raw"}
    await _svc(db_session).update(
        pipe.id, PipelineUpdate(description="new description", expected_version=1)
    )
    await db_session.commit()
    login = await client.post(
        "/api/v1/auth/login", json={"username": "admin", "password": "Admin@123456"}
    )
    headers = {"Authorization": f"Bearer {login.json()['access_token']}"}
    base = f"/api/v1/pipelines/{pipe.id}"
    response = await client.get(base + "/operations", headers=headers)
    assert response.status_code == 200, response.text
    assert response.json()["health"]["state"] == "unknown"
    result = await client.post(
        base + "/revisions/1/restore", headers=headers, json={"expected_version": 1}
    )
    assert result.status_code == 409, result.text
    result = await client.post(
        base + "/revisions/1/restore", headers=headers, json={"expected_version": 2}
    )
    assert result.status_code == 200, result.text
    await db_session.refresh(pipe)
    assert pipe.description is None and pipe.version == 3
    policy = await client.put(
        base + "/operations/policy", headers=headers, json={"freshness_minutes": 60}
    )
    assert policy.status_code == 200 and policy.json()["freshness_minutes"] == 60
    pipe.status = "active"
    now = datetime.now(timezone.utc)
    db_session.add(
        PipelineRun(
            pipeline_id=pipe.id,
            run_number=1,
            status="success",
            started_at=now,
            finished_at=now,
        )
    )
    await db_session.commit()
    payload = {
        "name": "reviewed",
        "expected_version": 3,
        "tables": [
            {
                "table_id": str(tables[0].id),
                "backfill_from": "20260901",
                "backfill_to": "20260902",
                "partition_by": "day",
            }
        ],
    }
    preview = await client.post(
        base + "/backfills/preview", headers=headers, json=payload
    )
    assert preview.status_code == 200 and preview.json()["total"] == 2, preview.text
    assert await db_session.scalar(select(func.count(BatchBackfill.id))) == 0
    created = await client.post(base + "/backfills", headers=headers, json=payload)
    assert created.status_code == 201, created.text
    cid = created.json()["id"]
    paused = await client.post(base + f"/backfills/{cid}/pause", headers=headers)
    assert (
        paused.status_code == 200 and paused.json()["status"] == "paused"
    ), paused.text
    canceled = await client.post(base + f"/backfills/{cid}/cancel", headers=headers)
    assert (
        canceled.status_code == 200 and canceled.json()["status"] == "canceled"
    ), canceled.text
    count = await db_session.scalar(
        select(func.count(AuditLog.id)).where(
            AuditLog.event_type == "PIPELINE_CONFIG_RESTORE",
            AuditLog.resource_id == str(pipe.id),
        )
    )
    assert count == 1


@pytest.mark.asyncio
async def test_operations_migration_round_trip(db_session, admin_user):
    """Exercise actual revision DDL against isolated PostgreSQL."""
    import importlib.util
    from alembic.migration import MigrationContext
    from alembic.operations import Operations
    from pathlib import Path
    from sqlalchemy import inspect, text

    # On this deployment the operations DDL ships inside the Lake port
    # revision rather than the SS fork's standalone `119_batch_operations`.
    spec = importlib.util.spec_from_file_location(
        "batch_migration",
        Path(__file__).parents[1] / "alembic/versions/105_batch_ss_port_lake.py",
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    def round_trip(connection):
        # The test schema comes from `Base.metadata.create_all`, which knows
        # tables and columns but not the indexes a migration creates on its
        # own. Recreate those first so `downgrade()` runs against the same
        # preconditions a migrated database has, instead of being weakened to
        # `DROP INDEX IF EXISTS` and stopping to prove anything.
        for ddl in (
            "CREATE INDEX IF NOT EXISTS "
            "ix_batch_table_refresh_states_active_run "
            "ON batch_table_refresh_states (active_run_id)",
            "CREATE INDEX IF NOT EXISTS idx_pipeline_tables_last_success "
            "ON pipeline_tables (last_success_at)",
            "CREATE INDEX IF NOT EXISTS ix_pipeline_revisions_pipeline_id "
            "ON pipeline_revisions (pipeline_id)",
            "CREATE INDEX IF NOT EXISTS ix_batch_backfills_pipeline_id "
            "ON batch_backfills (pipeline_id)",
            "CREATE INDEX IF NOT EXISTS ix_batch_backfills_status "
            "ON batch_backfills (status)",
            "CREATE INDEX IF NOT EXISTS ix_pipelines_event_chain "
            "ON pipelines (depends_on_pipeline_id) "
            "WHERE schedule_type = 'event'",
            "ALTER TABLE pipeline_tables ADD CONSTRAINT "
            "ck_pipeline_tables_reader_parallelism CHECK ("
            "reader_parallelism IS NULL OR "
            "(reader_parallelism >= 1 AND reader_parallelism <= 32))",
            "ALTER TABLE pipeline_tables ADD CONSTRAINT "
            "ck_pipeline_tables_partition_splits CHECK ("
            "partition_splits IS NULL OR "
            "(partition_splits >= 1 AND partition_splits <= 10000))",
        ):
            connection.execute(text(ddl))
        context = MigrationContext.configure(connection)
        with Operations.context(context):
            module.downgrade()
            assert "batch_backfills" not in inspect(connection).get_table_names()
            module.upgrade()
            assert "batch_backfills" in inspect(connection).get_table_names()
            assert (
                connection.scalar(
                    text(
                        "SELECT count(*) FROM subscription_matrix WHERE event_type='PIPELINE_FRESHNESS_LATE'"
                    )
                )
                == 2
            )

    connection = await db_session.connection()
    await connection.run_sync(round_trip)


@pytest.mark.asyncio
async def test_sink_claims_are_scoped_by_the_namespace_that_owns_the_table(
    db_session, admin_user, monkeypatch
):
    """Which namespace owns a sink table depends on what the target really is.

    A native SingleStore deployment has exactly one physical database, so a
    row left holding a legacy `sink_schema` must still be found by its
    database — otherwise two pipelines claim the same physical table.

    On Iceberg the namespace IS the owner: `raw.T` and `batch_test.T` are two
    different tables, and reporting a collision between them would block a
    legitimate create. So the same repository call must answer differently,
    and this covers both rather than pinning the SS answer on a Lake.
    """
    from app.core.config import settings
    from app.repositories.pipeline_repository import PipelineRepository

    pipe = await seed(db_session, admin_user)
    pipe.sink_schema = "raw"  # legacy value; sink_database stays "batch_test"
    await PipelineTableRepository(db_session).replace_for_pipeline(
        pipe.id, [PipelineTable(source_table="A", sink_table="TEST_CLAIM", ordinal=0)]
    )
    repo = PipelineRepository(db_session)

    # Iceberg/StarRocks: the namespace asked about is not the one that owns it.
    assert settings.DATALAKE_DIALECT.lower() != "singlestore"
    assert await repo.find_sink_collisions("batch_test", ["test_claim"]) == []
    assert await repo.find_sink_collisions("raw", ["test_claim"]) == [
        ("TEST_CLAIM", pipe.id, pipe.name)
    ]
    assert await repo.find_sink_collisions("raw", ["TEST_CLAIM"], pipe.id) == []

    # Native SingleStore: the one physical database owns it, legacy schema or not.
    monkeypatch.setattr(settings, "DATALAKE_DIALECT", "singlestore")
    monkeypatch.setattr(settings, "LAKEHOUSE_DATABASE", "batch_test")
    assert await repo.find_sink_collisions("raw", ["test_claim"]) == [
        ("TEST_CLAIM", pipe.id, pipe.name)
    ]
    assert await repo.find_sink_collisions("raw", ["TEST_CLAIM"], pipe.id) == []


@pytest.mark.asyncio
async def test_concurrent_sink_claim_waits_for_committed_owner(
    engine, db_session, admin_user
):
    import asyncio
    from sqlalchemy.ext.asyncio import async_sessionmaker
    from app.repositories.pipeline_repository import PipelineRepository

    pipe = await seed(db_session, admin_user)
    await db_session.commit()
    Session = async_sessionmaker(engine, expire_on_commit=False)
    async with Session() as first, Session() as second:
        assert (
            await PipelineRepository(first).find_sink_collisions(
                "batch_test", ["TEST_RACE"], lock=True
            )
            == []
        )
        first.add(
            PipelineTable(
                pipeline_id=pipe.id, source_table="A", sink_table="TEST_RACE", ordinal=0
            )
        )
        await first.flush()
        contender = asyncio.create_task(
            PipelineRepository(second).find_sink_collisions(
                "batch_test", ["TEST_RACE"], lock=True
            )
        )
        try:
            done, _ = await asyncio.wait({contender}, timeout=0.2)
            assert not done, "A second writer must wait for the first claim transaction"
            await first.commit()
            assert await asyncio.wait_for(contender, 5) == [
                ("TEST_RACE", pipe.id, pipe.name)
            ]
        finally:
            if not contender.done():
                contender.cancel()
                await asyncio.gather(contender, return_exceptions=True)
            await second.rollback()


@pytest.mark.asyncio
async def test_freshness_prefers_whichever_source_is_newer(db_session, admin_user):
    """`pipeline_tables.last_success_at` is a best-effort stamp written after
    promote. When it is missing or behind — a run that landed before the
    stamping code shipped, or a stamp write that failed — the table's own
    success row is the newer truth and must win, or the UI shows a table as
    two days stale minutes after it actually loaded.
    """
    pipe = await seed(db_session, admin_user)
    now = datetime.now(timezone.utc)
    stale = now - timedelta(days=2)

    pt = PipelineTable(
        pipeline_id=pipe.id, source_schema="BI", source_table="A",
        sink_table="A", ordinal=0, sync_mode="full_load",
        last_success_at=stale,
    )
    db_session.add(pt)
    await db_session.flush()

    run = PipelineRun(pipeline_id=pipe.id, run_number=1, status="success")
    db_session.add(run)
    await db_session.flush()
    db_session.add(PipelineTableRun(
        run_id=run.id, pipeline_table_id=pt.id, source_schema="BI",
        source_table="A", sink_table="A", ordinal=0,
        status="success", finished_at=now, rows_written=10,
    ))
    await db_session.flush()

    rows = await PipelineTableRunRepository(
        db_session
    ).latest_terminal_per_ordinal(pipe.id)
    row = next(r for r in rows if r["ordinal"] == 0)
    assert row["last_success_at"] == now, (
        "stale stamp must not mask a newer successful table run"
    )


@pytest.mark.asyncio
async def test_freshness_falls_back_when_stamp_absent(db_session, admin_user):
    """No stamp at all (pipeline predates the column) still resolves."""
    pipe = await seed(db_session, admin_user)
    now = datetime.now(timezone.utc)
    pt = PipelineTable(
        pipeline_id=pipe.id, source_schema="BI", source_table="A",
        sink_table="A", ordinal=0, sync_mode="full_load",
        last_success_at=None,
    )
    db_session.add(pt)
    await db_session.flush()
    run = PipelineRun(pipeline_id=pipe.id, run_number=1, status="success")
    db_session.add(run)
    await db_session.flush()
    db_session.add(PipelineTableRun(
        run_id=run.id, pipeline_table_id=pt.id, source_schema="BI",
        source_table="A", sink_table="A", ordinal=0,
        status="success", finished_at=now, rows_written=10,
    ))
    await db_session.flush()

    rows = await PipelineTableRunRepository(
        db_session
    ).latest_terminal_per_ordinal(pipe.id)
    assert next(r for r in rows if r["ordinal"] == 0)["last_success_at"] == now


@pytest.mark.asyncio
async def test_freshness_is_null_when_table_never_landed(db_session, admin_user):
    """A table that has never succeeded reads as unknown, not as now."""
    pipe = await seed(db_session, admin_user)
    pt = PipelineTable(
        pipeline_id=pipe.id, source_schema="BI", source_table="A",
        sink_table="A", ordinal=0, sync_mode="full_load",
    )
    db_session.add(pt)
    await db_session.flush()
    run = PipelineRun(pipeline_id=pipe.id, run_number=1, status="failed")
    db_session.add(run)
    await db_session.flush()
    db_session.add(PipelineTableRun(
        run_id=run.id, pipeline_table_id=pt.id, source_schema="BI",
        source_table="A", sink_table="A", ordinal=0,
        status="failed", finished_at=datetime.now(timezone.utc),
    ))
    await db_session.flush()

    rows = await PipelineTableRunRepository(
        db_session
    ).latest_terminal_per_ordinal(pipe.id)
    assert next(r for r in rows if r["ordinal"] == 0)["last_success_at"] is None


@pytest.mark.asyncio
async def test_editing_a_pipeline_keeps_each_tables_freshness(
    db_session, admin_user
):
    """Reconfiguring must not blank the column that names the stale table.

    `replace_for_pipeline` copies the edit form onto the stored rows, and the
    form carries no runtime state. Freshness was added after that loop was
    written, so a save — even one that only changed the schedule — reset
    `last_success_at` to NULL for every table at once. The operator was then
    left with a pipeline marked successful and no way to see which of its
    twelve tables had actually last loaded two days ago.
    """
    pipe = await seed(db_session, admin_user)
    repo = PipelineTableRepository(db_session)
    loaded_at = datetime.now(timezone.utc) - timedelta(hours=3)
    run_id = uuid4()

    stored = await repo.replace_for_pipeline(pipe.id, [
        PipelineTable(
            source_schema="BI", source_table="A", sink_table="A",
            ordinal=0, sync_mode="full_load",
        ),
    ])
    stored[0].last_success_at = loaded_at
    stored[0].last_success_run_id = run_id
    await db_session.flush()

    # The same table, re-submitted by an edit that changed something else.
    again = await repo.replace_for_pipeline(pipe.id, [
        PipelineTable(
            source_schema="BI", source_table="A", sink_table="A",
            ordinal=0, sync_mode="full_load", where_filter="1=1",
        ),
    ])

    assert again[0].where_filter == "1=1", "the edit must still apply"
    assert again[0].last_success_at == loaded_at
    assert again[0].last_success_run_id == run_id
