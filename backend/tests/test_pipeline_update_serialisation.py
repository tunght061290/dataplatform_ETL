"""Editing a pipeline's schedule must still return a serialisable pipeline.

`pipelines.updated_at` carries a server-side `onupdate`, so any flush that
touches the row expires that attribute until something re-reads it. The route
hands the ORM object to Pydantic, which is synchronous, so an expired
attribute there raises MissingGreenlet instead of loading. Changing the
schedule is the branch that dirties the row an extra time, which is why only
schedule edits returned a 500.
"""

import uuid

import pytest
from sqlalchemy import text

from app.repositories.connection_repository import ConnectionRepository
from app.repositories.pipeline_repository import PipelineRepository
from app.schemas.pipeline import PipelineResponse, PipelineUpdate
from app.services.pipeline_service import PipelineService


async def _seed(session):
    """Seed and commit, so the update runs against a row this session did not
    create. A request gets a fresh session with the row already persisted;
    creating it in the same transaction leaves the instance warm enough that
    the post-flush expiry never bites."""
    from app.models.connection import Connection
    from app.models.pipeline import Pipeline

    tag = uuid.uuid4().hex[:8]
    connection = Connection(
        id=uuid.uuid4(),
        name=f"CONN_{tag}",
        db_type="oracle",
        database_name="db",
        slug=f"conn-{tag}",
        sink_table_prefix="T_",
    )
    session.add(connection)
    await session.flush()

    pipeline = Pipeline(
        id=uuid.uuid4(),
        name=f"PIPE_{tag}",
        source_connection_id=connection.id,
        source_schema="S",
        source_table="T",
        sink_table=f"SINK_{tag}",
        sync_mode="full_load",
        status="active",
        pipeline_type="batch",
        schedule_type="manual",
    )
    session.add(pipeline)
    await session.commit()
    session.expunge_all()
    return pipeline.id


def _svc(session):
    return PipelineService(PipelineRepository(session), ConnectionRepository(session))


async def _arm_watermarks(session, pipeline_id):
    """Give the row a non-null `next_run_at` so clearing it is a real change.

    Assigning None over None is a no-op that SQLAlchemy never flushes, and
    without that flush `updated_at` is never expired — which is what made an
    earlier version of this test pass against the broken code.
    """
    await session.execute(
        text("UPDATE pipelines SET next_run_at = NOW() WHERE id = :pid"),
        {"pid": pipeline_id},
    )
    await session.commit()
    session.expunge_all()


@pytest.mark.asyncio
async def test_changing_the_cron_returns_a_serialisable_pipeline(db_session):
    pipeline_id = await _seed(db_session)
    await _arm_watermarks(db_session, pipeline_id)

    updated = await _svc(db_session).update(
        pipeline_id,
        PipelineUpdate(schedule_type="cron", cron_expression="15 5 * * *"),
    )

    # The route does exactly this; before the fix it raised MissingGreenlet.
    response = PipelineResponse.model_validate(updated)

    assert response.cron_expression == "15 5 * * *"
    assert response.updated_at is not None


@pytest.mark.asyncio
async def test_switching_to_event_schedule_is_serialisable(db_session):
    pipeline_id = await _seed(db_session)
    await _svc(db_session).update(
        pipeline_id,
        PipelineUpdate(schedule_type="cron", cron_expression="0 5 * * *"),
    )

    updated = await _svc(db_session).update(
        pipeline_id, PipelineUpdate(schedule_type="manual", cron_expression=None)
    )

    response = PipelineResponse.model_validate(updated)

    assert response.cron_expression is None
    assert response.updated_at is not None


@pytest.mark.asyncio
async def test_a_schedule_change_clears_the_scheduling_watermarks(db_session):
    """Keeping a stale `next_run_at` across a cron change would fire the
    pipeline on the old schedule once more."""
    pipeline_id = await _seed(db_session)
    await db_session.execute(
        text(
            "UPDATE pipelines SET next_run_at = NOW(),"
            " last_event_run_id = gen_random_uuid() WHERE id = :pid"
        ),
        {"pid": pipeline_id},
    )

    updated = await _svc(db_session).update(
        pipeline_id,
        PipelineUpdate(schedule_type="cron", cron_expression="30 6 * * *"),
    )

    assert updated.next_run_at is None
    assert updated.last_event_run_id is None


@pytest.mark.asyncio
async def test_editing_a_non_schedule_field_still_serialises(db_session):
    """This path never dirtied the row twice, so it worked even before the
    fix — pin it so the refresh cannot regress it either."""
    pipeline_id = await _seed(db_session)

    updated = await _svc(db_session).update(
        pipeline_id, PipelineUpdate(description="đổi mô tả")
    )

    response = PipelineResponse.model_validate(updated)

    assert response.description == "đổi mô tả"
    assert response.updated_at is not None
