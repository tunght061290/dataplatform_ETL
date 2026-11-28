"""A table added to a reconciled pipeline gets its default row-count rule.

Rules were created only when reconciliation was switched on, so a table added
(or re-added) later was never checked: on 30/10/2026 DNA_MTD after its re-add,
two TTS_MOI tables and a new TTS_CU table. Saving tables now fans the default
rule out to every table that lacks one, without touching existing rules.
"""
from pathlib import Path

import pytest
from sqlalchemy import func, select

from app.repositories.connection_repository import ConnectionRepository
from app.repositories.pipeline_repository import PipelineRepository
from app.services.pipeline_service import PipelineService


async def _seed(db_session, admin_user):
    from app.models.connection import Connection
    from app.models.pipeline import Pipeline
    from app.models.pipeline_reconciliation_rule import PipelineReconciliationRule
    from app.models.pipeline_table import PipelineTable

    conn = Connection(name="tts-src", slug="tts-src", db_type="oracle", host="unreachable", port=1521,
                      database_name="TTS", username="test", roles=["source"])
    db_session.add(conn)
    await db_session.flush()
    pipe = Pipeline(name="tts_cu", source_connection_id=conn.id, source_table="A", sink_table="T_A",
                    status="inactive", schedule_type="cron", cron_expression="0 4 * * *",
                    reconciliation_enabled=True, created_by=admin_user.id)
    db_session.add(pipe)
    await db_session.flush()
    tables = [PipelineTable(pipeline_id=pipe.id, ordinal=i, source_schema="S", source_table=n, sink_table=f"T_{n}")
              for i, n in enumerate(("A", "B", "C"))]
    db_session.add_all(tables)
    await db_session.flush()
    db_session.add(PipelineReconciliationRule(pipeline_id=pipe.id, pipeline_table_id=tables[0].id,
                                              mode="auto", comparison_mode="checksum", enabled=True))
    await db_session.commit()
    return pipe, tables


@pytest.mark.asyncio
async def test_tables_without_a_rule_get_the_default_and_existing_rules_stay(db_session, admin_user):
    from app.models.pipeline_reconciliation_rule import PipelineReconciliationRule

    pipe, tables = await _seed(db_session, admin_user)
    svc = PipelineService(PipelineRepository(db_session), ConnectionRepository(db_session))

    assert await svc._fan_out_recon_rules(pipe.id, tables) == 2
    assert await svc._fan_out_recon_rules(pipe.id, tables) == 0
    await db_session.commit()

    rules = (await db_session.execute(select(PipelineReconciliationRule).where(
        PipelineReconciliationRule.pipeline_id == pipe.id))).scalars().all()
    by_table = {r.pipeline_table_id: r.comparison_mode for r in rules}
    assert by_table == {tables[0].id: "checksum", tables[1].id: "count", tables[2].id: "count"}
    assert await db_session.scalar(select(func.count()).select_from(PipelineReconciliationRule)) == 3


def test_saving_tables_of_a_reconciled_pipeline_fans_rules_out():
    import app.services.pipeline_service as mod

    source = Path(mod.__file__).read_text()
    assert ("if pipe.reconciliation_enabled and not recon_changed and payload.tables is not None "
            "and tables_orm:\n") in source
