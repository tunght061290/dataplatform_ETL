"""Ready tables can publish while unrelated tables are waiting or failed."""
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app.models.connection import Connection
from app.models.pipeline import Pipeline
from app.models.pipeline_run import PipelineRun
from app.models.pipeline_table import PipelineTable, PipelineTableRun
from app.models.pipeline_reconciliation_rule import PipelineReconciliationRule
from app.services import reconciliation_service as recon


@pytest.mark.asyncio
@pytest.mark.parametrize("run_status", ["success", "partial_success"])
async def test_reconcile_only_published_tables(db_session, monkeypatch, run_status):
    connection = Connection(name="scope_source", slug="scope_source", db_type="oracle",
                            database_name="scope_test")
    db_session.add(connection)
    await db_session.flush()
    pipeline = Pipeline(name="scope_pipeline", source_connection_id=connection.id,
                        pipeline_type="batch", reconciliation_enabled=True)
    db_session.add(pipeline)
    await db_session.flush()
    tables = [PipelineTable(pipeline_id=pipeline.id, source_table=name,
                           sink_table=name, sync_mode="full_load", ordinal=i)
              for i, name in enumerate(["READY", "WAITING", "FAILED"])]
    db_session.add_all(tables)
    await db_session.flush()
    db_session.add_all([PipelineReconciliationRule(
        pipeline_id=pipeline.id, pipeline_table_id=table.id,
        mode="auto", comparison_mode="count", enabled=True,
    ) for table in tables])
    run = PipelineRun(pipeline_id=pipeline.id, run_number=1, status=run_status,
                      triggered_by="schedule", total_tables=2)
    db_session.add(run)
    await db_session.flush()
    db_session.add(PipelineTableRun(run_id=run.id, pipeline_table_id=tables[0].id,
                                   source_table="READY", sink_table="READY", status="success"))
    if run_status == "partial_success":
        db_session.add(PipelineTableRun(run_id=run.id, pipeline_table_id=tables[2].id,
                                       source_table="FAILED", sink_table="FAILED", status="failed"))
    await db_session.flush()
    execute = AsyncMock(return_value=SimpleNamespace(status="MATCH"))
    monkeypatch.setattr(recon, "_run_one_rule", execute)

    rows = await recon.run_reconciliation(db_session, pipeline, ngay="2026-10-22",
                                         pipeline_run=run, flag_scheduled=True)

    assert len(rows) == 1
    assert execute.await_args.args[2].id == tables[0].id
