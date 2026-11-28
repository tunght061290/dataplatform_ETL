import asyncio,json
from types import SimpleNamespace
from unittest.mock import AsyncMock
import pytest
from sqlalchemy import select
from app.models.connection import Connection
from app.models.pipeline import Pipeline
from app.models.pipeline_run import PipelineRun
from app.models.pipeline_table import PipelineTable,PipelineTableRun
from orchestration.assets import _batch_transport_evidence as ev


def metric(n,job="j"):
    # Live counters carry the job that measured them (_merge_table_metrics).
    return {"rows_read":n,"rows_written":n,"source_attributed":True,"sink_attributed":True,"_metric_job_id":job}


def test_missing_or_ambiguous_metrics_never_infer_zero_or_share_an_ordinal():
    rows=[{"id":1,"sink_table":"A","sink_version":1,"seatunnel_job_id":None},
          {"id":2,"sink_table":"B","sink_version":1,"seatunnel_job_id":None}]
    unproven=ev.terminal_evidence(rows,{"A":{"rows_written":0,"sink_attributed":True}},"j")
    assert all(e["source_count"] is None and e["sink_count"] is None for e in unproven.values())
    result=ev.terminal_evidence(rows,{"A":{**metric(12),"ordinal":0}},"j")
    assert result["A"]["source_count"]==12
    assert result["B"]["source_count"] is None and result["B"]["measurement"]=="unavailable"
    assert ev.terminal_evidence(rows,{"A":metric(0)},"j")["A"]["source_count"]==0
    scoped=ev.terminal_evidence(rows,{"A":metric(12)},"j",scope={"B":{}})
    assert set(scoped)=={"B"} and scoped["B"]["source_count"] is None


@pytest.mark.asyncio
async def test_parallel_jobs_and_earlier_wave_evidence_survive_atomic_merge(db_session):
    c=Connection(name="durable_source",slug="durable_source",db_type="oracle",database_name="test")
    db_session.add(c);await db_session.flush()
    p=Pipeline(name="durable_batch",source_connection_id=c.id,pipeline_type="batch")
    db_session.add(p);await db_session.flush()
    run=PipelineRun(pipeline_id=p.id,run_number=1,status="running",triggered_by="schedule",run_metadata={"other":"keep"})
    db_session.add(run);await db_session.flush()
    tables=[PipelineTable(pipeline_id=p.id,source_table=n,sink_table=n,sink_version=1,ordinal=i) for i,n in enumerate(["A","B"])]
    db_session.add_all(tables);await db_session.flush()
    db_session.add_all([PipelineTableRun(run_id=run.id,pipeline_table_id=t.id,source_table=t.source_table,sink_table=t.sink_table,ordinal=t.ordinal,status="running") for t in tables])
    await db_session.commit()
    # Each table job persists its own scope, as _pipeline_run_db does.
    await asyncio.gather(ev.persist_terminal_evidence(str(run.id),"j1",{"a":metric(12,"j1")},scope={"a":{}}),
                         ev.persist_terminal_evidence(str(run.id),"j2",{"b":metric(0,"j2")},scope={"b":{}}))
    await db_session.refresh(run)
    assert run.run_metadata["other"]=="keep"
    saved=run.run_metadata["transport_reconciliation"]
    assert set(saved)=={"A","B"}
    assert saved["A"]["source_count"]==12 and saved["B"]["source_count"]==0
    assert saved["A"]["seatunnel_job_id"]=="j1"


@pytest.mark.asyncio
async def test_successful_lake_finalize_captures_counters_before_postmortem(monkeypatch):
    from app.core.config import settings
    from orchestration.assets import _pipeline_run_db as db
    from app.services.pipeline_postmortem_service import PipelinePostmortemService
    events=[]
    async def save(*a,**kw):events.append("persist")
    async def judge(*a,**kw):
        events.append("judge")
        return SimpleNamespace(aggregate_status="success")
    monkeypatch.setattr(settings,"USE_ICEBERG_SINK",True)
    monkeypatch.setattr(settings,"BATCH_PARTIAL_SUCCESS_ENABLED",True)
    monkeypatch.setattr(ev,"persist_terminal_evidence",save)
    monkeypatch.setattr(PipelinePostmortemService,"evaluate_run",judge)
    monkeypatch.setattr(db,"_lookup_pipeline_id",AsyncMock(return_value=None))
    result=await db.finalize_table_runs("run",seatunnel_job_id="j1",raw_terminal_status="success",error_message=None,total_rows_read=12,total_rows_written=12,started_ts=0,table_metrics={"A":metric(12)},scope_metrics={"A":metric(12)})
    assert result=="success"
    assert events==["persist","judge"]
