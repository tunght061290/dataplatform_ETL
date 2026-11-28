from types import SimpleNamespace
from unittest.mock import AsyncMock
import pytest
from app.services import reconciliation_service as r


def test_frozen_month_window_does_not_use_today_or_new_cursor():
    run=SimpleNamespace(run_metadata={"ingest_windows":{"TARGET":{"lo":"20260901","hi":"20260901","lower_inclusive":True}}})
    pt=SimpleNamespace(sync_mode="incremental",sink_table="TARGET",watermark_column="KY_CUOC")
    assert r._published_window_condition(run,pt)=="`KY_CUOC` >= 20260901 AND `KY_CUOC` <= 20260901"


@pytest.mark.asyncio
@pytest.mark.parametrize("physical,expected",[(123,"MATCH"),(122,"UNMATCH")])
async def test_counter_match_still_checks_real_published_period(monkeypatch,physical,expected):
    run=SimpleNamespace(id="run1",run_metadata={"ingest_windows":{"TARGET":{"lo":"20260901","hi":"20260901","lower_inclusive":True}}})
    pt=SimpleNamespace(sync_mode="incremental",sink_table="TARGET",watermark_column="KY_CUOC")
    pipe=SimpleNamespace(pipeline_type="batch")
    rule=SimpleNamespace(mode="auto",comparison_mode="count")
    monkeypatch.setattr(r,"_target_refresh_state",AsyncMock(return_value="ready"))
    run.run_metadata["transport_reconciliation"]={"TARGET":{"status":"success","source_count":123,"sink_count":123,"source_attributed":True,"sink_attributed":True}}
    from app.integrations.seatunnel_client import SeaTunnelClient
    expired=AsyncMock(side_effect=AssertionError("Engine history has expired"))
    monkeypatch.setattr(SeaTunnelClient,"get_job_info",expired)
    source=AsyncMock(side_effect=AssertionError("Must not requery Oracle"))
    target=AsyncMock(return_value=r._Probe(physical))
    write=AsyncMock(side_effect=lambda *args,**kw:SimpleNamespace(**kw))
    monkeypatch.setattr(r,"_probe_source",source)
    monkeypatch.setattr(r,"_probe_dest",target)
    monkeypatch.setattr(r,"_write_log",write)
    row=await r._run_one_rule(None,pipe,pt,rule,ngay="2026-10-22",pipeline_run=run,flag_scheduled=True,flag_backfill=False)
    assert row.status==expected
    assert row.comparison_mode=="published_window_count"
    assert row.evidence["source_read"]==123
    assert row.evidence["target_count"]==physical
    assert "20260901" in target.await_args.args[2]
    source.assert_not_awaited()
    expired.assert_not_awaited()


def test_reject_invalid_or_incomplete_window_instead_of_counting_whole_table():
    pt=SimpleNamespace(sync_mode="incremental",sink_table="TARGET",watermark_column="KY_CUOC")
    assert r._published_window_condition(SimpleNamespace(run_metadata={}),pt) is None
    run=SimpleNamespace(run_metadata={"ingest_windows":{"TARGET":{"lo":"0 OR 1=1","hi":"20260901"}}})
    with pytest.raises(RuntimeError):r._published_window_condition(run,pt)


@pytest.mark.asyncio
async def test_missing_old_counters_cannot_fall_back_to_zero_zero_on_today(monkeypatch):
    run=SimpleNamespace(id="old_run",run_metadata={"ingest_windows":{"TARGET":{"lo":"20260901","hi":"20260901","lower_inclusive":True}}})
    pt=SimpleNamespace(sync_mode="incremental",sink_table="TARGET",watermark_column="KY_CUOC")
    pipe=SimpleNamespace(pipeline_type="batch",id="pipeline")
    rule=SimpleNamespace(mode="auto",comparison_mode="count",id="rule")
    monkeypatch.setattr(r,"_target_refresh_state",AsyncMock(return_value="ready"))
    monkeypatch.setattr(r,"_transport_probe_for_run",lambda *a:None)
    if hasattr(r,"_transport_probe_for_table_job"):
        monkeypatch.setattr(r,"_transport_probe_for_table_job",AsyncMock(return_value=None))
    source=AsyncMock(return_value=r._Probe(0))
    monkeypatch.setattr(r,"_probe_source",source)
    monkeypatch.setattr(r,"_is_small_source_table",AsyncMock(return_value=True))
    monkeypatch.setattr(r,"_write_log",AsyncMock(side_effect=lambda *args,**kw:SimpleNamespace(**kw)))
    session=SimpleNamespace(scalar=AsyncMock(return_value=None))
    pt.id=__import__("uuid").uuid4()
    result=await r._run_one_rule(session,pipe,pt,rule,ngay="2026-10-22",pipeline_run=run,flag_scheduled=True,flag_backfill=False)
    assert result.status=="ERROR"
    assert result.err.startswith("TransportEvidenceUnavailable:")
    source.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("table_mode",["full_load",None])
@pytest.mark.parametrize("physical,expected",[(66340876,"MATCH"),(66342452,"UNMATCH"),(66340875,"UNMATCH")])
async def test_large_full_load_counts_serving_table_even_when_transport_matches(monkeypatch,table_mode,physical,expected):
    run=SimpleNamespace(id="run1",run_metadata={"ingest_windows":{"TARGET":{"mode":"full_load"}},"transport_reconciliation":{"TARGET":{
        "status":"success","source_count":66340876,"sink_count":66340876,
        "source_attributed":True,"sink_attributed":True}}})
    pt=SimpleNamespace(sync_mode=table_mode,sink_table="TARGET",watermark_column=None)
    pipe=SimpleNamespace(pipeline_type="batch",sync_mode="full_load")
    rule=SimpleNamespace(mode="auto",comparison_mode="count")
    monkeypatch.setattr(r,"_target_refresh_state",AsyncMock(return_value="ready"))
    size=AsyncMock(side_effect=AssertionError("Published-target check must not depend on source size"))
    source=AsyncMock(side_effect=AssertionError("Must not requery Oracle"))
    target=AsyncMock(return_value=r._Probe(physical))
    monkeypatch.setattr(r,"_is_small_source_table",size)
    monkeypatch.setattr(r,"_probe_source",source)
    monkeypatch.setattr(r,"_probe_dest",target)
    monkeypatch.setattr(r,"_write_log",AsyncMock(side_effect=lambda *args,**kw:SimpleNamespace(**kw)))
    result=await r._run_one_rule(None,pipe,pt,rule,ngay="2026-10-22",pipeline_run=run,flag_scheduled=True,flag_backfill=False)
    assert result.status==expected
    assert result.comparison_mode=="published_target_count"
    assert result.evidence["source_read"]==66340876
    assert result.evidence["sink_written"]==66340876
    assert result.evidence["target_count"]==physical
    assert target.await_args.args[2]=="1=1"
    source.assert_not_awaited()
    size.assert_not_awaited()




def _transport_run(extra=None):
    meta = {"ingest_windows": {"TARGET": {"mode": "full_load"}}, "transport_reconciliation": {"TARGET": {
        "status": "success", "source_count": 10638, "sink_count": 10638,
        "source_attributed": True, "sink_attributed": True}}}
    meta.update(extra or {})
    return SimpleNamespace(id="run1", run_metadata=meta)


async def _judge(monkeypatch, run, session, sync_mode="full_load"):
    pt = SimpleNamespace(id="pt1", sync_mode=sync_mode, sink_table="TARGET", watermark_column="DAY_KEY")
    pipe = SimpleNamespace(pipeline_type="batch", sync_mode=sync_mode)
    rule = SimpleNamespace(mode="auto", comparison_mode="count")
    monkeypatch.setattr(r, "_target_refresh_state", AsyncMock(return_value="ready"))
    live = AsyncMock(side_effect=AssertionError("Counting the target now would see later writers"))
    monkeypatch.setattr(r, "_probe_dest", live)
    monkeypatch.setattr(r, "_probe_source", AsyncMock(side_effect=AssertionError("Must not requery Oracle")))
    monkeypatch.setattr(r, "_write_log", AsyncMock(side_effect=lambda *args, **kw: SimpleNamespace(**kw)))
    return await r._run_one_rule(session, pipe, pt, rule, ngay="2026-10-30", pipeline_run=run,
                                 flag_scheduled=True, flag_backfill=False)


@pytest.mark.asyncio
async def test_full_load_is_judged_on_the_count_it_published_not_on_later_writes(monkeypatch):
    # 30/10/2026: another writer added 74 rows after the 08:15 load; the load itself was complete.
    session = SimpleNamespace(scalar=AsyncMock(return_value=10638))
    row = await _judge(monkeypatch, _transport_run(), session)
    assert row.status == "MATCH"
    assert row.comparison_mode == "publish_time_target_count"
    assert row.evidence["target_count"] == 10638
    assert row.evidence["target_count_origin"] == "batch_publish_intents.validated_rows"


@pytest.mark.asyncio
async def test_a_range_is_judged_on_the_rows_its_publish_inserted(monkeypatch):
    run = _transport_run({
        "ingest_windows": {"TARGET": {"mode": "incremental", "lo": "20261027", "hi": "20261028"}},
        "range_replace_result_1": {"published": {"TARGET": {"inserted": 10638, "deleted": 5}}},
    })
    row = await _judge(monkeypatch, run, SimpleNamespace(scalar=AsyncMock(return_value=None)), "incremental")
    assert row.status == "MATCH"
    assert row.evidence["target_count_origin"] == "range_replace_result.inserted"


@pytest.mark.asyncio
async def test_a_short_publish_is_still_a_mismatch(monkeypatch):
    session = SimpleNamespace(scalar=AsyncMock(return_value=10600))
    row = await _judge(monkeypatch, _transport_run(), session)
    assert row.status == "UNMATCH"
    assert row.evidence["target_count"] == 10600
