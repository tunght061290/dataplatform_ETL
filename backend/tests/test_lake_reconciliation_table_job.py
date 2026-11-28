from types import SimpleNamespace
from unittest.mock import AsyncMock
import pytest
from app.integrations.seatunnel_client import SeaTunnelClient
from app.services.reconciliation_service import _transport_probe_for_table_job

@pytest.mark.asyncio
@pytest.mark.parametrize('status,metrics,tables,expected',[
    ('FINISHED',{'rows_read':123,'rows_written':123},['TARGET'],(123,123)),
    ('FINISHED',{'rows_read':0,'rows_written':0},['TARGET'],(0,0)),
    ('FAILED',{'rows_read':123,'rows_written':123},['TARGET'],None),
    ('FINISHED',{'rows_written':123},['TARGET'],None),
    ('FINISHED',{'rows_read':123,'rows_written':123},['TARGET','OTHER'],None),
])
async def test_only_complete_unambiguous_job_counters_are_trusted(monkeypatch,status,metrics,tables,expected):
    get=AsyncMock(return_value={'status':status,'metrics':metrics,'table_metrics':{'target':{**metrics,'source_attributed':True,'sink_attributed':True}}})
    monkeypatch.setattr(SeaTunnelClient,'get_job_info',get)
    run=SimpleNamespace(run_metadata={'table_job_1':{'tables':tables,'seatunnel_job_id':'job1'}})
    result=await _transport_probe_for_table_job(run,SimpleNamespace(sink_table='TARGET'))
    assert result==expected
    if len(tables)>1:get.assert_not_awaited()

@pytest.mark.asyncio
async def test_missing_source_attribution_cannot_match_as_zero(monkeypatch):
    get=AsyncMock(return_value={'status':'FINISHED','metrics':{'rows_read':0,'rows_written':0},'table_metrics':{'target':{'rows_read':0,'rows_written':0,'source_attributed':False,'sink_attributed':True}}})
    monkeypatch.setattr(SeaTunnelClient,'get_job_info',get)
    run=SimpleNamespace(run_metadata={'table_job_1':{'tables':['TARGET'],'seatunnel_job_id':'job1'}})
    assert await _transport_probe_for_table_job(run,SimpleNamespace(sink_table='TARGET')) is None

@pytest.mark.asyncio
async def test_legacy_job_id_uses_table_counters_not_job_aggregate(monkeypatch):
    get=AsyncMock(return_value={'status':'FINISHED','metrics':{'rows_read':99999,'rows_written':99999},'table_metrics':{'target':{'rows_read':12,'rows_written':12,'source_attributed':True,'sink_attributed':True}}})
    monkeypatch.setattr(SeaTunnelClient,'get_job_info',get)
    run=SimpleNamespace(run_metadata={})
    assert await _transport_probe_for_table_job(run,SimpleNamespace(sink_table='TARGET'),job_id='legacy1')==(12,12)
    get.assert_awaited_once_with('legacy1')
