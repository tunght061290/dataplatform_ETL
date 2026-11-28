from datetime import datetime
import pytest
from app.modules.pipeline.readiness_service import _completed_flag_rows

@pytest.mark.parametrize('rows,columns,expected',[
    ([],['ETL_ENDTIME'],0),
    ([(None,)],['ETL_ENDTIME'],0),
    ([(None,),(None,)],['ETL_ENDTIME'],0),
    ([(None,),(datetime(2026,10,22,12,29),)],['ETL_ENDTIME'],1),
    ([('JOB','20261021',None)],['PROCESSOR','DAY_KEY','etl_endtime'],0),
    ([('JOB','20261021',datetime(2026,10,22))],['PROCESSOR','DAY_KEY','etl_endtime'],1),
    ([(1,)],['ready'],1),
    ([(1,)],[],1),
])
def test_only_completed_etl_flags_release_the_table(rows,columns,expected):
    assert _completed_flag_rows(rows,columns)==expected


@pytest.mark.parametrize('batches,expected',[
    ([[(None,)],[]],0),
    ([[(None,)],[(datetime(2026,10,22,12,29),)]],1),
])
def test_oracle_probe_skips_in_progress_flag_and_checks_later_rows(monkeypatch,batches,expected):
    import sys,types
    from types import SimpleNamespace
    from app.modules.pipeline import readiness_service as r
    import app.core.oracle_client as oc
    class Cursor:
        description=[('ETL_ENDTIME',)]
        def __enter__(self):return self
        def __exit__(self,*args):pass
        def execute(self,sql):pass
        def fetchmany(self,n):return batches.pop(0) if batches else []
    class Db:
        def cursor(self):return Cursor()
        def close(self):pass
    monkeypatch.setitem(sys.modules,'oracledb',types.SimpleNamespace(connect=lambda **kw:Db()))
    monkeypatch.setattr(oc,'ensure_thick_mode',lambda:None)
    conn=SimpleNamespace(username='u',host='h',port=1521,database_name='db')
    assert r._probe_oracle_sync(conn,'pw','SELECT ETL_ENDTIME FROM LOG')==expected
