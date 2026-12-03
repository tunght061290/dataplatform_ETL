"""Batch init correctness contracts. No source DB, sink jobs or DB fixtures."""
import asyncio
import json
import sqlite3
import threading
import time
from datetime import datetime, timezone, timedelta
from types import SimpleNamespace as S
from unittest.mock import patch, AsyncMock

import pytest
from app.core.exceptions import ValidationException
from app.services.codegen import seatunnel_generator as g, split_bounds as sb, numeric_profile as np
from app.services.codegen.source_columns import _checked_columns
from app.services import catalog_crawler as cc
from tests.test_pipeline_codegen import _mk_pipe, _bounds_conn
from tests.test_pipeline_codegen import _bounds_table as _codegen_bounds_table


def _bounds_table(**overrides):
    # Every test here exercises the range/bound split. On the Iceberg lake a
    # full load reads as one query (one DROP_DATA writer per target), so the
    # split is exercised on an append table, with no watermark predicate so
    # the generated SQL stays the one these contracts were written against.
    overrides.setdefault("sync_mode", "incremental")
    return _codegen_bounds_table(**overrides)

KEY = ("CSS", "PHANGIAO_KH")
COLS = [{"name": "ID", "data_type": "NUMBER(38,0)", "nullable": False,
         "is_primary_key": True, "is_indexed": True}]


def config(columns=None, table=None, bounds=None, extra=None, db_type="oracle"):
    conn = _bounds_conn()
    conn.db_type = db_type
    conn.extra = extra or {}
    pipe = _mk_pipe("REGRESSION_ONLY", src_id=None, parallelism=8)
    table = table or _bounds_table(partition_column="ID", reader_parallelism=8)
    return json.loads(g.generate_seatunnel_hocon_for_tables(
        pipe, conn, [table],
        columns_by_table={KEY: COLS if columns is None else columns},
        row_count_by_table={KEY: 400_000_000}, split_bounds_by_table=bounds,
    ))


def test_actual_connector_overshoot_cannot_overlap_tail():
    cfg = config(bounds={KEY: {"ID": ("1", "97")}})
    db = sqlite3.connect(":memory:")
    db.execute("ATTACH DATABASE ':memory:' AS CSS")
    db.execute("CREATE TABLE CSS.PHANGIAO_KH (ID INTEGER)")
    values = [None, -1, 1, 14, 15, 97, 98, 98, 99, 120]
    db.executemany("INSERT INTO CSS.PHANGIAO_KH VALUES (?)", [(v,) for v in values])
    result = []
    # Actual installed JAR's intervals recorded during reaudit, including 98.
    for lo, hi in [(1,14), (15,28), (29,42), (43,56), (57,70), (71,84), (85,98)]:
        result += db.execute(f"SELECT ID FROM ({cfg['source'][0]['query']}) WHERE ID>=? AND ID<=?", (lo,hi)).fetchall()
    result += db.execute(cfg["source"][1]["query"]).fetchall()
    from collections import Counter
    assert Counter(result) == Counter((v,) for v in values)
    db.close()


@pytest.mark.parametrize("nullable", ["missing", None, True, False])
def test_unknown_nullability_in_discovery_including_all_null_fallback(nullable):
    col = {"name": "ID", "data_type": "BIGINT"}
    if nullable != "missing":
        col["nullable"] = nullable
    cfg = config(columns=[col], extra={"batch_allow_bound_discovery": True})
    if nullable is False:
        assert len(cfg["source"]) == 1
    else:
        assert len(cfg["source"]) == 2
        assert "ID IS NOT NULL" in cfg["source"][0]["query"]
        assert "ID IS NULL" in cfg["source"][1]["query"]
    assert sum(s["parallelism"] for s in cfg["source"]) == 8


def test_no_stats_default_cannot_invoke_jdbc_minmax():
    cfg = config()
    assert len(cfg["source"]) == 1
    assert cfg["source"][0]["parallelism"] == 1
    assert "partition_column" not in cfg["source"][0]
    assert "WHERE" not in cfg["source"][0]["query"]


@pytest.mark.parametrize("dtype", ["DECIMAL(20,0)", "NUMERIC(20,0)", "BIGINT UNSIGNED"])
@pytest.mark.parametrize("kind", ["mysql", "postgresql", "sqlserver"])
def test_scale_zero_types_and_explicit_bounds(dtype, kind):
    cfg = config(columns=[{"name":"ID", "data_type":dtype, "nullable":False}],
                 db_type=kind, bounds={KEY:{"ID":("0","97")}})
    assert cfg["source"][0]["partition_column"] == "ID"


def test_projection_missing_override_key_fails_before_submission():
    with pytest.raises(ValidationException, match="mapping"):
        config(table=_bounds_table(partition_column="ID", field_mappings=[{"source":"PAYLOAD"}]))


def test_automatic_key_is_chosen_from_projected_columns_only():
    cfg = config(table=_bounds_table(field_mappings=[{"source":"PAYLOAD"}]),
                 columns=COLS + [{"name":"PAYLOAD","data_type":"VARCHAR2(80)"}],
                 bounds={KEY:{"ID":("0","97")}})
    assert "partition_column" not in cfg["source"][0]


def test_mapped_oracle_split_key_retains_profile_cast():
    table=_bounds_table(partition_column="ID",field_mappings=[{"source":"ID"}],
                        numeric_profile={"columns":{"ID":{"p":38,"s":0}}})
    cfg=config(table=table,columns=[{"name":"ID","data_type":"NUMBER","nullable":False}],
               bounds={KEY:{"ID":("0","97")}})
    assert 'CAST(src.' in cfg["source"][0]["query"]
    assert 'NUMBER(38,0)' in cfg["source"][0]["query"]


def test_wide_number_domain_uses_exact_predicates_without_java_stride():
    hi = "9" * 38
    cfg = config(bounds={KEY:{"ID":("0",hi)}})
    assert len(cfg["source"]) == 8
    assert all("partition_column" not in s for s in cfg["source"])
    import re
    spans = [tuple(map(int,re.search(r"ID >= (\d+) AND ID <= (\d+)", s["query"]).groups()))
             for s in cfg["source"][:-1]]
    assert spans[0][0] == 0 and spans[-1][1] == int(hi)
    assert all(a[1]+1 == b[0] for a,b in zip(spans,spans[1:]))


def test_opt_in_cannot_enable_overflow_prone_discovery():
    cfg=config(extra={"batch_allow_bound_discovery":True})
    assert "partition_column" not in cfg["source"][0]
    assert len(cfg["source"]) == 1


def test_large_absolute_bounds_remain_exact_strings_through_hocon():
    lower=str(10**37+1)
    upper=str(10**37+97)
    cfg=config(bounds={KEY:{"ID":(lower,upper)}})
    assert cfg["source"][0]["partition_lower_bound"] == lower
    assert cfg["source"][0]["partition_upper_bound"] == upper


def test_connector_split_granularity_cannot_round_stride_down():
    cfg=config(table=_bounds_table(partition_column="ID",partition_splits=1000,reader_parallelism=8),
               bounds={KEY:{"ID":("0","1000")}})
    assert cfg["source"][0]["partition_num"] == 128


def test_multiple_discovery_vertices_admit_independent_sessions():
    conn=_bounds_conn(); conn.max_pool_size=10
    pipe=_mk_pipe("REGRESSION_ONLY",src_id=None,parallelism=4)
    tables=[_bounds_table(source_table=f"T{i}",partition_column="ID") for i in range(2)]
    columns={(t.source_schema,t.source_table):[{"name":"ID","data_type":"INT","nullable":False}] for t in tables}
    assert len(g.generate_seatunnel_waves(pipe,conn,tables,columns_by_table=columns)) == 1
    conn.max_pool_size=9
    assert len(g.generate_seatunnel_waves(pipe,conn,tables,columns_by_table=columns)) == 2


@pytest.mark.parametrize("lo,hi", [("NaN","9"),("0","Infinity"),("0.1","8"),("9","0"),("0","1e100000")])
def test_invalid_bounds_fail_before_sql(lo,hi):
    with pytest.raises(ValidationException):
        config(bounds={KEY:{"ID":(lo,hi)}})


def test_discrete_unknown_null_single_reader_and_equivalent_literals():
    conn = _bounds_conn(); conn.extra = {}
    table = _bounds_table(partition_column="ID", reader_parallelism=1)
    pipe = _mk_pipe("REGRESSION_ONLY", src_id=None, parallelism=1)
    cfg = json.loads(g.generate_seatunnel_hocon_for_tables(pipe,conn,[table],
        partition_values_by_table={KEY:["1","01","2"]}))
    assert len(cfg["source"]) == 1
    assert "ID IS NULL" in cfg["source"][0]["query"]
    assert g.estimate_table_readers(table,pipe,conn,cached_columns=None,row_count_est=0,
                                  discrete_values=["1","01","2"]) == 1


def test_wave_has_no_phantom_discovery_session():
    conn = _bounds_conn(); conn.max_pool_size=4; conn.extra={}
    pipe = _mk_pipe("REGRESSION_ONLY",src_id=None,parallelism=1)
    tables=[_bounds_table(source_table=f"T{i}",reader_parallelism=1) for i in range(4)]
    assert len(g.generate_seatunnel_waves(pipe,conn,tables)) == 1


def test_disabled_pk_cannot_override_healthy_index():
    cols = [{**COLS[0],"is_indexed":False}, {**COLS[0],"name":"SAFE_ID","is_primary_key":False}]
    assert g.pick_split_strategy(_bounds_table(),cols,None,row_count_est=400_000_000,reader_limit=4)[1] == "SAFE_ID"


def test_old_index_flags_are_unknown_until_refreshed():
    assert _checked_columns(COLS,"oracle")[0]["is_indexed"] is False
    for age, expected in [(0,True),(25,False)]:
        col = {**COLS[0],"index_health":"verified",
               "index_checked_at":(datetime.now(timezone.utc)-timedelta(hours=age)).isoformat()}
        assert _checked_columns([col],"oracle")[0]["is_indexed"] is expected
    assert COLS[0]["is_indexed"] is True  # no mutation of ORM cache JSON


def test_failed_unusable_scan_is_unknown_and_closes_cursor():
    closed=[]
    class Cursor:
        def execute(self,*args): raise RuntimeError("denied")
        def close(self): closed.append(True)
    db=S(cursor=lambda:Cursor())
    assert cc._oracle_unusable_indexes(db) is None
    assert cc._oracle_unusable_indexes(db) is None
    assert len(closed)==1


def test_unchanged_ddl_still_refreshes_index_health():
    now=datetime.now(timezone.utc)
    class Cursor:
        def execute(self,sql,*args): self.sql=sql
        def fetchall(self): return [("T",400_000_000,2000)] if "all_tables" in self.sql else [("T",now)]
        def close(self): pass
    with patch.object(cc,"_oracle_schema_indexes",return_value=[]), patch.object(cc,"_oracle_fetch_columns_for_tables") as full:
        records,touch=cc._fetch_oracle_one_schema_incremental(S(cursor=lambda:Cursor()),"CSS",False,"'SYS'",{"T":now})
    assert not records and not full.called
    assert touch[0]["index_columns"] == []
    assert touch[0]["index_health"] == "verified"


def test_bounds_exact_pair_chunking_and_fetch_batches():
    calls=[]; closed=[]
    class Cursor:
        def execute(self,sql,binds): calls.append((sql,binds))
        def fetchmany(self,n): return []
        def close(self): pass
    db=S(cursor=lambda:Cursor(),close=lambda:closed.append(True))
    with patch.object(np,"_connect_oracle_sync",return_value=db):
        sb._fetch_oracle_bounds_sync({}, {(f"S{i}",f"T{i}") for i in range(1001)})
    assert [len(b)//2 for _,b in calls] == [900,101]
    assert all("s.owner = :o0 AND s.table_name = :t0" in q for q,_ in calls)
    assert closed == [True]


@pytest.mark.asyncio
async def test_total_deadline_stops_batches_and_closes_before_fallback(monkeypatch):
    executed=[]; closed=threading.Event()
    class Cursor:
        def execute(self,*args): executed.append(time.monotonic()); time.sleep(.025)
        def fetchmany(self,n): time.sleep(.025); return []
        def close(self): pass
    db=S(cursor=lambda:Cursor(),close=closed.set,cancel=lambda:None)
    monkeypatch.setattr(sb,"_BOUNDS_TIMEOUT_SEC",.04)
    monkeypatch.setattr(sb,"_IN_LIST_LIMIT",1)
    monkeypatch.setattr(np,"conn_params_from_connection",lambda _: {})
    monkeypatch.setattr(np,"_connect_oracle_sync",lambda _: db)
    result=await sb.fetch_split_bounds(S(db_type="oracle"),[_bounds_table(source_table=f"T{i}") for i in range(3)])
    assert result == {} and closed.is_set() and len(executed)==1


@pytest.mark.asyncio
async def test_unconfirmed_cleanup_blocks_fallback_and_next_probe(monkeypatch):
    closed=threading.Event()
    release=threading.Event()
    def slow_connect(_):
        release.wait()
        return S(close=closed.set)
    monkeypatch.setattr(sb,"_BOUNDS_TIMEOUT_SEC",.1)
    monkeypatch.setattr(sb,"_CLEANUP_TIMEOUT_SEC",.01)
    monkeypatch.setattr(np,"conn_params_from_connection",lambda _: {})
    monkeypatch.setattr(np,"_connect_oracle_sync",slow_connect)
    source=S(db_type="oracle",id="blocked-probe")
    try:
        with pytest.raises(ValidationException,match="Không xác nhận"):
            await sb.fetch_split_bounds(source,[_bounds_table()])
        with pytest.raises(ValidationException,match="chưa đóng"):
            await sb.fetch_split_bounds(source,[_bounds_table()])
    finally:
        release.set()
    await asyncio.to_thread(closed.wait,1)
    assert closed.is_set()


@pytest.mark.asyncio
async def test_driver_close_failure_cannot_be_treated_as_missing_statistics(monkeypatch):
    class Cursor:
        def execute(self,*args): pass
        def fetchmany(self,n): return []
        def close(self): pass
    def bad_close(): raise RuntimeError("close failed")
    monkeypatch.setattr(np,"conn_params_from_connection",lambda _: {})
    monkeypatch.setattr(np,"_connect_oracle_sync",lambda _: S(cursor=lambda:Cursor(),close=bad_close))
    with pytest.raises(ValidationException,match="Đóng kết nối"):
        await sb.fetch_split_bounds(S(db_type="oracle",id="close-failure"),[_bounds_table()])


@pytest.mark.asyncio
async def test_mysql_crawler_named_database_uses_actual_driver_binding(monkeypatch):
    import aiomysql
    driver=aiomysql.cursors.Cursor(S(loop=asyncio.get_running_loop(),escape=repr))
    queries=[]
    class Cursor:
        async def __aenter__(self): return self
        async def __aexit__(self,*args): pass
        async def execute(self,sql,params): queries.append(driver.mogrify(sql,params))
        async def fetchall(self):
            if len(queries)==1: return [{"schema_name":"shop","table_name":"orders","row_count_est":10,"size_bytes_est":100}]
            if len(queries)==2: return [{"schema_name":"shop","table_name":"orders","col_name":"id","data_type":"bigint","is_nullable":"NO","column_key":"PRI"}]
            return [{"schema_name":"shop","table_name":"orders","col_name":"id"}]
    monkeypatch.setattr(aiomysql,"connect",AsyncMock(return_value=S(cursor=lambda _:Cursor(),close=lambda:None)))
    monkeypatch.setattr(cc,"decrypt_password",lambda *_:"fake")
    conn=_bounds_conn(); conn.db_type="mysql"; conn.database_name="shop"; conn.crawl_filter={}
    batches=[b async for b in cc.crawl_mysql(conn)]
    assert batches[0][0][0]["columns"][0]["is_indexed"] is True
    assert "table_schema = 'shop'" in queries[2]


@pytest.mark.asyncio
async def test_jdbc_oracle_refreshes_unchanged_index_flags(monkeypatch):
    now=datetime.now(timezone.utc).replace(microsecond=0)
    response={"tables":{"rows":[["CSS","T",400_000_000,2]]},
              "ddl":{"rows":[["CSS","T",now.strftime("%Y-%m-%d %H:%M:%S")]]},
              "index_health_bad":{"rows":[["CSS","BAD"]]},
              "index_health_columns":{"rows":[["CSS","T","ID","CSS","BAD"],["CSS","T","SAFE","CSS","GOOD"]]}}
    probe=AsyncMock(return_value=response)
    monkeypatch.setattr(cc,"_jdbc_query_multi",probe)
    monkeypatch.setattr(cc,"decrypt_password",lambda *_:"fake")
    conn=_bounds_conn(); conn.crawl_filter={}
    result=[b async for b in cc._crawl_oracle_jdbc_incremental(conn,{("CSS","T"):now})]
    assert probe.await_count == 1
    assert result[0][0] == []
    assert result[0][2][0]["index_columns"] == ["SAFE"]


@pytest.mark.asyncio
async def test_catalog_touch_persists_health_without_changing_type():
    from app.repositories.catalog_repository import SourceTableCacheRepository
    from uuid import uuid4
    ident,connection=uuid4(),uuid4()
    original={"name":"ID","data_type":"NUMBER(38,10)","nullable":True,"is_indexed":True}
    session=S(execute=AsyncMock(side_effect=[None,S(all=lambda:[(ident,"CSS","T",[original])]),None]),flush=AsyncMock())
    await SourceTableCacheRepository(session).touch_pairs_with_stats(connection,[
        {"schema_name":"CSS","table_name":"T","index_columns":[],"index_health":"verified",
         "index_checked_at":datetime.now(timezone.utc).isoformat()}])
    written=session.execute.call_args_list[-1].args[1][0]["index_columns_json"][0]
    assert written["is_indexed"] is False and written["data_type"] == "NUMBER(38,10)"
    assert written["nullable"] is True and original["is_indexed"] is True


@pytest.mark.asyncio
async def test_frequent_crawl_does_not_rewrite_unchanged_column_json():
    from app.repositories.catalog_repository import SourceTableCacheRepository
    from uuid import uuid4
    now=datetime.now(timezone.utc).isoformat()
    col={**COLS[0],"index_health":"verified","index_checked_at":now}
    session=S(execute=AsyncMock(side_effect=[None,S(all=lambda:[(uuid4(),"CSS","T",[col])])]),flush=AsyncMock())
    await SourceTableCacheRepository(session).touch_pairs_with_stats(uuid4(),[
        {"schema_name":"CSS","table_name":"T","index_columns":["ID"],"index_health":"verified","index_checked_at":now}])
    assert session.execute.await_count == 2  # stats update + bounded cache read
