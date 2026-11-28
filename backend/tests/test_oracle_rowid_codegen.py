"""Physical ROWID plans reuse the bounded table job without changing its rows."""
from __future__ import annotations

import json

import pytest

from app.core.config import settings
from app.core.exceptions import ValidationException
from app.services.codegen import oracle_rowid as rowid
from app.services.codegen import seatunnel_generator as gen
from orchestration.assets import _source_session_gate as gate
from uuid import uuid4

from app.models.connection import Connection
from app.models.pipeline import Pipeline
from app.models.pipeline_table import PipelineTable


def _conn() -> Connection:
    return Connection(
        name="bss", slug="bss", db_type="oracle", host="h", port=1521,
        database_name="PDB", username="report_td",
        encrypted_password=b"x", password_iv=b"x", ssl_enabled=False,
        conn_timeout=10, max_pool_size=20, roles=["source"],
        last_test_status="untested", extra=None,
    )


def _pipe(partition_column: str | None = None, parallelism: int = 1) -> Pipeline:
    return Pipeline(
        name="bss", description=None, source_connection_id=uuid4(),
        source_schema="REPORT", source_table="T", sink_database="raw",
        sink_schema=None, sink_table="BSS_T", sync_mode="full_load",
        watermark_column=None, field_mappings=[], where_filter=None,
        batch_size=5000, partition_column=partition_column, parallelism=parallelism,
        error_handling="abort_job", schedule_type="manual", cron_expression=None,
        retry_count=0, retry_interval_minutes=5, status="draft", version=1,
    )


def _tables(n: int) -> list[PipelineTable]:
    return [
        PipelineTable(
            source_schema="REPORT", source_table=f"T{i}", sink_table=f"BSS_T{i}",
            field_mappings=[], where_filter=None, sync_mode="full_load",
            delete_handling="none", ordinal=i,
        )
        for i in range(n)
    ]


def _columns(tables: list[PipelineTable]) -> dict:
    cols = [
        {"name": "ID", "data_type": "NUMBER(10,0)", "nullable": "N"},
        {"name": "FLAG", "data_type": "NUMBER(1,0)", "nullable": "Y"},
    ]
    return {(t.source_schema, t.source_table): cols for t in tables}


BOUND_A = "ACZNhUAAOAAHvO4AAA"
BOUND_B = "ACZNhUAAOAAHvgAAAA"


def _plan(table, slices=None, *, reader_limit=2):
    if slices is None:
        slices = [
            rowid.PhysicalSlice(label="p:0", rows=100, scope_kind="partition", scope_name="P$Mixed", upper=BOUND_A),
            rowid.PhysicalSlice(label="p:1", rows=100, scope_kind="partition", scope_name="P$Mixed", lower=BOUND_A, upper=BOUND_B),
            rowid.PhysicalSlice(label="p:2", rows=100, scope_kind="partition", scope_name="P$Mixed", lower=BOUND_B),
        ]
    return rowid.OracleRowidPlan(
        schema=table.source_schema or "", table=table.source_table,
        slices=slices, topology={}, reader_limit=reader_limit,
    )


def _render(table, plan, *, pipe=None, conn=None, columns=None, **kw):
    return gen.generate_seatunnel_hocon_for_tables(
        pipe or _pipe(parallelism=8), conn or _conn(), [table],
        use_iceberg=kw.pop("use_iceberg", True),
        columns_by_table=columns if columns is not None else _columns([table]),
        partition_values_by_table={(table.source_schema or "", table.source_table): plan},
        **kw,
    )


def test_ranges_cover_open_edges_once_and_keep_projection():
    [table] = _tables(1)
    plan = _plan(table)
    doc = json.loads(_render(table, plan))
    queries = [source["query"] for source in doc["source"]]
    joined = " UNION ALL ".join(queries)
    assert len(queries) == 2
    assert joined.count('FROM "REPORT"."T0" PARTITION ("P$Mixed") src') == 3
    assert joined.count(f"CHARTOROWID('{BOUND_A}')") == 2
    assert joined.count(f"CHARTOROWID('{BOUND_B}')") == 2
    # Upper bounds are exclusive and lower bounds inclusive. There is no
    # separate numeric tail or NULL source duplicating either open edge.
    assert joined.count("src.ROWID >=") == 2
    assert joined.count("src.ROWID <") == 2
    assert "src.ROWID <=" not in joined
    assert "ROWID IS NULL" not in joined
    assert all('src."ID"' in query and 'src."FLAG"' in query for query in queries)
    assert all("src.*" not in query for query in queries)


@pytest.mark.parametrize("kind,name,suffix", [
    ("table", None, ""),
    ("partition", "P$Mixed", ' PARTITION ("P$Mixed")'),
    ("subpartition", "SP_2026", ' SUBPARTITION ("SP_2026")'),
])
def test_native_scope_and_mapping_without_cache_still_share_src_alias(kind, name, suffix):
    [table] = _tables(1)
    table.source_schema = "MixedOwner"
    table.source_table = "MixedTable"
    table.field_mappings = [{"source": "ID"}]
    piece = rowid.PhysicalSlice(label="leaf", rows=10, scope_kind=kind, scope_name=name, upper=BOUND_A)
    plan = _plan(table, [piece], reader_limit=1)
    [source] = json.loads(_render(table, plan, columns={}))['source']
    assert source["query"].startswith(f'SELECT /*+ NO_INDEX(src) */ ID FROM "MixedOwner"."MixedTable"{suffix} src WHERE ')
    assert f"src.ROWID < CHARTOROWID('{BOUND_A}')" in source["query"]


def test_actual_width_respects_baseline_limit_even_with_many_small_slices():
    [table] = _tables(1)
    slices = [
        rowid.PhysicalSlice(label=f"p:{i:02d}", rows=100, scope_kind="partition", scope_name=f"P{i}")
        for i in range(16)
    ]
    plan = _plan(table, slices, reader_limit=2)
    pipe = _pipe(partition_column="ID", parallelism=8)
    table.partition_column = "ID"
    table.partition_splits = 128
    table.partition_values = "oracle:list"
    hocon = _render(table, plan, pipe=pipe)
    doc = json.loads(hocon)
    estimated = gen.estimate_table_readers(
        table, pipe, _conn(), cached_columns=_columns([table])[("REPORT", "T0")],
        row_count_est=20_000_000, discrete_values=plan,
    )
    assert estimated == len(doc["source"]) == gate.wave_session_need(hocon) == 2
    assert plan.to_metadata(8)["reader_count"] == estimated
    assert all(source["parallelism"] == 1 for source in doc["source"])
    assert all("partition_column" not in source for source in doc["source"])
    assert all("_tail" not in source["result_table_name"] and "_null" not in source["result_table_name"]
               for source in doc["source"])


def test_every_reader_keeps_its_own_sink_into_the_same_iceberg_table():
    [table] = _tables(1)
    doc = json.loads(_render(table, _plan(table)))
    assert len(doc["source"]) == len(doc["sink"]) == 2
    assert {sink["table"] for sink in doc["sink"]} == {"BSS_T0"}
    produced = {s["result_table_name"] for s in doc["source"]} | {
        t["result_table_name"] for t in doc.get("transform") or []
    }
    assert all(sink["source_table_name"] in produced for sink in doc["sink"])
    assert len({sink["source_table_name"] for sink in doc["sink"]}) == 2


@pytest.mark.parametrize("change", ["table_filter", "pipeline_filter", "incremental", "source_set", "wrong_table"])
def test_invalid_plan_is_rejected_before_rendering(change):
    [table] = _tables(1)
    pipe = _pipe(parallelism=2)
    plan = _plan(table)
    if change == "table_filter":
        table.where_filter = "ID > 1"
    elif change == "pipeline_filter":
        pipe.where_filter = "ID > 1"
    elif change == "incremental":
        table.sync_mode = "incremental"
        table.watermark_column = "ID"
    elif change == "source_set":
        table.source_set = {"enabled": True}
    else:
        table.source_table = "OTHER_TABLE"
    with pytest.raises(ValidationException):
        _render(table, plan, pipe=pipe)
    with pytest.raises(ValidationException):
        gen.estimate_table_readers(table, pipe, _conn(), cached_columns=[], row_count_est=1_000_000, discrete_values=plan)


def test_generated_sql_has_a_separate_byte_limit(monkeypatch):
    [table] = _tables(1)
    monkeypatch.setattr(gen, "_ORACLE_ROWID_SQL_MAX_BYTES", 20)
    with pytest.raises(ValidationException, match="SQL reader ROWID"):
        _render(table, _plan(table))


def test_source_connection_budget_is_not_raised_to_fit_a_physical_plan():
    [table] = _tables(1)
    conn = _conn()
    conn.max_pool_size = 1
    with pytest.raises(ValidationException, match="sessions/run"):
        _render(table, _plan(table), conn=conn)


def test_no_physical_plan_keeps_existing_sql_unchanged():
    [table] = _tables(1)
    pipe = _pipe()
    conn = _conn()
    kwargs = dict(use_iceberg=False, columns_by_table=_columns([table]))
    assert gen.generate_seatunnel_hocon_for_tables(pipe, conn, [table], **kwargs) == gen.generate_seatunnel_hocon_for_tables(
        pipe, conn, [table], partition_values_by_table={}, **kwargs,
    )
