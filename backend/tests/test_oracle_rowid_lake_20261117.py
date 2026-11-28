"""ROWID read split on the lake (port of the SingleStore stack's, 17/11/2026).

Same planner and SQL as the SingleStore stack; what differs is what protects
the serving table: a WAP branch. So a table is planned only when it already
serves on the lake (its load goes on a branch), a job reading ROWID slices is
refused before submit if a table of it is not on a branch, and the source's
topology is checked again before the branch is published.
"""
from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from app.core.config import settings
from app.core.exceptions import ValidationException
from app.services import pipeline_run_service as runs
from app.services.codegen import source_segments as sseg


@pytest.fixture(autouse=True)
def rowid_on(monkeypatch):
    monkeypatch.setattr(settings, "BATCH_ORACLE_ROWID_AUTO_ENABLED", True)


def _segments():
    return sseg.SegmentPlan(segments=[sseg.Segment(keys=(("PV", "1"),), rows=10, label="1")],
                            total_rows=10, depth="partition")


def _world():
    pipe = SimpleNamespace(id=uuid4(), sync_mode="full_load", where_filter=None, parallelism=16,
                           partition_column=None, sink_database=None)
    table = SimpleNamespace(id=uuid4(), source_schema="CSS", source_table="DIACHI_HDTB",
                            sink_table="BSS_CSS_DIACHI_HDTB", sync_mode="full_load",
                            where_filter=None, source_set=None, sink_version=1,
                            reader_parallelism=None, read_split_mode=None,
                            partition_column=None, partition_values=None,
                            partition_lower_bound=None, partition_upper_bound=None,
                            partition_splits=None)
    source = SimpleNamespace(id=uuid4(), db_type="oracle", extra={}, max_pool_size=20)
    return pipe, table, source


@pytest.mark.parametrize("change,domain,reason", [
    ({"source": {"db_type": "sqlserver"}}, "seg", "source_type"),
    ({"table": {"read_split_mode": "off"}}, "seg", "table_off"),
    ({"table": {"sync_mode": "incremental"}}, "seg", "not_plain_full_load"),
    ({"table": {"where_filter": "X > 1"}}, "seg", "not_plain_full_load"),
    ({"pipe": {"where_filter": "X > 1"}}, "seg", "not_plain_full_load"),
    ({"table": {"id": None}}, "seg", "not_declared_table"),
    ({}, ["1", "2"], "not_physical_segments"),
    ({"table": {"partition_column": "ID"}}, None, "split_configured"),
    ({"pipe": {"partition_column": "ID"}}, None, "split_configured"),
    ({"rows": 4_999_999}, "seg", "small"),
    ({}, "seg", None),
    ({}, None, None),
])
def test_auto_eligibility(change, domain, reason):
    pipe, table, source = _world()
    for target, attrs in (("pipe", pipe), ("table", table), ("source", source)):
        for k, v in change.get(target, {}).items():
            setattr(attrs, k, v)
    dom = _segments() if domain == "seg" else domain
    assert runs._oracle_rowid_auto_reason(pipe, source, table, dom, change.get("rows", 6e7)) == reason


def test_platform_switch_turns_it_off(monkeypatch):
    pipe, table, source = _world()
    monkeypatch.setattr(settings, "BATCH_ORACLE_ROWID_AUTO_ENABLED", False)
    assert runs._oracle_rowid_auto_reason(pipe, source, table, _segments(), 6e7) == "platform_off"


def _svc():
    return runs.PipelineRunService(SimpleNamespace(session=None), SimpleNamespace(), SimpleNamespace())


def _plan_obj():
    return SimpleNamespace(to_metadata=lambda readers: {"schema": "CSS", "table": "DIACHI_HDTB",
                                                        "reader_limit": readers})


def _wire(monkeypatch, *, served=True, budget=20, baseline=9, strategy="none", planner=None):
    from app.services import source_reader_pool
    from app.services.codegen import oracle_rowid

    planner = planner or AsyncMock(return_value=_plan_obj())
    monkeypatch.setattr(oracle_rowid, "plan_oracle_rowid", planner)
    monkeypatch.setattr(source_reader_pool, "source_reader_budget", lambda _c: budget)
    monkeypatch.setattr(runs, "estimate_table_readers", lambda *_a, **_k: baseline)
    monkeypatch.setattr(runs, "pick_split_strategy", lambda *_a, **_k: (strategy, None, 1))
    monkeypatch.setattr(runs, "_served_on_lake", AsyncMock(return_value=served))
    return planner


@pytest.mark.asyncio
async def test_segment_table_on_the_lake_gets_slices_at_its_ceiling(monkeypatch):
    pipe, table, source = _world()
    planner = _wire(monkeypatch)
    domains = {("CSS", "DIACHI_HDTB"): _segments()}
    plans, skipped = await _svc()._plan_oracle_rowid(pipe, source, [table], {}, {("CSS", "DIACHI_HDTB"): 6e7}, domains)
    assert plans[0]["reader_limit"] == 16 and planner.await_args.kwargs["readers"] == 16
    assert plans[0]["sink_table"] == "BSS_CSS_DIACHI_HDTB" and skipped == []
    assert not isinstance(domains[("CSS", "DIACHI_HDTB")], sseg.SegmentPlan)


@pytest.mark.asyncio
async def test_plain_table_without_a_key_gets_slices(monkeypatch):
    pipe, table, source = _world()
    planner = _wire(monkeypatch, budget=8)
    plans, _skipped = await _svc()._plan_oracle_rowid(pipe, source, [table], {}, {("CSS", "DIACHI_HDTB"): 6e7}, {})
    assert plans and planner.await_args.kwargs["readers"] == 8


@pytest.mark.asyncio
@pytest.mark.parametrize("wire,setup,reason", [
    ({"served": False}, {}, "no_served_data"),
    ({"strategy": "column"}, {"domain": None}, "column_split"),
    ({"baseline": 1}, {}, "single_reader"),
    ({}, {"reader_parallelism": 1}, "single_reader"),
])
async def test_tables_that_keep_their_read(monkeypatch, wire, setup, reason):
    pipe, table, source = _world()
    if "reader_parallelism" in setup:
        table.reader_parallelism = setup["reader_parallelism"]
    planner = _wire(monkeypatch, planner=AsyncMock(), **wire)
    domains = {} if setup.get("domain", "seg") is None else {("CSS", "DIACHI_HDTB"): _segments()}
    plans, skipped = await _svc()._plan_oracle_rowid(pipe, source, [table], {}, {("CSS", "DIACHI_HDTB"): 6e7}, domains)
    assert plans == [] and planner.await_count == 0
    assert skipped == [{"table": "CSS.DIACHI_HDTB", "reason": reason}]


@pytest.mark.asyncio
async def test_planner_error_never_fails_the_run(monkeypatch):
    pipe, table, source = _world()
    _wire(monkeypatch, planner=AsyncMock(side_effect=RuntimeError("ORA-01031")))
    domains = {("CSS", "DIACHI_HDTB"): _segments()}
    plans, skipped = await _svc()._plan_oracle_rowid(pipe, source, [table], {}, {("CSS", "DIACHI_HDTB"): 6e7}, domains)
    assert plans == [] and skipped[0]["reason"].startswith("plan_error")
    assert isinstance(domains[("CSS", "DIACHI_HDTB")], sseg.SegmentPlan)


@pytest.mark.asyncio
async def test_served_check_failure_is_not_served(monkeypatch):
    from orchestration.assets import _iceberg_branch_ops as ops

    pipe, table, _source = _world()

    def boom(*_a):
        raise ConnectionError("catalog down")

    monkeypatch.setattr(ops, "main_head", boom)
    assert await runs._served_on_lake(pipe, table) is False
    monkeypatch.setattr(ops, "main_head", lambda *_a: 123)
    assert await runs._served_on_lake(pipe, table) is True
    monkeypatch.setattr(ops, "main_head", lambda *_a: None)
    assert await runs._served_on_lake(pipe, table) is False


# ─── the op's two gates ────────────────────────────────────────────────────

from orchestration.assets import seatunnel as op  # noqa: E402

_HOCON = 'SELECT /*+ NO_INDEX(src) */ x FROM \\"CSS\\".\\"DIACHI_HDTB\\" PARTITION (\\"P1\\") src WHERE src.ROWID >= CHARTOROWID(\'AAA\')'
_PLAN = {"schema": "CSS", "table": "DIACHI_HDTB", "sink_table": "BSS_CSS_DIACHI_HDTB",
         "topology": {"scopes": {"partition:P1": 1}}}


def test_rowid_jobs_are_recognised_by_their_sql():
    assert op._reads_oracle_rowid_ranges(_HOCON)
    assert not op._reads_oracle_rowid_ranges("SELECT x FROM CSS.T src WHERE ID > 1")
    assert op._plans_read_by([_PLAN, {**_PLAN, "table": "OTHER"}], _HOCON) == [_PLAN]


def _cfg():
    return SimpleNamespace(pipeline_run_id=str(uuid4()))


@pytest.mark.asyncio
async def test_a_rowid_table_must_be_on_a_branch(monkeypatch):
    monkeypatch.setattr(op.db, "run_metadata", AsyncMock(return_value={"oracle_rowid_plans": [_PLAN]}))
    await op._require_rowid_tables_staged(_cfg(), _HOCON, {"bss_css_diachi_hdtb": "wap_x"})
    with pytest.raises(RuntimeError, match="không có nhánh: BSS_CSS_DIACHI_HDTB"):
        await op._require_rowid_tables_staged(_cfg(), _HOCON, {"OTHER": "wap_x"})


@pytest.mark.asyncio
async def test_rowid_sql_without_a_recorded_plan_is_refused(monkeypatch):
    monkeypatch.setattr(op.db, "run_metadata", AsyncMock(return_value={}))
    with pytest.raises(RuntimeError, match="không có kế hoạch ROWID"):
        await op._require_rowid_tables_staged(_cfg(), _HOCON, {"BSS_CSS_DIACHI_HDTB": "b"})


class _PgConn:
    async def fetchrow(self, *_a):
        return {"id": "c", "db_type": "oracle", "host": "h", "port": 1521, "database_name": "d",
                "username": "u", "encrypted_password": b"x", "password_iv": b"x"}

    async def close(self):
        return None


def _verify_world(monkeypatch, verify):
    from app.services.codegen import oracle_rowid

    monkeypatch.setattr(op.db, "run_metadata", AsyncMock(return_value={
        "oracle_rowid_plans": [_PLAN], "oracle_rowid_source_connection_id": str(uuid4())}))
    monkeypatch.setattr(op.db.asyncpg, "connect", AsyncMock(return_value=_PgConn()))
    merged = AsyncMock()
    monkeypatch.setattr(op.db, "merge_run_metadata", merged)
    monkeypatch.setattr(oracle_rowid, "verify_oracle_rowid_topology", verify)
    monkeypatch.setattr(op.asyncio, "sleep", AsyncMock())
    return merged


@pytest.mark.asyncio
async def test_unchanged_topology_is_recorded(monkeypatch):
    merged = _verify_world(monkeypatch, AsyncMock())
    await op._verify_oracle_rowid(_cfg(), _HOCON)
    assert "oracle_rowid_topology_verified_at" in merged.await_args.args[1]


@pytest.mark.asyncio
async def test_changed_topology_fails_closed(monkeypatch):
    _verify_world(monkeypatch, AsyncMock(side_effect=ValidationException("partition đổi")))
    with pytest.raises(ValidationException):
        await op._verify_oracle_rowid(_cfg(), _HOCON)


@pytest.mark.asyncio
async def test_connection_trouble_is_retried_then_fails_closed(monkeypatch):
    verify = AsyncMock(side_effect=ConnectionError("ORA-12170"))
    _verify_world(monkeypatch, verify)
    with pytest.raises(ConnectionError):
        await op._verify_oracle_rowid(_cfg(), _HOCON)
    assert verify.await_count == 3
