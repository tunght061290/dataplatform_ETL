"""A range reload of a period the table does not hold skips the copy-on-write delete.

19/10/2026: BSS_MONTHLY_INCREMENTAL's load of period 20260901 into
BSS_TINHCUOC_DBTB — 1.15 billion rows in 542 files written without column
bounds — had PyIceberg read every file to delete rows that did not exist; the
run worker reached 14 GB and the host OOM-killed it. No catalog or StarRocks here.
"""
from __future__ import annotations

from types import SimpleNamespace

import pytest
from pyiceberg.schema import Schema
from pyiceberg.types import DecimalType, NestedField

from orchestration.assets import _iceberg_branch_ops as ops
from orchestration.assets._iceberg_bounded_delete import DeleteStats
from orchestration.assets._range_replace import RangeSlice

SCHEMA = Schema(NestedField(1, "KY_CUOC", DecimalType(38, 0)))
BASE = 101
RUN_ID = "3d45e6a4-ca10-4f5e-9db1-ed69b8703951"


class _Table:
    def __init__(self):
        self.deleted = []

    def schema(self):
        return SCHEMA

    def delete(self, delete_filter, snapshot_properties, branch):
        self.deleted.append((delete_filter, branch))

    def refresh(self):
        pass

    def snapshot_by_id(self, _id):
        return SimpleNamespace(summary={"total-records": "1000"})

    def current_snapshot(self):
        return SimpleNamespace(summary={"total-records": "1000"})


class _Client:
    def __init__(self, _tbl):
        pass

    def get_main_head(self):
        return BASE

    def reset_branch(self, identity, base_snapshot_id):
        assert base_snapshot_id == BASE

    def get_branch_head(self, _branch):
        return BASE


@pytest.fixture
def table(monkeypatch):
    tbl = _Table()
    monkeypatch.setattr(ops, "_load", lambda *_a: tbl)
    monkeypatch.setattr(ops, "WAPBranchClient", _Client)

    def bounded_delete(target, delete_filter, snapshot_properties, branch):
        target.delete(delete_filter, snapshot_properties, branch)
        return DeleteStats()

    monkeypatch.setattr(ops, "bounded_delete", bounded_delete)
    return tbl


def _fork():
    return ops.fork(
        "raw_daily", "BSS_TINHCUOC_DBTB", run_id=RUN_ID, kind="range",
        range_slice=RangeSlice("BSS_TINHCUOC_DBTB", "KY_CUOC", "20260901", "20260901"),
    )


def test_a_period_the_table_does_not_hold_is_not_deleted(table, monkeypatch):
    asked = []

    def rows(namespace, name, snapshot_id, predicate):
        asked.append((snapshot_id, predicate))
        return 0

    monkeypatch.setattr(ops, "_range_rows", rows)
    info = _fork()
    assert table.deleted == []
    # Asked about the snapshot the branch was forked from, with the same
    # predicate the publish check re-counts.
    assert asked == [(BASE, "`KY_CUOC` = 20260901")]
    assert info["range_predicate"] == "`KY_CUOC` = 20260901"
    assert info["kept_records"] == info["base_total_records"] == 1000


def test_a_period_the_table_holds_is_still_deleted_on_the_branch(table, monkeypatch):
    monkeypatch.setattr(ops, "_range_rows", lambda *_a: 25)
    _fork()
    assert len(table.deleted) == 1
    assert table.deleted[0][1] == ops.identity_for(RUN_ID).branch_name
