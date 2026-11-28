"""Iceberg write-audit-publish for batch loads (25/09).

A batch write into a table that already serves data goes to a staging branch
and is published by one compare-and-swap of ``main`` after verification. These
tests pin the parts that decide what is staged, how a sink is redirected, when
a branch is refused, and how a dead run's branch is settled.
"""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from pyiceberg.schema import Schema
from pyiceberg.types import (
    DateType, DecimalType, LongType, NestedField, StringType, TimestampType,
)

from orchestration.assets import _iceberg_publish as wap
from orchestration.assets import _iceberg_publish_verify as verify_mod
from orchestration.assets._iceberg_branch_ops import BranchEvidence
from orchestration.assets._iceberg_range import (
    RangeTypeError, iceberg_filter, iceberg_literal, starrocks_literal,
    starrocks_predicate,
)
from orchestration.assets._range_replace import RangeSlice


# ── one range, two engines ────────────────────────────────────────────────

SCHEMA = Schema(
    NestedField(1, "NGAY_CN", TimestampType()),
    NestedField(2, "KYCUOC", DecimalType(38, 0)),
    NestedField(3, "ID", LongType()),
    NestedField(4, "NGAY", DateType()),
    NestedField(5, "MA", StringType()),
)


def test_timestamp_bound_is_the_same_instant_for_both_engines():
    ts = SCHEMA.find_field("NGAY_CN").field_type
    assert iceberg_literal("2026-09-01T10:00:00", ts) == iceberg_literal("2026-09-01 10:00:00", ts)
    assert starrocks_literal("2026-09-01T10:00:00", ts) == "CAST('2026-09-01 10:00:00' AS DATETIME)"


def test_decimal_bound_keeps_the_column_scale_and_refuses_extra_digits():
    dec = SCHEMA.find_field("KYCUOC").field_type
    assert iceberg_literal("202607", dec) == Decimal("202607")
    with pytest.raises(RangeTypeError):
        iceberg_literal("202607.5", dec)
    with pytest.raises(RangeTypeError):
        iceberg_literal("20260'; DROP", dec)


def test_integer_and_date_and_string_bounds():
    assert iceberg_literal("202607.0", SCHEMA.find_field("ID").field_type) == 202607
    assert starrocks_literal("2026-09-01T00:00:00", SCHEMA.find_field("NGAY").field_type) == (
        "CAST('2026-09-01' AS DATE)"
    )
    with pytest.raises(RangeTypeError):
        iceberg_literal("2026-09-01T10:30:00", SCHEMA.find_field("NGAY").field_type)
    assert starrocks_literal("a'b", SCHEMA.find_field("MA").field_type) == "'a''b'"


@pytest.mark.parametrize(
    "slice_, sql",
    [
        (RangeSlice("T", "ngay_cn", "2026-09-01 00:00:00", None, False, True),
         "`NGAY_CN` > CAST('2026-09-01 00:00:00' AS DATETIME)"),
        (RangeSlice("T", "KYCUOC", "202607", "202607"), "`KYCUOC` = 202607"),
        (RangeSlice("T", "ID", "10", "20", True, False), "`ID` >= 10 AND `ID` < 20"),
    ],
)
def test_predicates_match_the_range_replace_contract(slice_, sql):
    assert starrocks_predicate(slice_, SCHEMA) == sql
    assert iceberg_filter(slice_, SCHEMA) is not None


# ── what a wave stages ────────────────────────────────────────────────────

def _hocon(*sinks) -> str:
    return json.dumps({"env": {}, "source": [], "sink": list(sinks)})


def _sink(table, mode, ns="raw", plugin="Iceberg"):
    return {"plugin_name": plugin, "namespace": ns, "table": table, "data_save_mode": mode}


def test_plan_classifies_every_iceberg_sink():
    hocon = _hocon(
        _sink("FULL_T", "DROP_DATA"),
        _sink("FAN_T", "APPEND_DATA"), _sink("FAN_T", "APPEND_DATA"),
        _sink("RANGE_T", "APPEND_DATA"),
        _sink("INC_T", "APPEND_DATA"),
        _sink("JDBC_T", "APPEND_DATA", plugin="Jdbc"),
    )
    plan = wap.plan_targets(
        hocon, [("raw", "FAN_T")], [RangeSlice("range_t", "ID", "1", None)]
    )
    kinds = {table: kind for (_ns, table), (kind, _s) in plan.items()}
    assert kinds == {"FULL_T": "full", "FAN_T": "full", "RANGE_T": "range", "INC_T": "append"}


def test_plan_leaves_a_free_form_legacy_hocon_alone():
    assert wap.plan_targets("env { parallelism = 1 }", [], []) == {}


def test_redirect_points_every_block_of_a_table_at_its_branch():
    hocon = _hocon(_sink("FAN_T", "APPEND_DATA"), _sink("FAN_T", "APPEND_DATA"),
                   _sink("FULL_T", "DROP_DATA"), _sink("NEW_T", "DROP_DATA"))
    out = json.loads(wap.redirect_to_branches(hocon, {"FAN_T": "b1", "full_t": "b1"}))
    staged = [s for s in out["sink"] if s["table"] in ("FAN_T", "FULL_T")]
    assert all(s["iceberg.table.commit-branch"] == "b1" for s in staged)
    assert all(s["data_save_mode"] == "APPEND_DATA" for s in staged)
    new = next(s for s in out["sink"] if s["table"] == "NEW_T")
    assert "iceberg.table.commit-branch" not in new and new["data_save_mode"] == "DROP_DATA"


def test_redirect_refuses_rather_than_write_into_main():
    with pytest.raises(wap.PublishRefused):
        wap.redirect_to_branches(_hocon(_sink("A", "DROP_DATA")), {"B": "b1"})


# ── the audit ─────────────────────────────────────────────────────────────

def _intent(kind="full", **detail):
    return {
        "id": "i1", "run_id": "11111111-2222-3333-4444-555555555555",
        "database_name": "raw", "base_table": "T", "candidate_table": "br",
        "backup_table": "tag" if kind != "append" else "",
        "detail": {"kind": kind, "base_snapshot_id": 10, "fork_snapshot_id": 11,
                   "range_predicate": "`ID` > 5", **detail},
    }


def _evidence(**kw):
    base = dict(head=20, main=10, added=100, commits=2, foreign_operations=(), head_total=100)
    base.update(kw)
    return BranchEvidence(**base)


OK_ROW = {"status": "success", "rows_errored": 0}
METRICS = {"t": {"sink_attributed": True, "rows_written": 100}}


@pytest.fixture
def audit(monkeypatch):
    state = {"evidence": _evidence(), "count": 100}

    async def count(*_a):
        if isinstance(state["count"], Exception):
            raise state["count"]
        return state["count"]

    monkeypatch.setattr(verify_mod.ops, "evidence", lambda *a: state["evidence"])
    monkeypatch.setattr(verify_mod, "_starrocks_count", count)
    return state


@pytest.mark.asyncio
async def test_a_complete_full_load_passes(audit):
    checked = await verify_mod.verify(_intent(), OK_ROW, METRICS)
    assert checked["verified_head"] == 20 and checked["starrocks_count"] == 100


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "row, evidence, metrics, count, message",
    [
        ({"status": "failed", "rows_errored": 0}, {}, METRICS, 100, "không nạp thành công"),
        ({"status": "success", "rows_errored": 3}, {}, METRICS, 100, "dòng lỗi"),
        (OK_ROW, {"foreign_operations": ("overwrite",)}, METRICS, 100, "thao tác lạ"),
        (OK_ROW, {"main": 99}, METRICS, 100, "tiến trình khác"),
        (OK_ROW, {}, {"t": {"sink_attributed": True, "rows_written": 99}}, 100, "SeaTunnel ghi 99"),
        (OK_ROW, {"head_total": 150}, METRICS, 100, "nhánh có 150"),
        (OK_ROW, {}, METRICS, 97, "StarRocks đếm 97"),
    ],
)
async def test_a_branch_that_is_not_provably_the_load_is_refused(
    audit, row, evidence, metrics, count, message,
):
    audit["evidence"] = _evidence(**evidence)
    audit["count"] = count
    with pytest.raises(verify_mod.PublishRefused, match=message):
        await verify_mod.verify(_intent(), row, metrics)


@pytest.mark.asyncio
async def test_full_load_publishes_on_metadata_when_starrocks_is_down(audit):
    audit["count"] = verify_mod.PublishRefused("down")
    checked = await verify_mod.verify(_intent(), OK_ROW, {})
    assert checked["starrocks_count"] is None and checked["sink_count"] is None


@pytest.mark.asyncio
async def test_range_reload_needs_starrocks_to_see_exactly_the_new_rows(audit):
    audit["count"] = 100
    assert (await verify_mod.verify(_intent("range"), OK_ROW, METRICS))["starrocks_in_range"] == 100
    audit["count"] = 130  # 30 old rows the delete missed would duplicate
    with pytest.raises(verify_mod.PublishRefused, match="trong dải có 130"):
        await verify_mod.verify(_intent("range"), OK_ROW, METRICS)
    audit["count"] = verify_mod.PublishRefused("down")
    with pytest.raises(verify_mod.PublishRefused):
        await verify_mod.verify(_intent("range"), OK_ROW, METRICS)


# ── publish, abandon, heal ────────────────────────────────────────────────

@pytest.fixture
def fakes(monkeypatch):
    calls: list = []
    state = {"main": 10, "publish_error": None}
    monkeypatch.setattr(wap.intents, "set_phase", AsyncMock(
        side_effect=lambda i, phase, **k: calls.append(("phase", phase))))
    monkeypatch.setattr(wap.intents, "merge_detail", AsyncMock())
    monkeypatch.setattr(wap.intents, "demote", AsyncMock(
        side_effect=lambda run, tables, **k: calls.append(("demote", tuple(tables), k["status"]))))
    monkeypatch.setattr(wap.intents, "table_runs", AsyncMock(return_value={"t": OK_ROW}))

    def publish(*a, **k):
        if state["publish_error"]:
            raise state["publish_error"]
        calls.append(("cas", k["verified_head"]))
        return "published"

    monkeypatch.setattr(wap.ops, "publish", publish)
    monkeypatch.setattr(wap.ops, "main_head", lambda *a: state["main"])
    monkeypatch.setattr(wap.ops, "finish", lambda *a, **k: calls.append(("finish", k.get("tag"))))
    return calls, state


@pytest.mark.asyncio
async def test_publish_walks_the_phases_and_tags_the_replaced_snapshot(monkeypatch, fakes):
    calls, _ = fakes
    monkeypatch.setattr(wap.intents, "open_for_run", AsyncMock(return_value=[_intent()]))
    monkeypatch.setattr(wap, "verify", AsyncMock(return_value={"verified_head": 20, "added": 100}))
    result = await wap.publish_staged("run", METRICS)
    assert result == {"published": {"T": {"rows": 100, "outcome": "published"}}, "failures": {}}
    assert calls == [("phase", "base_moved"), ("cas", 20), ("phase", "published"),
                     ("finish", "tag"), ("phase", "resolved")]


@pytest.mark.asyncio
async def test_a_refused_branch_is_dropped_and_its_table_fails(monkeypatch, fakes):
    calls, _ = fakes
    monkeypatch.setattr(wap.intents, "open_for_run", AsyncMock(return_value=[_intent()]))
    monkeypatch.setattr(wap, "verify", AsyncMock(side_effect=wap.PublishRefused("lệch")))
    result = await wap.publish_staged("run", METRICS)
    assert result["failures"] == {"T": "lệch"}
    assert ("finish", None) in calls and ("phase", "abandoned") in calls
    assert ("demote", ("T",), "failed") in calls
    assert not any(c[0] == "cas" for c in calls)


@pytest.mark.asyncio
async def test_a_lost_publish_response_is_recognised_not_undone(monkeypatch, fakes):
    calls, state = fakes
    monkeypatch.setattr(wap.intents, "open_for_run", AsyncMock(return_value=[_intent()]))
    monkeypatch.setattr(wap, "verify", AsyncMock(return_value={"verified_head": 20, "added": 100}))
    state["publish_error"] = TimeoutError("response lost")
    state["main"] = 20  # the commit landed anyway
    result = await wap.publish_staged("run", METRICS)
    assert result["published"]["T"]["outcome"] == "healed" and not result["failures"]
    assert ("phase", "resolved") in calls and not any(c[0] == "demote" for c in calls)


@pytest.mark.asyncio
async def test_a_failed_run_drops_its_branches_with_its_status(monkeypatch, fakes):
    calls, _ = fakes
    monkeypatch.setattr(wap.intents, "open_for_run", AsyncMock(return_value=[_intent("append")]))
    assert await wap.abandon_staged("run", "Canceled by user", status="canceled") == ["T"]
    assert ("demote", ("T",), "canceled") in calls


@pytest.mark.asyncio
async def test_healer_settles_from_the_catalog_and_never_publishes(monkeypatch, fakes):
    from orchestration.assets import _iceberg_publish_heal as heal

    calls, state = fakes
    published = _intent(verified_head=20)
    loading = _intent()
    loading["base_table"] = "U"
    monkeypatch.setattr(heal.intents, "orphaned", AsyncMock(return_value=[published, loading]))
    state["main"] = 20
    result = await heal.heal_intents()
    assert result["resolved"] == ["raw.T"] and result["abandoned"] == ["raw.U"]
    assert ("demote", ("U",), "failed") in calls
    assert not any(c[0] == "cas" for c in calls)


# ── post-mortem judges a staged table on its branch ───────────────────────

class _Snap:
    def __init__(self, sid, parent, summary, ts=None):
        self.snapshot_id, self.parent_snapshot_id, self.summary = sid, parent, summary
        self.timestamp_ms = ts or 0


class _BranchTable:
    def __init__(self, snaps, refs):
        self._snaps = {s.snapshot_id: s for s in snaps}
        self._refs = refs

    def snapshot_by_id(self, sid):
        return self._snaps.get(sid)

    def snapshot_by_name(self, name):
        return self._snaps.get(self._refs.get(name))

    def current_snapshot(self):  # main: stale, from before the run
        return self._snaps[self._refs["main"]]


def _detect(monkeypatch, table, **kw):
    from app.services import pipeline_postmortem_service as pm

    monkeypatch.setattr(
        "app.integrations.iceberg_client.get_iceberg_catalog",
        lambda: SimpleNamespace(load_table=lambda ident: table),
    )
    started = datetime.now(timezone.utc) - timedelta(minutes=5)
    return pm._detect_table_iceberg("raw", "T", started, **kw)


def test_staged_full_load_counts_what_it_appended_since_the_fork(monkeypatch):
    table = _BranchTable(
        [_Snap(1, None, {"total-records": "500"}), _Snap(2, 1, {"deleted-records": "500"}),
         _Snap(3, 2, {"added-records": "60"}), _Snap(4, 3, {"added-records": "40"})],
        {"main": 1, "br": 4},
    )
    assert _detect(monkeypatch, table, row_count_mode="replace", staged=("br", 2)) == (
        "committed", 100, ""
    )


def test_staged_branch_without_rows_is_not_proof_after_a_failed_job(monkeypatch):
    table = _BranchTable([_Snap(1, None, {}), _Snap(2, 1, {})], {"main": 1, "br": 2})
    assert _detect(monkeypatch, table, staged=("br", 2), allow_delete_operation=False)[0] == (
        "ignored_operation"
    )
    assert _detect(monkeypatch, table, staged=("br", 2))[:2] == ("committed", 0)
    assert _detect(monkeypatch, table, staged=("gone", 2))[0] == "no_snapshot"


# ── the 25/09 over-delete: engines must agree on a timestamptz range ──────

def test_timestamptz_bound_is_read_in_the_starrocks_session_zone():
    from pyiceberg.types import TimestamptzType

    tz = TimestamptzType()
    utc = iceberg_literal("2026-09-21T00:59:59", tz, "Etc/UTC")
    assert iceberg_literal("2026-09-21T00:59:59", tz, "+00:00") == utc
    # The application zone (+07) is seven hours earlier on the wire: using it
    # deleted the whole 21/09 on the live E2E run.
    assert utc - iceberg_literal("2026-09-21T00:59:59", tz, "Asia/Ho_Chi_Minh") == 7 * 3600 * 10**6
    with pytest.raises(RangeTypeError):
        iceberg_literal("2026-09-21T00:59:59", tz, "Mars/Olympus")


@pytest.mark.asyncio
async def test_a_range_delete_that_took_rows_outside_the_range_stops_the_load(monkeypatch):
    async def count(namespace, table, version, where):
        assert version == 10 and where == "`ID` > 5"
        return 5000  # StarRocks: 5 000 rows of the base are in the range
    monkeypatch.setattr(verify_mod, "_starrocks_count", count)
    detail = {"base_snapshot_id": 10, "range_predicate": "`ID` > 5",
              "base_total_records": 209900}
    assert await verify_mod.check_range_fork({**detail, "kept_records": 204900}, "raw", "T") == 5000
    with pytest.raises(verify_mod.PublishRefused, match="xoá dải trên nhánh lệch"):
        await verify_mod.check_range_fork({**detail, "kept_records": 194900}, "raw", "T")


@pytest.mark.asyncio
async def test_publish_refuses_a_range_branch_short_outside_the_range(audit):
    audit["count"] = 100
    audit["evidence"] = _evidence(head_total=1100)
    ok = _intent("range", base_total_records=1500, base_in_range=500)
    assert (await verify_mod.verify(ok, OK_ROW, METRICS))["starrocks_in_range"] == 100
    short = _intent("range", base_total_records=1600, base_in_range=500)
    with pytest.raises(verify_mod.PublishRefused, match="ngoài dải còn 1000"):
        await verify_mod.verify(short, OK_ROW, METRICS)


@pytest.mark.asyncio
async def test_publish_refuses_an_append_branch_that_lost_rows(audit):
    audit["evidence"] = _evidence(head_total=1100)
    assert await verify_mod.verify(_intent("append", base_total_records=1000), OK_ROW, METRICS)
    with pytest.raises(verify_mod.PublishRefused, match="cần 1300"):
        await verify_mod.verify(_intent("append", base_total_records=1200), OK_ROW, METRICS)


# ── a reload never empties a period the table serves (22/10/2026) ────────

def _range_detail(lo="20260722", hi="20260723"):
    return {"range": {"watermark_column": "DAY_KEY", "lo": lo, "hi": hi, "scope_all": False, "scope_values": []},
            "base_snapshot_id": 10, "range_predicate": "`DAY_KEY` >= 20260722 AND `DAY_KEY` <= 20260723"}


def _period_rows(monkeypatch, held, staged):
    from orchestration.assets import _iceberg_source_set as sset

    seen: list[str] = []

    async def rows(sql):
        seen.append(sql)
        return held if "FOR VERSION AS OF 10 " in sql else [(v, 1) for v in staged]

    monkeypatch.setattr(sset, "_rows", rows)
    return seen


@pytest.mark.asyncio
async def test_a_day_the_source_no_longer_returns_is_never_replaced_by_nothing(monkeypatch):
    """21/10: BI had purged 22/07; a reload of 22-23/07 kept 23/07 alone."""
    _period_rows(monkeypatch, [(20260722, 30031362), (20260723, 30006773)], [20260723])
    with pytest.raises(verify_mod.PublishRefused, match="20260722 \\(30,031,362 dòng"):
        await verify_mod.check_no_period_vanishes("raw", "T", _range_detail(), "br")


@pytest.mark.asyncio
async def test_a_period_that_only_shrank_or_a_tail_still_replaces(monkeypatch):
    from datetime import datetime

    _period_rows(monkeypatch, [(20260901, 17360617)], [20260901])
    await verify_mod.check_no_period_vanishes("raw", "T", _range_detail(), "br")
    seen = _period_rows(monkeypatch, [(datetime(2026, 10, 1, 8), 3)], [])
    await verify_mod.check_no_period_vanishes("raw", "T", _range_detail(), "br")  # a cursor's timestamps
    assert len(seen) == 1
    tail = _range_detail(hi=None)
    seen = _period_rows(monkeypatch, [(20260722, 5)], [])
    await verify_mod.check_no_period_vanishes("raw", "T", tail, "br")
    assert seen == []


@pytest.mark.asyncio
async def test_the_range_audit_refuses_a_vanished_day(audit, monkeypatch):
    audit["count"] = 100
    _period_rows(monkeypatch, [(20260722, 7), (20260723, 9)], [20260723])
    with pytest.raises(verify_mod.PublishRefused, match="nguồn không còn dữ liệu DAY_KEY = 20260722"):
        await verify_mod.verify(_intent("range", **_range_detail()), OK_ROW, METRICS)
