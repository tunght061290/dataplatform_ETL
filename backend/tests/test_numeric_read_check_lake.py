"""Every profiled NUMBER column is checked as it is read — on the Iceberg lake.

Ported from the SingleStore stack (04–05/10). Oracle rounds a value that
exceeds a CAST's scale without a word; the check raises ORA-01428 with a code
naming the table and column instead. The wave is measured on its own readers
and the lake column widened where Iceberg allows it in place (more integer
digits, int → long); a table this run created is created again with the new
type; a serving column that needs more fraction digits stops cleanly. No live
source, catalog or engine here.
"""
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from pyiceberg.types import DecimalType, DoubleType, IntegerType, LongType

from app.services.codegen import numeric_profile as np_svc
from app.services.codegen.seatunnel_generator import _oracle_explicit_select
from orchestration.assets import _numeric_heal as heal


# ─── the codegen ────────────────────────────────────────────────────────────

PROFILE = {"columns": {
    "A": {"p": 22, "s": 0, "origin": "sink"},
    "ONE": {"p": 1, "s": 0, "origin": "stats"},
}}


def test_every_profiled_column_is_checked_as_read():
    cached = [{"name": "A", "data_type": "NUMBER"}]
    select = _oracle_explicit_select(cached, PROFILE, table_ordinal=3)
    assert np_svc.oracle_number_cast("A", 22, 0, np_svc.assert_code(3, 0)) + ' AS "A"' in select


def test_a_lake_target_projection_still_decides_the_type_read():
    """A one-digit column projected for its target never reads as NUMBER(1,0)."""
    cached = [{"name": "ONE", "data_type": "NUMBER", "target_cast": "NUMBER(2,0)"}]
    select = _oracle_explicit_select(cached, PROFILE, table_ordinal=3)
    assert select == 'CAST(src."ONE" AS NUMBER(2,0)) AS "ONE"'


def test_without_an_ordinal_the_select_is_unchanged():
    cached = [{"name": "A", "data_type": "NUMBER"}]
    assert _oracle_explicit_select(cached, PROFILE) == 'CAST(src."A" AS NUMBER(22,0)) AS "A"'


# ─── what Iceberg can widen ────────────────────────────────────────────────

@pytest.mark.parametrize("field_type, integer, frac, new, action", [
    (DecimalType(22, 0), 25, 0, "decimal(25,0)", "widen"),
    (DecimalType(22, 2), 10, 2, "decimal(22,2)", "none"),
    (DecimalType(22, 0), 10, 2, "", "refuse"),        # more fraction digits: not in place
    (DecimalType(36, 2), 37, 2, "", "refuse"),        # 37 + 2 > 38
    (IntegerType(), 12, 0, "long", "widen"),
    (IntegerType(), 5, 1, "", "refuse"),
    (LongType(), 20, 0, "", "refuse"),
    (DoubleType(), 5, 12, "double", "none"),
])
def test_a_serving_column_is_widened_only_the_way_iceberg_allows(field_type, integer, frac, new, action):
    change = heal.plan_column_change("C", field_type, integer, frac, table_is_new=False)
    assert change.action == action
    if action != "refuse":
        assert change.new_type == new
    else:
        assert change.reason


def test_a_table_this_run_created_is_created_again_with_the_new_type():
    change = heal.plan_column_change("C", DecimalType(22, 0), 10, 2, table_is_new=True)
    assert (change.action, change.new_type, change.cast) == ("recreate", "decimal(12,2)", (12, 2))


def test_without_a_table_only_the_read_changes():
    change = heal.plan_column_change("C", None, 10, 2, table_is_new=False)
    assert (change.action, change.cast) == ("none", (12, 2))


def test_the_waves_iceberg_targets_come_from_its_sinks():
    job = json.dumps({"sink": [
        {"plugin_name": "Iceberg", "namespace": "raw", "table": "T"},
        {"plugin_name": "Iceberg", "namespace": "raw", "table": "U"},
        {"plugin_name": "Jdbc", "table": "X"},
    ]})
    assert heal.wave_iceberg_targets(job) == [("raw", "T"), ("raw", "U")]


# ─── healing in the worker ─────────────────────────────────────────────────

def _spec(ordinal=2, sink="T", types=None):
    types = types or {"A": [22, 0, False]}
    return {
        "schema": "S", "table": "T", "where": "", "cols": {},
        "pipeline_table_id": "11111111-1111-1111-1111-111111111111",
        "sink_table": sink, "ordinal": ordinal,
        "asserted": sorted(types), "types": types,
    }


def _job(*codes, tables=("T",)):
    query = ", ".join(np_svc.oracle_number_cast(f"C{i}", 22, 0, code) for i, code in enumerate(codes))
    return json.dumps({
        "source": [{"plugin_name": "Jdbc", "query": f"SELECT {query} FROM S.T src"}],
        "sink": [{"plugin_name": "Iceberg", "namespace": "raw", "table": t} for t in tables],
    })


def _cfg(st, specs, job):
    return st.IngestPipelineConfig(
        pipeline_id="542b71a9-0d13-4969-a4fc-9f36498aac11",
        pipeline_run_id="9be248fe-dbbe-42ec-94c7-e0f72f51b093",
        seatunnel_config=job, sync_mode="incremental", full_load_targets=[],
        numeric_guard=json.dumps({"version": 2, "conn": {}, "sink_namespace": "raw", "tables": specs}),
    )


def _ctx():
    logs = []
    return SimpleNamespace(log=SimpleNamespace(info=logs.append, warning=logs.append, error=logs.append))


def _no_source(monkeypatch, st):
    """Healing never queries the source: the rule decides the type."""
    source = AsyncMock(side_effect=AssertionError("the source was queried"))
    monkeypatch.setattr(st, "_guard_query_until_stopped", source)
    return source


def _served(monkeypatch, st, rows=1234, held=None, staged=("t",)):
    monkeypatch.setattr(st.wap, "staged_tables", AsyncMock(return_value=set(staged)))
    monkeypatch.setattr(st.db, "numeric_profiles_by_table_id", AsyncMock(return_value={}))
    monkeypatch.setattr(heal, "iceberg_field_types", lambda ns, t: {"A": DecimalType(22, 0)})
    monkeypatch.setattr(heal, "table_rows", lambda ns, t: rows)
    held_mock = AsyncMock(return_value=held if held is not None else {"A": 9})
    monkeypatch.setattr(heal, "held_integer_digits", held_mock)
    return held_mock


@pytest.mark.asyncio
async def test_a_served_column_takes_the_standard_scale_in_a_side_table(monkeypatch):
    """Iceberg cannot add decimals in place: copy, widen, swap by name — no measuring."""
    from orchestration.assets import seatunnel as st

    spec = _spec()
    job = _job(np_svc.assert_code(2, 0))
    cfg = _cfg(st, [spec], job)
    monkeypatch.setattr(st, "_INLINE_RETYPE_MAX_ROWS", 20_000_000)  # the copy path itself
    source = _no_source(monkeypatch, st)
    _served(monkeypatch, st)
    monkeypatch.setattr(heal, "drop_new_table", lambda ns, t: pytest.fail("never drop a serving table"))
    monkeypatch.setattr(heal, "empty_new_table", lambda ns, t: pytest.fail("never empty a serving table"))
    retype = AsyncMock(return_value={"rows": 1234, "seconds": 3.1})
    monkeypatch.setattr(heal, "retype_lake_table", retype)
    update = AsyncMock()
    monkeypatch.setattr(st.db, "update_numeric_profile_columns", update)

    patches, summary = await st._heal_failed_checks(_ctx(), cfg, [(spec, "A")], job)

    source.assert_not_awaited()
    kwargs = retype.await_args.kwargs
    assert (kwargs["namespace"], kwargs["table"], kwargs["max_rows"]) == ("raw", "T", 20_000_000)
    assert kwargs["changes"] == {"A": DecimalType(38, 18)}
    assert patches == [("A", np_svc.assert_code(2, 0), (22, 0), (38, 18), True, False)]
    assert update.await_args.args[1]["A"] == {"p": 38, "s": 18, "origin": "sink", "rounding_accepted": False}
    assert "chép 1,234 dòng sang bảng mới kiểu chuẩn" in summary


@pytest.mark.asyncio
async def test_a_column_holding_wide_integers_gives_up_decimals_for_them(monkeypatch):
    from orchestration.assets import seatunnel as st

    spec = _spec()
    job = _job(np_svc.assert_code(2, 0))
    cfg = _cfg(st, [spec], job)
    monkeypatch.setattr(st, "_INLINE_RETYPE_MAX_ROWS", 20_000_000)  # the copy path itself
    monkeypatch.setattr(st, "_INLINE_RETYPE_MAX_ROWS", 20_000_000)  # the copy path itself
    _no_source(monkeypatch, st)
    _served(monkeypatch, st, held={"A": 22})
    retype = AsyncMock(return_value={"rows": 10, "seconds": 1})
    monkeypatch.setattr(heal, "retype_lake_table", retype)
    monkeypatch.setattr(st.db, "update_numeric_profile_columns", AsyncMock())

    patches, _summary = await st._heal_failed_checks(_ctx(), cfg, [(spec, "A")], job)

    # 22 digits + 2 to grow leave decimal(38, 14).
    assert retype.await_args.kwargs["changes"] == {"A": DecimalType(38, 14)}
    # 14 decimals are past the 10 a read rounds after by rule (06/10).
    assert patches[0][3] == (38, 14) and patches[0][5] is False


@pytest.mark.asyncio
async def test_a_big_serving_table_stops_at_once_with_the_standard_command(monkeypatch):
    from orchestration.assets import seatunnel as st

    spec = _spec()
    job = _job(np_svc.assert_code(2, 0))
    cfg = _cfg(st, [spec], job)
    source = _no_source(monkeypatch, st)
    held = _served(monkeypatch, st, rows=1_211_159_025)
    retype = AsyncMock()
    monkeypatch.setattr(heal, "retype_lake_table", retype)
    recorded, update = AsyncMock(), AsyncMock()
    monkeypatch.setattr(st.db, "merge_run_metadata", recorded)
    monkeypatch.setattr(st.db, "update_numeric_profile_columns", update)

    patches, reason = await st._heal_failed_checks(_ctx(), cfg, [(spec, "A")], job)

    assert patches == [] and "không giá trị nào bị làm tròn" in reason
    assert (f"app.scripts.migrate_lake_standard_table --pipeline {cfg.pipeline_id} --table T "
            "--standard --apply") in reason
    assert recorded.await_args.args[1]["migration_needed"]["T"] == {
        "wanted": {"A": "standard"}, "rows": 1_211_159_025}
    source.assert_not_awaited()
    held.assert_not_awaited()
    retype.assert_not_awaited()
    update.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_standard_column_or_a_period_key_that_fails_stops(monkeypatch):
    from orchestration.assets import seatunnel as st

    for types, whole, expected in (
        ({"A": [38, 18, True]}, [], "phần nguyên vượt 20 chữ số"),
        ({"A": [22, 0, False]}, ["A"], "cột kỳ/khoá phải là số nguyên"),
    ):
        spec = {**_spec(types=types), "integer_columns": whole}
        job = _job(np_svc.assert_code(2, 0))
        cfg = _cfg(st, [spec], job)
        _no_source(monkeypatch, st)
        _served(monkeypatch, st)
        retype = AsyncMock()
        monkeypatch.setattr(heal, "retype_lake_table", retype)

        patches, reason = await st._heal_failed_checks(_ctx(), cfg, [(spec, "A")], job)

        assert patches == [] and expected in reason
        retype.assert_not_awaited()


@pytest.mark.parametrize("field_type, integer, frac, expected", [
    (DecimalType(22, 0), 9, 2, DecimalType(24, 2)),     # keeps its 22 integer digits
    (DecimalType(38, 10), 3, 18, DecimalType(46, 18)),  # past 38 and nothing measured: None
    (IntegerType(), 5, 1, DecimalType(11, 1)),
    (LongType(), 5, 2, DecimalType(21, 2)),
    (DoubleType(), 5, 2, None),
])
def test_a_side_table_column_keeps_every_value_it_held(field_type, integer, frac, expected):
    got = heal.side_table_type(field_type, integer, frac)
    if expected is not None and expected.precision > 38:
        assert got is None
    else:
        assert got == expected


@pytest.mark.asyncio
async def test_a_table_new_in_this_run_is_recreated_and_its_siblings_emptied(monkeypatch):
    from orchestration.assets import seatunnel as st

    spec = _spec()
    job = _job(np_svc.assert_code(2, 0), tables=("T", "U", "SERVED"))
    cfg = _cfg(st, [spec], job)
    _no_source(monkeypatch, st)
    held = _served(monkeypatch, st, staged=("served",))
    dropped, emptied = [], []
    monkeypatch.setattr(heal, "drop_new_table", lambda ns, t: dropped.append(t) or True)
    monkeypatch.setattr(heal, "empty_new_table", lambda ns, t: emptied.append(t) or True)
    monkeypatch.setattr(st.db, "update_numeric_profile_columns", AsyncMock())

    patches, summary = await st._heal_failed_checks(_ctx(), cfg, [(spec, "A")], job)

    assert dropped == ["T"] and emptied == ["U"]
    held.assert_not_awaited()  # a table of this run holds nothing worth keeping
    assert patches == [("A", np_svc.assert_code(2, 0), (22, 0), (38, 18), True, False)]
    assert "tạo lại T" in summary and "làm rỗng bảng mới trước khi gửi lại: U" in summary


@pytest.mark.asyncio
async def test_a_healed_wave_is_sent_again_with_its_reads_retyped(monkeypatch):
    from orchestration.assets import seatunnel as st

    code = np_svc.assert_code(2, 0)
    job = _job(code)
    cfg = _cfg(st, [_spec()], job)
    calls = []

    async def run_ingest(context, cfg_, **kw):
        calls.append((kw["resubmission"], kw["numeric_heal_allowed"], kw["wave_hocon"]))
        if len(calls) == 1:
            raise st.WaveNumericHealed("A không vừa", [("C0", code, (22, 0), (25, 0), True, True)])
        return {"rows_written": 1}

    monkeypatch.setattr(st, "_run_ingest", run_ingest)
    monkeypatch.setattr(st.db, "merge_run_metadata", AsyncMock())

    await st._run_all_waves(_ctx(), cfg)

    assert [c[:2] for c in calls] == [(False, True), (True, True)]
    assert np_svc.oracle_number_cast("C0", 25, 0, code) in json.loads(calls[1][2])["source"][0]["query"]


def test_the_failure_branch_heals_before_it_finalizes():
    import inspect

    from orchestration.assets import seatunnel as st

    source = inspect.getsource(st._run_ingest)
    heal_at = source.index("raise WaveNumericHealed(")
    assert source.index("failed_checks = _failed_checks(cfg, st_error)") < heal_at
    assert heal_at < source.index("raise WaveRefusedBySource(err_msg)")
    assert source.index("await _record_checked_columns(context, cfg, patched_hocon)") < source.index(
        "if last_status in _TERMINAL_OK and not is_last_wave:")


def test_a_decimal_38_0_makes_room_for_a_fraction_from_what_it_actually_holds():
    """DBTB on the lake: decimal(38,0) money columns, values of ~10 digits, 2 decimals."""
    assert heal.side_table_type(DecimalType(38, 0), 10, 2) is None
    assert heal.side_table_type(DecimalType(38, 0), 10, 2, held_digits=12) == DecimalType(14, 2)
    # Never below what the source needs, nor below what the column holds.
    assert heal.side_table_type(DecimalType(38, 0), 13, 2, held_digits=12) == DecimalType(15, 2)
    assert heal.side_table_type(DecimalType(38, 0), 10, 2, held_digits=37) is None


def test_small_served_tables_are_copied_inside_a_run_again():
    """06/10: with the copy on pyiceberg, the in-run limits are back."""
    from orchestration.assets import seatunnel as st

    assert st._INLINE_RETYPE_MAX_ROWS == 20_000_000
    assert st._FULL_LOAD_INLINE_RETYPE_MAX_ROWS == 100_000_000
