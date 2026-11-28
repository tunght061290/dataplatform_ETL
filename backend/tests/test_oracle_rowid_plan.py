"""ROWID planning: slices tile each segment, read only ALL_* views, and fall back when unsure."""
from __future__ import annotations

import random
from types import SimpleNamespace

import pytest

from app.services.codegen import oracle_rowid as rowid

_B64 = rowid._B64


def _enc(value: int, width: int) -> str:
    out = []
    for _ in range(width):
        out.append(_B64[value % 64])
        value //= 64
    return "".join(reversed(out))


def _prefix(objd: int, fno: int, block: int) -> str:
    # 14-char bucket prefix: object(6) file(3) block high 5 of 6 digits.
    return _enc(objd, 6) + _enc(fno, 3) + _enc(block, 6)[:5]


class _Cursor:
    def __init__(self, world):
        self.world, self.rows = world, []

    def execute(self, sql, binds=None):
        self.world.sql.append(sql)
        w = self.world
        if "FROM all_objects" in sql and "subobject_name IS NULL" in sql and "object_type FROM" in sql:
            self.rows = [(w.object_type,)]
        elif "FROM all_tables" in sql:
            self.rows = [(w.iot, None, "N", "NO", w.row_movement, "YES" if w.parts else "NO", w.table_rows, 1000)]
        elif "all_external_tables" in sql:
            self.rows = [(0,)]
        elif "FROM all_part_tables" in sql:
            self.rows = [("NONE",)]
        elif "FROM all_tab_partitions" in sql:
            self.rows = [(name, n, b) for name, (n, b, _o) in w.parts.items()]
        elif "subobject_name, data_object_id" in sql:
            self.rows = [(name, objd) for name, (_n, _b, objd) in w.parts.items()]
        elif "data_object_id FROM all_objects" in sql:
            self.rows = [(w.table_objd,)]
        elif "SAMPLE BLOCK" in sql:
            w.sample_pcts.append(float(sql.split("SAMPLE BLOCK (")[1].split(")")[0]))
            name = sql.split('PARTITION ("')[1].split('")')[0] if 'PARTITION ("' in sql else None
            self.rows = list(w.samples.get(name, []))
        else:
            raise AssertionError(f"unexpected SQL {sql}")

    def fetchall(self):
        return self.rows


class _World:
    def __init__(self, parts=None, samples=None, **kw):
        self.parts = parts or {}
        self.samples = samples or {}
        self.object_type = kw.get("object_type", "TABLE")
        self.iot = kw.get("iot")
        self.row_movement = kw.get("row_movement", "DISABLED")
        self.table_rows = kw.get("table_rows", 0)
        self.table_objd = kw.get("table_objd", 99)
        self.sql, self.sample_pcts = [], []
        self.call_timeout = 0
        self.closed = False

    def cursor(self):
        return _Cursor(self)

    def close(self):
        self.closed = True


def _plan(monkeypatch, world, readers=9):
    from app.services.codegen import numeric_profile

    monkeypatch.setattr(numeric_profile, "conn_params_from_connection", lambda _c: {})
    monkeypatch.setattr(numeric_profile, "_connect_oracle_sync", lambda _p: world)
    return rowid._plan_sync(SimpleNamespace(), "CSS", "T", readers)


def _buckets(objd, n, rng, files=(14, 192, 281)):
    seen = set()
    while len(seen) < n:
        seen.add(_prefix(objd, rng.choice(files), rng.randrange(0, 4_000_000)))
    return [(p, rng.randint(1, 900)) for p in seen]


def _skewed_world(rng):
    parts = {f"P{i}": (2_000_000, 150_000, 1000 + i) for i in range(30)}
    parts["P_BIG"] = (49_000_000, 3_600_000, 40163412)
    samples = {"P_BIG": _buckets(40163412, 3000, rng)}
    return _World(parts, samples)


def test_heavy_segment_is_cut_into_tiling_block_aligned_ranges(monkeypatch):
    world = _skewed_world(random.Random(1))
    plan = _plan(monkeypatch, world)
    big = [s for s in plan.slices if s.scope_name == "P_BIG"]
    assert len(big) > 10
    assert big[0].lower is None and big[-1].upper is None
    for left, right in zip(big, big[1:]):
        assert left.upper == right.lower           # no gap, no overlap
    bounds = [s.lower for s in big[1:]]
    assert all(b.endswith("AAAA") and len(b) == 18 for b in bounds)   # first row of a block
    order = [rowid._rowid_order(b) for b in bounds]
    assert order == sorted(order) and len(set(order)) == len(order)
    # Every other partition is read whole, exactly once.
    whole = [s for s in plan.slices if s.scope_name != "P_BIG"]
    assert sorted(s.scope_name for s in whole) == sorted(n for n in world.parts if n != "P_BIG")
    assert all(s.lower is None and s.upper is None for s in whole)
    assert world.closed


def test_bounds_follow_rowid_order_not_string_order(monkeypatch):
    # '0'..'9' sort before 'A' as text but are digits 52..61 in ROWID base 64.
    objd = 40163412
    rng = random.Random(3)
    world = _skewed_world(rng)
    world.samples["P_BIG"] = [(_prefix(objd, 14, 64 * k), 100) for k in range(0, 4000, 7)]
    plan = _plan(monkeypatch, world)
    bounds = [s.lower for s in plan.slices if s.scope_name == "P_BIG" and s.lower]
    values = [rowid._rowid_order(b) for b in bounds]
    assert values == sorted(values)


def test_sample_is_budgeted(monkeypatch):
    world = _skewed_world(random.Random(5))
    world.parts["P_BIG2"] = (40_000_000, 3_000_000, 777)
    world.samples["P_BIG2"] = _buckets(777, 2000, random.Random(6))
    plan = _plan(monkeypatch, world)
    assert world.sample_pcts and all(rowid._SAMPLE_PCT_MIN <= p <= rowid._SAMPLE_PCT_MAX for p in world.sample_pcts)
    sampled_blocks = [p / 100 * b for p, b in zip(world.sample_pcts, (3_600_000, 3_000_000))]
    assert sum(sampled_blocks) <= rowid._SAMPLE_BLOCKS_TOTAL * 1.001
    assert all("SEED (7)" in sql for sql in world.sql if "SAMPLE BLOCK" in sql)
    assert plan.sampling["consistency"] == "statement"


def test_only_dictionary_views_and_block_samples_touch_the_source(monkeypatch):
    world = _skewed_world(random.Random(7))
    _plan(monkeypatch, world)
    for sql in world.sql:
        assert "SAMPLE BLOCK" in sql or " all_" in sql
        assert "COUNT(*) FROM all_external_tables" in sql or "COUNT(*)" not in sql or "SAMPLE BLOCK" in sql
        assert "ANALYZE" not in sql.upper() and "DBA_" not in sql.upper()


@pytest.mark.parametrize("change", [
    {"object_type": "VIEW"}, {"row_movement": "ENABLED"}, {"iot": "IOT"},
])
def test_unsupported_tables_keep_the_old_route(monkeypatch, change):
    world = _skewed_world(random.Random(9))
    for key, value in change.items():
        setattr(world, key, value)
    assert _plan(monkeypatch, world) is None
    assert not any("SAMPLE BLOCK" in sql for sql in world.sql)


def test_balanced_table_is_not_sampled(monkeypatch):
    parts = {f"P{i}": (2_000_000, 150_000, 1000 + i) for i in range(30)}
    world = _World(parts)
    assert _plan(monkeypatch, world) is None
    assert not any("SAMPLE BLOCK" in sql for sql in world.sql)


def test_sample_from_another_object_or_empty_keeps_segment_whole(monkeypatch):
    world = _skewed_world(random.Random(11))
    world.samples["P_BIG"] = _buckets(12345, 50, random.Random(12))   # wrong DATA_OBJECT_ID
    assert _plan(monkeypatch, world) is None
    world.samples["P_BIG"] = []
    assert _plan(monkeypatch, world) is None


def test_planning_deadline_falls_back(monkeypatch):
    world = _skewed_world(random.Random(13))
    monkeypatch.setattr(rowid, "_PLAN_DEADLINE_SEC", 0)
    with pytest.raises(TimeoutError):
        _plan(monkeypatch, world)


@pytest.mark.asyncio
async def test_async_planner_turns_deadline_into_fallback(monkeypatch):
    monkeypatch.setattr(rowid, "_plan_sync", lambda *_a: (_ for _ in ()).throw(TimeoutError()))
    table = SimpleNamespace(source_schema="CSS", source_table="T")
    assert await rowid.plan_oracle_rowid(SimpleNamespace(), table, readers=9) is None


def test_plan_metadata_round_trip_keeps_slices_and_reader_limit(monkeypatch):
    plan = _plan(monkeypatch, _skewed_world(random.Random(15)))
    again = rowid.OracleRowidPlan.from_metadata(plan.to_metadata(16))
    assert again.slices == plan.slices and again.reader_limit == 9
    assert plan.to_metadata(16)["reader_count"] == 9


def test_verify_detects_changed_or_new_partition(monkeypatch):
    world = _skewed_world(random.Random(17))
    plan = _plan(monkeypatch, world).to_metadata(9)
    rowid._verify_sync(SimpleNamespace(), plan)              # unchanged: passes
    world.parts["P3"] = (2_000_000, 150_000, 5555)          # TRUNCATE/MOVE gives a new DATA_OBJECT_ID
    with pytest.raises(Exception, match="đổi trong lúc đọc"):
        rowid._verify_sync(SimpleNamespace(), plan)
    world.parts["P3"] = (2_000_000, 150_000, 1003)
    world.parts["P_NEW"] = (10, 1, 8888)                    # interval partition added while reading
    with pytest.raises(Exception, match="đổi trong lúc đọc"):
        rowid._verify_sync(SimpleNamespace(), plan)
    world.parts.pop("P_NEW")
    world.row_movement = "ENABLED"
    with pytest.raises(Exception, match="row movement"):
        rowid._verify_sync(SimpleNamespace(), plan)


def test_pack_spreads_pieces_and_counts_empty_slices():
    pieces = [rowid.PhysicalSlice(label=f"big#{i}", rows=1_000, scope_kind="partition", scope_name="B")
              for i in range(18)]
    empty = [rowid.PhysicalSlice(label=f"e{i}", rows=0, scope_kind="partition", scope_name=f"E{i}") for i in range(5)]
    groups = rowid._pack(pieces + empty, 9)
    assert len(groups) == 9
    assert all(sum(1 for s in g if s.scope_name == "B") == 2 for g in groups)
