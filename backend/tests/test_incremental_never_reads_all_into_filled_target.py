"""An incremental table must not read its whole source into a target that has rows.

With no committed cursor, no start value and no period expression the reader
gets `1=1` and the rows are APPENDed: right for a first load into an empty
target, a full duplicate of a target another ETL tool filled or whose cursor
was lost. The scheduled monthly pipelines of 02/10 never take this path (all
use period expressions); this pins the path for whichever table does.
"""

from types import SimpleNamespace

import pytest

from app.core.exceptions import ValidationException
from app.services.pipeline_run_service import (
    _substitute_placeholders,
    resume_cursorless_tables,
)


def _table(sink="BSS_DHSX_X", column="KY_CUOC"):
    return SimpleNamespace(sink_table=sink, watermark_column=column, sink_version=1)


def _windows(*tables, lo=None):
    return {
        t.sink_table: {"mode": "incremental", "watermark_column": t.watermark_column,
                       "lo": lo, "hi": None, "lower_inclusive": True}
        for t in tables
    }


def _status(by_table):
    calls = []

    async def lookup(requests):
        calls.append(requests)
        return {table: by_table[table] for _, table, _ in requests}

    lookup.calls = calls
    return lookup


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["missing", "empty"])
async def test_a_first_load_into_an_empty_target_still_reads_everything(status):
    t = _table()
    windows, wm = _windows(t), {}
    await resume_cursorless_tables([t], windows, wm, _status({t.sink_table: {"current_max": None, "status": status}}))
    assert windows[t.sink_table]["lo"] is None and wm == {}


@pytest.mark.asyncio
async def test_a_filled_target_resumes_from_its_max():
    t = _table()
    windows, wm = _windows(t), {}
    await resume_cursorless_tables(
        [t], windows, wm, _status({t.sink_table: {"current_max": "20260801", "status": "present"}})
    )
    assert wm == {t.sink_table: "20260801"}
    assert windows[t.sink_table]["lo"] == "20260801"
    assert windows[t.sink_table]["lower_inclusive"] is False
    assert windows[t.sink_table]["lo_source"] == "target_max"

    # …and the reader then gets `> MAX`, not `1=1`.
    where = _substitute_placeholders(
        "KY_CUOC > '${LAST_WATERMARK__BSS_DHSX_X}'",
        source_password="", sink_password="", last_watermark="",
        per_table_watermarks=wm,
    )
    assert where == "KY_CUOC > '20260801'"


@pytest.mark.asyncio
@pytest.mark.parametrize("info", [
    {"current_max": None, "status": "present"},   # rows, but the column is empty
    {"current_max": None, "status": "unknown"},   # target unreadable
    {"current_max": "x'; DROP", "status": "present"},
])
async def test_a_target_that_cannot_vouch_stops_the_run(info):
    t = _table()
    with pytest.raises(ValidationException, match="BSS_DHSX_X"):
        await resume_cursorless_tables([t], _windows(t), {}, _status({t.sink_table: info}))


@pytest.mark.asyncio
async def test_tables_with_a_window_are_never_looked_up():
    """Period expressions, start values, committed cursors and reloads all
    arrive with a lower bound; the target is not queried for them."""
    t = _table()
    lookup = _status({})
    windows = _windows(t, lo="20260901")
    await resume_cursorless_tables([t], windows, {}, lookup)
    assert lookup.calls == [] and windows[t.sink_table]["lo"] == "20260901"


@pytest.mark.asyncio
async def test_full_load_tables_are_left_alone():
    t = _table()
    lookup = _status({})
    await resume_cursorless_tables([t], {t.sink_table: {"mode": "full_load"}}, {}, lookup)
    assert lookup.calls == []


@pytest.mark.asyncio
async def test_the_lake_looks_the_target_up_in_its_namespace():
    """Iceberg targets resolve only as `<catalog>.<namespace>.<table>`; a bare
    name reads as "missing" and would let the full read through."""
    t = _table()
    lookup = _status({t.sink_table: {"current_max": "20260801", "status": "present"}})
    await resume_cursorless_tables([t], _windows(t), {}, lookup, sink_namespace="raw_daily")
    assert lookup.calls == [[("raw_daily", "BSS_DHSX_X", "KY_CUOC")]]
