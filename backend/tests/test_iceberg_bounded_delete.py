"""Range deletes stream a data file instead of reading it whole.

20/10/2026: reloading old periods of PIMA_PPS_SUBS_DATA_SRV_EY_17808_KQ on the
lake rewrote files of 7.6M rows each (2021–2026 in every file); PyIceberg read
each whole into Arrow plus a filtered copy, ~10 GB a run, and the host
OOM-killed it. These tests run real Parquet files through a local SQL catalog.
"""
from __future__ import annotations

from decimal import Decimal

import pyarrow as pa
import pytest
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import DecimalType, NestedField, StringType

from orchestration.assets._iceberg_bounded_delete import bounded_delete
from orchestration.assets._iceberg_range import iceberg_filter
from orchestration.assets._range_replace import RangeSlice

SCHEMA = Schema(
    NestedField(1, "DAY_KEY", DecimalType(38, 0), required=False),
    NestedField(2, "MSISDN", StringType(), required=False),
    NestedField(3, "AMT", DecimalType(38, 18), required=False),
)
ARROW = pa.schema([
    pa.field("DAY_KEY", pa.decimal128(38, 0)),
    pa.field("MSISDN", pa.string()),
    pa.field("AMT", pa.decimal128(38, 18)),
])


def _rows(days: list[int], per_day: int) -> pa.Table:
    keys, phones, amts = [], [], []
    for day in days:
        for i in range(per_day):
            keys.append(Decimal(day))
            phones.append(f"8491{day % 10000:04d}{i:05d}")
            amts.append((Decimal(i) / Decimal(7)).quantize(Decimal("1e-18")))
    return pa.table([keys, phones, amts], schema=ARROW)


@pytest.fixture
def table(tmp_path):
    cat = SqlCatalog("t", uri=f"sqlite:///{tmp_path}/c.db", warehouse=f"file://{tmp_path}")
    cat.create_namespace("raw_daily")
    # Small row groups: the scanner yields one batch per row group at most, so
    # a file of a few thousand rows is read as many batches, as a big one is.
    return cat.create_table("raw_daily.T", schema=SCHEMA,
                            properties={"write.parquet.row-group-limit": "1000"})


def _days(tbl, ref: str = "main") -> dict[int, int]:
    scan = tbl.scan().use_ref(ref)
    counts = scan.to_arrow().group_by("DAY_KEY").aggregate([("DAY_KEY", "count")])
    return {int(k): int(v) for k, v in zip(counts["DAY_KEY"].to_pylist(), counts["DAY_KEY_count"].to_pylist())}


def _files(tbl) -> set[str]:
    return {t.file.file_path for t in tbl.scan().plan_files()}


def _march(tbl):
    return iceberg_filter(RangeSlice("T", "DAY_KEY", "20260301", "20260331"), tbl.schema())


WIDE = [20210923, 20250115, 20260305, 20260310, 20260415, 20260828]


def test_a_file_spanning_years_is_rewritten_in_batches_and_keeps_the_rest(table):
    table.append(_rows(WIDE, 2000))            # one file, 2021..2026, like the adopted copies
    before = _files(table)

    stats = bounded_delete(table, _march(table), flush_bytes=64 * 1024, batch_rows=1000)

    table.refresh()
    assert _days(table) == {20210923: 2000, 20250115: 2000, 20260415: 2000, 20260828: 2000}
    assert stats.files_rewritten == 1 and stats.rows_deleted == 4000
    # Flushed several times: the kept rows never sat in memory together.
    assert stats.files_written > 1
    one_batch = _rows(WIDE, 2000).slice(0, 1000).nbytes
    assert stats.peak_buffer_bytes < 64 * 1024 + one_batch
    assert not (_files(table) & before)


def test_same_rows_as_pyiceberg_delete(tmp_path, table):
    cat = SqlCatalog("u", uri=f"sqlite:///{tmp_path}/d.db", warehouse=f"file://{tmp_path}/u")
    cat.create_namespace("n")
    other = cat.create_table("n.T", schema=SCHEMA)
    data = _rows(WIDE, 300)
    table.append(data)
    other.append(data)

    bounded_delete(table, _march(table))
    other.delete(_march(other))

    table.refresh()
    other.refresh()
    ours = table.scan().to_arrow().sort_by([("DAY_KEY", "ascending"), ("MSISDN", "ascending")])
    theirs = other.scan().to_arrow().sort_by([("DAY_KEY", "ascending"), ("MSISDN", "ascending")])
    assert ours.equals(theirs)


def test_a_file_whose_bounds_overlap_but_holds_no_matching_row_is_left_alone(table):
    table.append(_rows([20260101, 20260501], 100))   # bounds cover March, no March row
    before = _files(table)

    stats = bounded_delete(table, _march(table))

    table.refresh()
    assert stats.files_checked == 1 and stats.files_untouched == 1 and stats.files_rewritten == 0
    assert _files(table) == before
    assert _days(table) == {20260101: 100, 20260501: 100}


def test_a_file_inside_the_range_is_dropped_without_reading_it(table):
    table.append(_rows([20260305], 100))
    table.append(_rows([20260415], 100))

    stats = bounded_delete(table, _march(table))

    table.refresh()
    assert stats.files_checked == 0 and stats.files_rewritten == 0
    assert _days(table) == {20260415: 100}


def test_on_a_branch_main_is_untouched(table):
    table.append(_rows(WIDE, 100))
    main = table.current_snapshot().snapshot_id
    table.manage_snapshots().create_branch(main, "wap_x").commit()

    bounded_delete(table, _march(table), branch="wap_x",
                   snapshot_properties={"dp.operation": "wap-range-prepare"})

    table.refresh()
    assert table.current_snapshot().snapshot_id == main
    assert 20260305 in _days(table)
    assert 20260305 not in _days(table, "wap_x")
    assert sum(_days(table, "wap_x").values()) == 400
    head = table.snapshot_by_id(table.refs()["wap_x"].snapshot_id)
    assert head.summary["dp.operation"] == "wap-range-prepare"


def test_files_older_than_the_schema_are_projected_to_it(table):
    table.append(_rows(WIDE, 500))
    with table.update_schema() as update:
        update.add_column("NOTE", StringType())

    bounded_delete(table, _march(table), batch_rows=128)

    table.refresh()
    out = table.scan().to_arrow()
    assert out.column_names == ["DAY_KEY", "MSISDN", "AMT", "NOTE"]
    assert out.num_rows == 2000 and out["NOTE"].null_count == 2000
    assert sorted(set(int(d) for d in out["DAY_KEY"].to_pylist())) == [20210923, 20250115, 20260415, 20260828]


def test_the_read_buffer_holds_the_largest_column_chunk(table, monkeypatch):
    """pyarrow's buffered stream fails on a chunk bigger than its buffer ("Cannot
    shrink read buffer if buffered data remains": an 11.2 MB chunk against 8 MB,
    BSS_TINHCUOC_SD_GOI_DADV, 03/11/2026)."""
    import pyarrow.parquet as pq

    from orchestration.assets import _iceberg_bounded_delete as module

    monkeypatch.setattr(module, "STREAM_BUFFER_BYTES", 1024)
    opened: list[tuple[int, int]] = []
    real = pq.ParquetFile

    def _recording(source, *args, **kwargs):
        handle = real(source, *args, **kwargs)
        md = handle.metadata
        largest = max(md.row_group(g).column(c).total_compressed_size
                      for g in range(md.num_row_groups) for c in range(md.num_columns))
        opened.append((kwargs.get("buffer_size", 0), largest))
        return handle

    monkeypatch.setattr(pq, "ParquetFile", _recording)
    table.append(_rows(WIDE, 2000))

    stats = bounded_delete(table, _march(table), flush_bytes=64 * 1024, batch_rows=1000)

    table.refresh()
    assert stats.files_rewritten == 1 and stats.rows_deleted == 4000
    assert opened and all(buffer > largest > 1024 for buffer, largest in opened)
