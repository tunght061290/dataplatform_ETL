"""PostgreSQL `timestamptz` is read as UTC `timestamp` (found 30/11/2026).

SeaTunnel 2.3.13 reads timestamptz as OffsetDateTime, creates the Iceberg
column as STRING and fails every row in its row converter. The codegen shifts
those columns to UTC in the source query instead.
"""
from types import SimpleNamespace

from app.services.codegen.seatunnel_generator import _build_table_source_query

COLS = [
    {"name": "txn_id", "data_type": "bigint"},
    {"name": "txn_date", "data_type": "timestamp with time zone"},
    {"name": "amount", "data_type": "numeric(16,2)"},
    {"name": "Created At", "data_type": "timestamptz"},
]


def _tbl(**kw):
    base = dict(
        source_schema="public", source_table="transactions", sink_table="T",
        field_mappings=[], where_filter=None, sync_mode=None,
        watermark_column=None, sink_version=1,
    )
    base.update(kw)
    return SimpleNamespace(**base)


def test_timestamptz_columns_are_shifted_to_utc():
    q = _build_table_source_query(_tbl(), "full_load", db_type="postgresql", cached_columns=COLS)
    assert q.startswith(
        'SELECT src."txn_id", (src."txn_date" AT TIME ZONE \'UTC\') AS "txn_date", '
        'src."amount", (src."Created At" AT TIME ZONE \'UTC\') AS "Created At" '
        "FROM public.transactions src"
    )


def test_incremental_cursor_still_compares_the_source_column():
    q = _build_table_source_query(
        _tbl(sync_mode="incremental", watermark_column="txn_date"),
        "incremental", db_type="postgresql", cached_columns=COLS,
    )
    assert "AS \"txn_date\"" in q
    assert "WHERE txn_date > '${LAST_WATERMARK__T}'" in q


def test_mapped_columns_keep_their_order():
    q = _build_table_source_query(
        _tbl(field_mappings=[{"source": "txn_date"}, {"source": "txn_id"}]),
        "full_load", db_type="postgresql", cached_columns=COLS,
    )
    assert q.startswith('SELECT (src."txn_date" AT TIME ZONE \'UTC\') AS "txn_date", src."txn_id" FROM')


def test_tables_without_timestamptz_are_unchanged():
    q = _build_table_source_query(
        _tbl(), "full_load", db_type="postgresql",
        cached_columns=[{"name": "id", "data_type": "bigint"}, {"name": "d", "data_type": "date"}],
    )
    assert q == "SELECT src.* FROM public.transactions src"


def test_uncrawled_or_other_targets_are_unchanged():
    assert _build_table_source_query(_tbl(), "full_load", db_type="postgresql") == (
        "SELECT src.* FROM public.transactions src"
    )
    q = _build_table_source_query(
        _tbl(), "full_load", db_type="postgresql", cached_columns=COLS,
        singlestore_temporal_compat=True,
    )
    assert q == "SELECT src.* FROM public.transactions src"
    q = _build_table_source_query(_tbl(), "full_load", db_type="mysql", cached_columns=COLS)
    assert q == "SELECT src.* FROM public.transactions src"
