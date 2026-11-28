"""The upper bound on an incremental read window.

A cursor query bounded only from below reads whatever has landed by the time
the scan reaches it, so the committed watermark can advance to the highest
value the scan happened to see. Rows written during that same read, below that
value, are then excluded forever by the next run's `>`. Bounding the top of the
window stops the watermark advancing into a stretch the scan only partly
covered — Azure Data Factory's incremental-copy tutorial makes it step two, and
the Meltano Singer SDK calls it a signpost and enables it by default.

The bound comes from the clock rather than `MAX(col)` at the source: a MAX on
an unindexed column is a full scan every run, and a clock bound is strictly
more conservative — it can only defer rows to the next run, never skip them.
"""
from datetime import datetime
from types import SimpleNamespace

import pytest

from app.services.codegen.seatunnel_generator import build_table_where
from app.services.pipeline_run_service import _substitute_placeholders
from app.services.starrocks_watermark import ceiling_value_for_kind


def _tbl(kind, **kw):
    base = dict(
        source_schema="ADMIN",
        source_table="ACCOUNT_ROLE",
        sink_table="bi_account_role",
        field_mappings=[],
        where_filter=None,
        sync_mode="incremental",
        watermark_column="UPDATED_AT",
        watermark_value_kind=kind,
        sink_version=1,
    )
    base.update(kw)
    return SimpleNamespace(**base)


class TestCeilingValue:
    @pytest.mark.parametrize("kind,expected", [
        ("yyyymmdd", "20260905"),
        ("yyyymm", "202609"),
        ("iso_date", "2026-09-05"),
        ("iso_datetime", "2026-09-05T14:30:00"),
    ])
    def test_formats_to_match_the_cursor_encoding(self, kind, expected):
        now = datetime(2026, 9, 5, 14, 30, 0)
        assert ceiling_value_for_kind(kind, now=now) == expected

    @pytest.mark.parametrize("kind", ["integer", "number", "unknown", ""])
    def test_sequence_like_cursors_get_no_ceiling(self, kind):
        # A clock bound is meaningless against a sequence, and inventing one
        # would exclude live rows.
        assert ceiling_value_for_kind(kind, now=datetime(2026, 9, 5)) == ""


class TestGeneratedClause:
    def test_time_based_cursor_is_bounded_at_both_ends(self):
        where = build_table_where(_tbl("iso_datetime"), "incremental")
        assert "UPDATED_AT > '${LAST_WATERMARK__bi_account_role}'" in where
        assert "UPDATED_AT <= '${WM_CEILING__bi_account_role}'" in where

    def test_sequence_cursor_keeps_a_single_bound(self):
        where = build_table_where(
            _tbl("integer", watermark_column="ROW_ID"), "incremental",
        )
        assert "ROW_ID > '${LAST_WATERMARK__bi_account_role}'" in where
        assert "WM_CEILING" not in where

    def test_full_load_has_no_watermark_clause_at_all(self):
        # Per-table sync_mode wins over the pipeline's, so it has to be the
        # table that says full_load here.
        table = _tbl("iso_datetime", sync_mode="full_load")
        assert build_table_where(table, "incremental") == ""


def _hocon(where: str) -> str:
    return '{"query": "SELECT src.* FROM ADMIN.ACCOUNT_ROLE src WHERE ' + where + '"}'


class TestSubstitution:
    def test_ceiling_is_replaced_with_the_clock_value(self):
        out = _substitute_placeholders(
            _hocon(build_table_where(_tbl("yyyymmdd", watermark_column="DAY_KEY"),
                                     "incremental")),
            source_password="p", sink_password="s",
            last_watermark="20260901",
            per_table_watermarks={"bi_account_role": "20260901"},
            per_table_value_kinds={"bi_account_role": "yyyymmdd"},
        )
        assert "DAY_KEY > '20260901'" in out
        assert "DAY_KEY <= '" in out
        assert "WM_CEILING" not in out

    def test_clause_is_dropped_when_the_kind_has_no_ceiling(self):
        # The generator would not emit one for `integer`, but a pipeline saved
        # before the kind was corrected can still carry the placeholder.
        out = _substitute_placeholders(
            _hocon("ROW_ID > '${LAST_WATERMARK__bi_account_role}' "
                   "AND ROW_ID <= '${WM_CEILING__bi_account_role}'"),
            source_password="p", sink_password="s",
            last_watermark="500",
            per_table_watermarks={"bi_account_role": "500"},
            per_table_value_kinds={"bi_account_role": "integer"},
        )
        assert "ROW_ID > '500'" in out
        assert "WM_CEILING" not in out
        assert "<=" not in out
        # Dropping the clause must leave valid SQL, not a dangling AND.
        assert "AND \"" not in out and "AND ROW_ID <=" not in out

    def test_missing_kind_map_drops_the_clause_rather_than_leaking_it(self):
        out = _substitute_placeholders(
            _hocon(build_table_where(_tbl("iso_datetime"), "incremental")),
            source_password="p", sink_password="s",
            last_watermark="2026-09-01T00:00:00",
            per_table_watermarks={"bi_account_role": "2026-09-01T00:00:00"},
        )
        assert "WM_CEILING" not in out

    def test_backfill_range_wins_over_the_ceiling(self):
        # A backfill states its own explicit window; intersecting it with a
        # clock ceiling would silently trim the range the operator asked for.
        out = _substitute_placeholders(
            _hocon(build_table_where(_tbl("yyyymmdd", watermark_column="DAY_KEY"),
                                     "incremental")),
            source_password="p", sink_password="s",
            last_watermark="20260901",
            per_table_watermarks={"bi_account_role": "20260901"},
            per_table_value_kinds={"bi_account_role": "yyyymmdd"},
            backfill_from="20260610",
            backfill_to="20260612",
        )
        assert "DAY_KEY >= '20260610' AND DAY_KEY <= '20260612'" in out
        assert "WM_CEILING" not in out

    def test_first_run_strips_lower_bound_and_ceiling_together(self):
        out = _substitute_placeholders(
            _hocon(build_table_where(_tbl("iso_datetime"), "incremental")),
            source_password="p", sink_password="s",
            last_watermark="",
            per_table_watermarks={},
            per_table_value_kinds={"bi_account_role": "iso_datetime"},
        )
        assert "LAST_WATERMARK" not in out
        assert "WM_CEILING" not in out
