"""Oracle DATE/TIMESTAMP watermark bounds are spelled with TO_DATE.

The SeaTunnel JDBC session converts text with NLS_DATE_FORMAT `DD-MON-RR`, so
`NGAY_CN >= '2026-09-26'` failed with ORA-01861 on BSS (2026-09-27). Every
bound the planner writes for such a table — cursor, ceiling, first-run floor,
rolling window, backfill — must come out as an explicit conversion instead.
"""
from types import SimpleNamespace

import pytest

from app.core.exceptions import ValidationException
from app.services.codegen.seatunnel_generator import build_table_where
from app.services.oracle_watermark_literal import oracle_temporal_literal
from app.services.pipeline_run_service import _substitute_placeholders

SINK = "BSS_CSS_GHTT_CHUYENDOI"


def _where(kind: str = "iso_date") -> str:
    table = SimpleNamespace(
        source_schema="CSS",
        source_table="GHTT_CHUYENDOI",
        sink_table=SINK,
        field_mappings=[],
        where_filter=None,
        sync_mode="incremental",
        watermark_column="NGAY_CN",
        watermark_value_kind=kind,
        sink_version=1,
    )
    return build_table_where(table, "incremental")


def _sub(where: str, *, db: str = "oracle", kind: str = "iso_date", **kw) -> str:
    return _substitute_placeholders(
        where,
        source_password="",
        sink_password="",
        last_watermark="",
        per_table_value_kinds={SINK: kind},
        source_db_type=db,
        **kw,
    )


class TestLiteral:
    @pytest.mark.parametrize("raw,expected", [
        ("2026-09-26", "TO_DATE('2026-09-26 00:00:00', 'YYYY-MM-DD HH24:MI:SS')"),
        ("2026-09-26 13:45:07", "TO_DATE('2026-09-26 13:45:07', 'YYYY-MM-DD HH24:MI:SS')"),
        ("2026-09-26T13:45:07", "TO_DATE('2026-09-26 13:45:07', 'YYYY-MM-DD HH24:MI:SS')"),
        (
            "2026-09-26 13:45:07.250000",
            "TO_TIMESTAMP('2026-09-26 13:45:07.250000', 'YYYY-MM-DD HH24:MI:SS.FF6')",
        ),
    ])
    def test_iso_text_becomes_an_explicit_conversion(self, raw, expected):
        assert oracle_temporal_literal(raw) == expected

    def test_an_offset_is_moved_to_utc_first(self):
        # The lake keeps the Oracle wall clock as a UTC instant.
        assert oracle_temporal_literal("2026-09-26 07:00:00+07:00") == (
            "TO_DATE('2026-09-26 00:00:00', 'YYYY-MM-DD HH24:MI:SS')"
        )

    def test_basic_iso_form_is_the_same_day(self):
        assert oracle_temporal_literal("20260926") == (
            "TO_DATE('2026-09-26 00:00:00', 'YYYY-MM-DD HH24:MI:SS')"
        )

    @pytest.mark.parametrize("raw", ["26-SEP-26", "", "2026-09-26'; DROP"])
    def test_anything_else_is_refused(self, raw):
        with pytest.raises(ValidationException):
            oracle_temporal_literal(raw)


class TestSubstitution:
    def test_rolling_window_uses_to_date_on_both_ends(self):
        # Days 26 and 27, whole: up to 00:00 of the 28th (test_date_whole_days).
        out = _sub(_where(), backfill_ranges_by_sink={SINK: ("2026-09-26", "2026-09-27")})
        assert out == (
            "NGAY_CN >= TO_DATE('2026-09-26 00:00:00', 'YYYY-MM-DD HH24:MI:SS') "
            "AND NGAY_CN < TO_DATE('2026-09-28 00:00:00', 'YYYY-MM-DD HH24:MI:SS')"
        )

    def test_pipeline_backfill_uses_to_date(self):
        out = _sub(_where(), backfill_from="2026-09-01", backfill_to="2026-09-02")
        assert "NGAY_CN >= TO_DATE('2026-09-01 00:00:00'" in out
        assert "NGAY_CN < TO_DATE('2026-09-03 00:00:00'" in out
        assert "'2026-09-0" not in out.replace("TO_DATE('2026-09-0", "")

    def test_cursor_and_ceiling_use_to_date(self):
        out = _sub(
            _where("iso_datetime"),
            per_table_watermarks={SINK: "2026-09-26 23:59:59"},
        )
        assert out.startswith(
            "NGAY_CN > TO_DATE('2026-09-26 23:59:59', 'YYYY-MM-DD HH24:MI:SS') "
            "AND NGAY_CN <= TO_DATE("
        )
        assert "${" not in out

    def test_first_run_floor_uses_to_date(self):
        out = _sub(_where(), per_table_initial={SINK: "2026-09-01"})
        assert out.startswith(
            "NGAY_CN >= TO_DATE('2026-09-01 00:00:00', 'YYYY-MM-DD HH24:MI:SS')"
        )

    def test_other_sources_keep_quoted_text(self):
        out = _sub(
            _where(), db="postgresql",
            backfill_ranges_by_sink={SINK: ("2026-09-26", "2026-09-27")},
        )
        assert out == "NGAY_CN >= '2026-09-26' AND NGAY_CN < '2026-09-28'"

    def test_oracle_date_keys_stored_as_numbers_are_untouched(self):
        out = _sub(
            _where("yyyymmdd"), kind="yyyymmdd",
            backfill_ranges_by_sink={SINK: ("20260926", "20260926")},
        )
        assert out == "NGAY_CN >= '20260926' AND NGAY_CN <= '20260926'"
