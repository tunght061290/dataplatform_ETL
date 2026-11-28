"""Tests for watermark_template — Jinja point + rolling window range forms.

[2026-06-24] Bổ sung tests cho `parse_watermark_window` (range form
`<lo>..<hi>`) — fix triệt để boundary bug + update detection cho batch
incremental.
"""
from __future__ import annotations

from datetime import date

import pytest

from app.services.watermark_template import (
    is_dynamic_watermark,
    parse_watermark_window,
    preview_watermark,
    render_watermark,
)


RUN_DATE = date(2026, 6, 24)


class TestIsDynamicWatermark:
    def test_literal_returns_false(self):
        assert is_dynamic_watermark("202605") is False
        assert is_dynamic_watermark("2026-06-24 00:00:00") is False

    def test_none_or_empty_returns_false(self):
        assert is_dynamic_watermark(None) is False
        assert is_dynamic_watermark("") is False

    def test_jinja_expr_returns_true(self):
        assert is_dynamic_watermark("{{ run_date() }}") is True
        assert is_dynamic_watermark("{% if x %}a{% endif %}") is True


class TestRenderWatermarkPoint:
    def test_literal_passthrough(self):
        assert render_watermark("202605") == "202605"

    def test_to_yyyymm(self):
        assert render_watermark(
            "{{ to_yyyymm(run_date) }}", run_date=RUN_DATE
        ) == "202606"

    def test_run_date_offset_prior_month(self):
        assert render_watermark(
            "{{ to_yyyymm(run_date_offset(months=-1)) }}", run_date=RUN_DATE
        ) == "202605"

    def test_rejects_injection_chars(self):
        # Render OK nhưng output có quote → ValueError ở charset check.
        with pytest.raises(ValueError):
            render_watermark("{{ \"'; DROP TABLE x;--\" }}", run_date=RUN_DATE)

    def test_defensive_rejects_range_form(self):
        # [2026-06-24] Range form gọi nhầm vào hàm point phải raise CLEAR error,
        # KHÔNG để user nhận thông báo regex khó hiểu.
        with pytest.raises(ValueError, match="range"):
            render_watermark(
                "{{ to_yyyymm(run_date_offset(months=-2)) }}..{{ to_yyyymm(run_date) }}",
                run_date=RUN_DATE,
            )


class TestParseWatermarkWindow:
    def test_literal_returns_none(self):
        # Literal point — caller giữ behavior cũ (floor mode).
        assert parse_watermark_window("202605") is None

    def test_dynamic_point_returns_none(self):
        assert parse_watermark_window(
            "{{ to_yyyymm(run_date) }}", run_date=RUN_DATE
        ) is None

    def test_dynamic_range_both_jinja(self):
        rng = parse_watermark_window(
            "{{ to_yyyymm(run_date_offset(months=-2)) }}"
            "..{{ to_yyyymm(run_date) }}",
            run_date=RUN_DATE,
        )
        assert rng == ("202604", "202606")

    def test_range_fixed_start_dynamic_end(self):
        rng = parse_watermark_window(
            "202509..{{ to_yyyymm(run_date) }}",
            run_date=RUN_DATE,
        )
        assert rng == ("202509", "202606")

    def test_range_dynamic_start_fixed_end(self):
        rng = parse_watermark_window(
            "{{ to_yyyymm(run_date_offset(months=-3)) }}..202612",
            run_date=RUN_DATE,
        )
        assert rng == ("202603", "202612")

    def test_literal_range_rejected(self):
        # Cả 2 đều literal = vô nghĩa (không advance theo run_date).
        with pytest.raises(ValueError, match="literal..literal"):
            parse_watermark_window("202509..202606")

    def test_empty_half_rejected(self):
        with pytest.raises(ValueError, match="thiếu một nửa"):
            parse_watermark_window(
                "..{{ to_yyyymm(run_date) }}", run_date=RUN_DATE
            )
        with pytest.raises(ValueError, match="thiếu một nửa"):
            parse_watermark_window(
                "{{ to_yyyymm(run_date) }}..", run_date=RUN_DATE
            )

    def test_no_separator_returns_none(self):
        assert parse_watermark_window("") is None
        assert parse_watermark_window(None) is None

    def test_range_runs_charset_check_on_literal(self):
        # Literal nửa nào có ký tự injection cũng bị chặn.
        with pytest.raises(ValueError, match="lo="):
            parse_watermark_window(
                "BAD;DROP..{{ to_yyyymm(run_date) }}", run_date=RUN_DATE
            )


class TestPreviewWatermark:
    def test_empty(self):
        out = preview_watermark("")
        assert out == {
            "is_dynamic": False,
            "is_range": False,
            "resolved": "",
            "error": None,
        }

    def test_literal_point(self):
        out = preview_watermark("202605")
        assert out["is_dynamic"] is False
        assert out["is_range"] is False
        assert out["resolved"] == "202605"
        assert out["error"] is None

    def test_dynamic_point(self):
        out = preview_watermark(
            "{{ to_yyyymm(run_date) }}", run_date=RUN_DATE
        )
        assert out["is_dynamic"] is True
        assert out["is_range"] is False
        assert out["resolved"] == "202606"

    def test_dynamic_range(self):
        out = preview_watermark(
            "{{ to_yyyymm(run_date_offset(months=-2)) }}"
            "..{{ to_yyyymm(run_date) }}",
            run_date=RUN_DATE,
        )
        assert out["is_dynamic"] is True
        assert out["is_range"] is True
        assert out["resolved"] == "202604..202606"
        assert out["error"] is None

    def test_invalid_range_returns_error(self):
        out = preview_watermark("..{{ run_date }}", run_date=RUN_DATE)
        assert out["is_range"] is True
        assert out["resolved"] is None
        assert "thiếu" in out["error"]
