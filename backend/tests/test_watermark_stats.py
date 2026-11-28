"""Watermark format from Oracle optimizer statistics instead of a row sample."""
import asyncio
import threading
from decimal import Decimal

import pytest

from app.services.codegen import watermark_probe
from app.services.codegen.source_probe import run_oracle_probe
from app.services.codegen.watermark_probe import classify_sample, probe_watermark_column
from app.services.codegen.watermark_stats import (
    classify_stats,
    decode_oracle_bound,
    decode_oracle_number,
)

# LOW_VALUE / HIGH_VALUE of OCDM_STAGE.BI_DDM_SUBSCRIPTION_LOG.DAY_KEY on BI (29/09/2026).
BI_DAY_KEY_LOW = b"\xc4\x15\x1a\n\x0f"
BI_DAY_KEY_HIGH = b"\xc4\x15\x1b\x08\x16"


class TestDecodeOracleRaw:
    def test_number_bounds_read_back_as_the_day_keys_they_are(self):
        assert decode_oracle_number(BI_DAY_KEY_LOW) == 20250914
        assert decode_oracle_number(BI_DAY_KEY_HIGH) == 20260721

    @pytest.mark.parametrize("raw, value", [
        (b"\x80", Decimal(0)),
        (b"\x3e\x64\x66", Decimal(-1)),
        (b"\xc1\x02\x33", Decimal("1.5")),
        (b"\xc3\x15\x1b\x08", Decimal(202607)),
    ])
    def test_number_edge_shapes(self, raw, value):
        assert decode_oracle_number(raw) == value

    def test_bounds_are_rendered_in_the_columns_own_shape(self):
        assert decode_oracle_bound("NUMBER", BI_DAY_KEY_LOW) == "20250914"
        assert decode_oracle_bound("NUMBER", b"\xc1\x02\x33") == "1.5"
        assert decode_oracle_bound("VARCHAR2", b"202607") == "202607"
        assert decode_oracle_bound("NVARCHAR2", "2026-07-01".encode("utf-16-be")) == "2026-07-01"
        assert decode_oracle_bound(
            "DATE", bytes([120, 126, 7, 21, 16, 58, 52]),
        ) == "2026-07-21 15:57:51"
        assert decode_oracle_bound("TIMESTAMP(6)", bytes([120, 126, 7, 21, 1, 1, 1])) == "2026-07-21 00:00:00"

    def test_cached_type_labels_with_arguments_decode_the_same(self):
        assert decode_oracle_bound("NUMBER(8,0)", BI_DAY_KEY_LOW) == "20250914"
        assert decode_oracle_bound("VARCHAR2(8)", b"20260701") == "20260701"
        assert decode_oracle_bound("TIMESTAMP(6) WITH TIME ZONE", bytes(13)) is None

    def test_unreadable_bounds_say_nothing_rather_than_guess(self):
        assert decode_oracle_bound("BLOB", b"\x00") is None
        assert decode_oracle_bound("DATE", b"\x01\x02") is None
        assert decode_oracle_bound("NUMBER", None) is None


class TestClassifyStats:
    def test_bi_day_key_is_a_calendar_day(self):
        out = classify_stats(low="20250914", high="20260721", num_distinct=311, num_nulls=0)
        assert (out["encoding"], out["grain"], out["source"]) == ("yyyymmdd", "day", "stats")
        assert out["examples"] == ["20250914", "20260721"]
        assert out["null_in_sample"] == 0

    def test_a_month_written_as_its_first_day_stays_a_month(self):
        out = classify_stats(low="20250101", high="20260901", num_distinct=21, num_nulls=0)
        assert (out["encoding"], out["grain"], out["anchor"]) == ("yyyymmdd", "month", "period_start")

    def test_daily_values_whose_bounds_happen_to_be_the_first_are_still_days(self):
        out = classify_stats(low="20250101", high="20260901", num_distinct=600, num_nulls=0)
        assert (out["grain"], out["anchor"]) == ("day", None)

    def test_six_digit_month(self):
        out = classify_stats(low="201901", high="202607", num_distinct=91, num_nulls=0)
        assert (out["encoding"], out["grain"]) == ("yyyymm", "month")

    def test_more_distinct_values_than_the_range_holds_is_not_a_date(self):
        out = classify_stats(low="200001", high="202607", num_distinct=5000, num_nulls=0)
        assert out["encoding"] == "integer"
        assert out["grain"] is None

    def test_a_sequence_is_an_integer(self):
        out = classify_stats(low="1", high="987654", num_distinct=900000, num_nulls=0)
        assert out["encoding"] == "integer"
        assert out["monotonic_hint"] is None

    def test_unknown_member_key_does_not_hide_the_date_shape(self):
        out = classify_stats(low="-1", high="20260721", num_distinct=400, num_nulls=0)
        assert out["encoding"] == "yyyymmdd"

    def test_open_ended_key_does_not_hide_the_date_shape(self):
        out = classify_stats(low="20250914", high="99999999", num_distinct=312, num_nulls=0)
        assert out["encoding"] == "yyyymmdd"
        out = classify_stats(low="202401", high="999999", num_distinct=30, num_nulls=0)
        assert out["encoding"] == "yyyymm"

    def test_a_status_code_is_flagged(self):
        out = classify_stats(low="1", high="9", num_distinct=5, num_nulls=0)
        assert out["monotonic_hint"] == "low_cardinality"


def test_sample_ignores_unknown_member_keys():
    out = classify_sample(["-1", "0", "20260901", "99999999", "20260915"])
    assert (out["encoding"], out["grain"]) == ("yyyymmdd", "day")


def test_nothing_but_placeholder_keys_is_not_a_date():
    assert classify_sample(["99999999", "0"])["encoding"] == "integer"
    assert classify_stats(low="-1", high="99999999", num_distinct=2, num_nulls=0)["encoding"] != "yyyymmdd"


class TestProbeOrder:
    @pytest.mark.asyncio
    async def test_crawler_bounds_answer_without_touching_the_source(self, monkeypatch):
        async def never(*_a):
            raise AssertionError("source must not be queried")

        monkeypatch.setattr(watermark_probe, "probe_oracle_stats", never)
        monkeypatch.setattr(watermark_probe, "_run", never)
        out = await probe_watermark_column(
            db_type="oracle", params={}, schema="OCDM_STAGE",
            table="BI_DDM_SUBSCRIPTION_LOG", column="DAY_KEY",
            cached_column={
                "name": "DAY_KEY", "data_type": "NUMBER", "num_distinct": 311,
                "num_nulls": 0, "low_value": "20250914", "high_value": "20260721",
            },
        )
        assert out["ok"] and out["source"] == "stats"
        assert (out["encoding"], out["grain"]) == ("yyyymmdd", "day")

    @pytest.mark.asyncio
    async def test_live_statistics_are_decoded_with_the_cached_type(self, monkeypatch):
        seen = {}

        async def stats(params, schema, table, column, data_type):
            seen["data_type"] = data_type
            return None

        async def rows(*_a):
            return ["20260901"], 0

        monkeypatch.setattr(watermark_probe, "probe_oracle_stats", stats)
        monkeypatch.setattr(watermark_probe, "_run", rows)
        await probe_watermark_column(
            db_type="oracle", params={}, schema="S", table="T", column="C",
            cached_column={"name": "C", "data_type": "NUMBER(8,0)"},
        )
        assert seen["data_type"] == "NUMBER(8,0)"

    @pytest.mark.asyncio
    async def test_slow_dictionary_still_leaves_room_for_the_sample(self, monkeypatch):
        async def stats(*_a):
            raise TimeoutError

        async def rows(*_a):
            return ["202607"], 0

        monkeypatch.setattr(watermark_probe, "probe_oracle_stats", stats)
        monkeypatch.setattr(watermark_probe, "_run", rows)
        out = await probe_watermark_column(
            db_type="oracle", params={}, schema="S", table="T", column="C",
        )
        assert out["ok"] and out["source"] == "sample" and out["encoding"] == "yyyymm"

    @pytest.mark.asyncio
    async def test_oracle_statistics_answer_without_reading_rows(self, monkeypatch):
        async def stats(*_a):
            return classify_stats(low="20250914", high="20260721", num_distinct=311, num_nulls=0)

        async def rows(*_a):
            raise AssertionError("business table must not be read")

        monkeypatch.setattr(watermark_probe, "probe_oracle_stats", stats)
        monkeypatch.setattr(watermark_probe, "_run", rows)
        out = await probe_watermark_column(
            db_type="oracle", params={}, schema="OCDM_STAGE",
            table="BI_DDM_SUBSCRIPTION_LOG", column="DAY_KEY",
        )
        assert out["ok"] and out["source"] == "stats" and out["encoding"] == "yyyymmdd"
        assert (out["low"], out["high"]) == ("20250914", "20260721")

    @pytest.mark.asyncio
    async def test_unanalysed_column_falls_back_to_a_sample(self, monkeypatch):
        async def no_stats(*_a):
            return None

        async def rows(*_a):
            return ["202607", "202608"], 0

        monkeypatch.setattr(watermark_probe, "probe_oracle_stats", no_stats)
        monkeypatch.setattr(watermark_probe, "_run", rows)
        out = await probe_watermark_column(
            db_type="oracle", params={}, schema="S", table="T", column="KY_CUOC",
        )
        assert out["ok"] and out["source"] == "sample" and out["encoding"] == "yyyymm"


class TestCrawlerCachesBounds:
    def _assemble(self, stat_rows):
        from app.services.catalog_crawler import _oracle_assemble_batch

        tables = [{"schema_name": "OCDM_STAGE", "table_name": "T"}]
        col_rows = [("OCDM_STAGE", "T", "DAY_KEY", "NUMBER", 22, None, None, "Y", 1)]
        return _oracle_assemble_batch(tables, col_rows, [], stat_rows=stat_rows)[0]["columns"][0]

    def test_statistics_bounds_are_decoded_into_the_column(self):
        col = self._assemble([
            ("OCDM_STAGE", "T", "DAY_KEY", 311, 0, BI_DAY_KEY_LOW, BI_DAY_KEY_HIGH),
        ])
        assert (col["low_value"], col["high_value"], col["num_distinct"]) == ("20250914", "20260721", 311)

    def test_unanalysed_column_has_no_bounds(self):
        col = self._assemble([])
        assert col["low_value"] is None and col["high_value"] is None

    def test_learning_bounds_rewrites_a_cached_row_once(self):
        from app.repositories.catalog_repository import _layout_signature

        cached = [{"name": "DAY_KEY", "num_distinct": 311, "num_nulls": 0}]
        fresh = [{**cached[0], "low_value": "20250914", "high_value": "20260721"}]
        assert _layout_signature(cached) != _layout_signature(fresh)
        assert _layout_signature(fresh) == _layout_signature([dict(fresh[0])])


class TestDetectorTrustsTheValues:
    def _candidate(self, name, data_type, low, high, ndv):
        from app.services.incremental_detector import _candidate_model

        return _candidate_model({
            "name": name, "data_type": data_type, "num_distinct": ndv, "num_nulls": 0,
            "low_value": low, "high_value": high,
        }, "")

    def test_day_key_is_proven_a_day(self):
        c = self._candidate("DAY_KEY", "NUMBER", "20250914", "20260721", 311)
        assert (c.value_kind, c.requires_format_confirmation) == ("yyyymmdd", False)
        assert c.value_profile.encoding == "yyyymmdd" and c.value_profile.source == "stats"

    def test_ambiguous_period_name_is_settled_without_asking(self):
        c = self._candidate("KY_CUOC", "NUMBER", "202401", "202607", 31)
        assert (c.value_kind, c.requires_format_confirmation) == ("yyyymm", False)
        assert c.watermark_confidence == "proven"

    def test_month_written_as_a_date_keeps_its_grain(self):
        c = self._candidate("KY_CUOC", "NUMBER(8,0)", "20250101", "20260901", 21)
        assert c.value_kind == "yyyymmdd"
        assert (c.value_profile.grain, c.value_profile.anchor) == ("month", "period_start")

    def test_date_named_surrogate_key_is_a_number(self):
        c = self._candidate("NGAY_ID", "NUMBER(10,0)", "1", "4567", 4567)
        assert c.value_kind == "integer"

    def test_without_statistics_the_name_still_decides(self):
        c = self._candidate("KY_CUOC", "NUMBER", None, None, None)
        assert c.value_kind == "date_key" and c.value_profile is None


class TestProbeQueue:
    @pytest.mark.asyncio
    async def test_second_probe_on_a_busy_source_waits_its_turn(self):
        release = threading.Event()

        def slow(params, *, request):
            release.wait(2)
            return "first"

        def fast(params, *, request):
            return "second"

        params = {"host": "queue-test"}
        first = asyncio.create_task(run_oracle_probe(params, slow, timeout=3))
        await asyncio.sleep(0.05)
        second = asyncio.create_task(run_oracle_probe(params, fast, timeout=3))
        await asyncio.sleep(0.05)
        assert not second.done()
        release.set()
        assert await first == "first"
        assert await second == "second"

    @pytest.mark.asyncio
    async def test_waiting_is_bounded_by_the_callers_deadline(self):
        release = threading.Event()

        def slow(params, *, request):
            release.wait(2)

        params = {"host": "queue-deadline"}
        first = asyncio.create_task(run_oracle_probe(params, slow, timeout=3))
        await asyncio.sleep(0.05)
        with pytest.raises(TimeoutError):
            await run_oracle_probe(params, lambda p, *, request: None, timeout=0.1)
        release.set()
        await first


def test_a_text_bound_never_carries_a_nul_character():
    """chr(0) in a VARCHAR2 LOW_VALUE reached the catalog cache and failed the
    whole crawl (Postgres cannot store it in JSONB)."""
    assert decode_oracle_bound("VARCHAR2(10)", b"A\x00B") == "AB"
    assert decode_oracle_bound("CHAR(2)", b"\x00\x00") is None
    assert decode_oracle_bound("NVARCHAR2(4)", "A\x00".encode("utf-16-be")) == "A"
