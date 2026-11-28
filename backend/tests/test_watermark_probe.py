"""Deriving grain, encoding and anchor from the values themselves.

The wizard's current answer comes from the column's name and declared type,
which is a statement about one estate's conventions. Reading the values works
the same everywhere, and settles the case the name cannot: the same
`NUMBER(8,0)` is a calendar day in one system and a billing month written as a
date in another.
"""
import pytest

from app.services.codegen.watermark_probe import (
    UnsafeIdentifier,
    classify_sample,
    null_count_sql,
    sample_sql,
)


class TestClassifyPeriodShapes:
    def test_six_digits_is_a_month(self):
        out = classify_sample(["202601", "202602", "202603"])
        assert out["grain"] == "month"
        assert out["encoding"] == "yyyymm"

    def test_eight_digits_spread_across_a_month_is_a_day(self):
        out = classify_sample(["20260901", "20260914", "20260930", "20260907"])
        assert out["grain"] == "day"
        assert out["encoding"] == "yyyymmdd"
        assert out["anchor"] is None

    def test_eight_digits_always_ending_01_is_a_month_anchored_to_its_start(self):
        # The KY_CUOC case: a billing period written as a date. Read as a day
        # grain, the generated period list names days that do not exist.
        out = classify_sample(["20260501", "20260601", "20260701", "20260801"])
        assert out["grain"] == "month"
        assert out["encoding"] == "yyyymmdd"
        assert out["anchor"] == "period_start"

    def test_eight_digits_landing_on_month_ends_is_anchored_to_the_end(self):
        out = classify_sample(["20260630", "20260731", "20260831", "20260228"])
        assert out["grain"] == "month"
        assert out["anchor"] == "period_end"

    def test_a_single_first_of_month_value_is_not_enough_to_claim_a_day_grain(self):
        # One distinct value that happens to be the 1st still reads as a month;
        # the operator can override, and over-reporting month here is the safe
        # direction because a month window covers a day window.
        out = classify_sample(["20260701"] * 50)
        assert out["grain"] == "month"
        assert out["anchor"] == "period_start"


class TestClassifyDateAndTimeShapes:
    def test_iso_date(self):
        out = classify_sample(["2026-09-01", "2026-09-14", "2026-09-30"])
        assert out["encoding"] == "iso_date"
        assert out["grain"] == "day"

    def test_iso_datetime(self):
        out = classify_sample(["2026-09-01T08:00:00", "2026-09-01T09:30:00"])
        assert out["encoding"] == "iso_datetime"
        assert out["grain"] == "day"

    def test_iso_dates_all_on_the_first_read_as_a_month(self):
        out = classify_sample(["2026-07-01", "2026-08-01", "2026-09-01"])
        assert out["grain"] == "month"
        assert out["anchor"] == "period_start"


class TestClassifyNonDateShapes:
    def test_wide_spread_of_integers_reads_as_a_sequence(self):
        out = classify_sample([str(n) for n in range(1000, 1200)])
        assert out["encoding"] == "integer"
        assert out["monotonic_hint"] == "sequence_like"

    def test_a_handful_of_repeating_codes_reads_as_a_category(self):
        # The case AWS Glue warns about: values reused across the dataset, so
        # `> watermark` would skip rows. Worth surfacing, not worth blocking.
        out = classify_sample(["1", "2", "3"] * 100)
        assert out["encoding"] == "integer"
        assert out["monotonic_hint"] == "low_cardinality"

    def test_free_text_is_reported_as_text_with_no_grain(self):
        out = classify_sample(["hà nội", "đà nẵng", "cần thơ"])
        assert out["encoding"] == "text"
        assert out["grain"] is None

    def test_empty_sample_asserts_nothing(self):
        out = classify_sample([])
        assert out["sampled"] == 0
        assert out["grain"] is None
        assert out["encoding"] is None


class TestEvidenceIsReturned:
    def test_examples_and_counts_come_back_for_the_operator_to_see(self):
        out = classify_sample(["20260701", "20260701", "20260801"])
        assert out["sampled"] == 3
        assert out["distinct"] == 2
        assert out["examples"] == ["20260701", "20260801"]


class TestFailurePathShape:
    @pytest.mark.asyncio
    async def test_a_failed_probe_still_returns_every_key(self):
        # Consumers read `grain` before checking `ok`; a failure must give them
        # None rather than a KeyError.
        from app.services.codegen.watermark_probe import probe_watermark_column

        out = await probe_watermark_column(
            db_type="oracle", params={}, schema="ADMIN", table="T",
            column="BAD COLUMN NAME",
        )
        assert out["ok"] is False
        assert out["error"]
        for key in ("grain", "encoding", "anchor", "sampled", "distinct",
                    "examples", "monotonic_hint", "null_in_sample"):
            assert key in out


class TestSqlSafety:
    @pytest.mark.parametrize("bad", [
        "COL; DROP TABLE X", "COL'", "1COL", "", "COL-NAME", "a b",
    ])
    def test_identifiers_are_rejected_not_escaped(self, bad):
        with pytest.raises(UnsafeIdentifier):
            sample_sql("oracle", "ADMIN", "T", bad)

    def test_oracle_stops_after_the_sample_instead_of_sorting_the_table(self):
        sql = sample_sql("oracle", "ADMIN", "ACCOUNT_ROLE", "KY_CUOC")
        assert "ROWNUM <= 2000" in sql
        assert "ORDER BY" not in sql
        assert "IS NOT NULL" not in sql

    def test_each_dialect_uses_its_own_row_limit(self):
        assert "LIMIT 2000" in sample_sql("postgresql", "public", "t", "c")
        assert "TOP 2000" in sample_sql("sqlserver", "dbo", "t", "c")
        assert "LIMIT 2000" in sample_sql("mysql", None, "t", "c")

    def test_table_without_schema_is_not_prefixed_with_a_stray_dot(self):
        assert " FROM t " in sample_sql("mysql", None, "t", "c")

    def test_null_probe_is_bounded_the_same_way(self):
        assert "ROWNUM <= 2000" in null_count_sql("oracle", "ADMIN", "T", "C")
        assert "LIMIT 2000" in null_count_sql("postgresql", "public", "t", "c")
