"""Which columns an operator is allowed to pick as a watermark.

The rule under test is a portability rule. Selectability must depend on the
column TYPE — can these values be put in order — and never on whether the
column's name happens to appear in a dictionary, because the dictionary is
this estate's vocabulary and the product ships to estates that name things in
other languages. Naming still ranks and warns, through `watermark_confidence`.

No other platform gates this: AWS Glue documents the monotonicity requirement
and lets you set the key anyway, and Databricks answers a bad choice with
INVALID_CURSOR_COLUMNS when the pipeline runs rather than hiding the option.
"""
import pytest

from app.services.incremental_detector import (
    watermark_column_capability,
    watermark_confidence,
)


def _eligible(name, dtype):
    return watermark_column_capability(name, dtype)[1]


class TestSelectableAcrossNamingConventions:
    """A period column stays selectable whatever language named it."""

    @pytest.mark.parametrize("name", [
        "PRD_ID",             # generic, no vocabulary at all
        "FATURA_DONEMI",      # Turkish — billing period
        "ABRECHNUNGSMONAT",   # German — billing month
        "PERIODO_FATTURA",    # Italian
        "KY_CUOC",            # Vietnamese — the local convention
    ])
    def test_numeric_period_column_is_selectable(self, name):
        assert _eligible(name, "NUMBER(8,0)") is True

    def test_unknown_vocabulary_is_flagged_unverified_not_blocked(self):
        kind, eligible, needs_confirmation, hint = watermark_column_capability(
            "PRD_ID", "NUMBER(8,0)",
        )
        assert eligible is True
        # A plain numeric counter carries no date format to confirm — the
        # wizard must not gate on a question that has no meaning here. The
        # caveat about append-only stays in the hint.
        assert needs_confirmation is False
        assert watermark_confidence("PRD_ID", "NUMBER(8,0)") == "unverified"
        # The warning has to say what the operator should check, not just refuse.
        assert "dùng lại" in hint

    def test_known_vocabulary_is_proven(self):
        assert watermark_confidence("KY_CUOC", "NUMBER(8,0)") == "proven"
        assert watermark_confidence("DAY_KEY", "NUMBER(8,0)") == "proven"
        assert watermark_confidence("UPDATED_AT", "TIMESTAMP(6)") == "proven"

    def test_a_timestamp_is_proven_without_any_naming_help(self):
        # The type alone orders these, so vocabulary is irrelevant.
        assert watermark_confidence("XYZZY", "TIMESTAMP(6)") == "proven"
        assert watermark_confidence("XYZZY", "DATE") == "proven"


class TestGenuinelyUnusableTypes:
    """Values that cannot carry a forward-moving cursor stay out."""

    @pytest.mark.parametrize("dtype", ["BOOLEAN", "TINYINT(1)"])
    def test_two_valued_flag_is_rejected(self, dtype):
        kind, eligible, _, hint = watermark_column_capability("IS_ACTIVE", dtype)
        assert eligible is False
        assert "hai giá trị" in hint

    @pytest.mark.parametrize("dtype", ["CLOB", "BLOB", "RAW(16)", "XMLTYPE"])
    def test_unorderable_type_is_rejected(self, dtype):
        assert _eligible("PAYLOAD", dtype) is False

    @pytest.mark.parametrize("name", ["TEN_TT", "MA_TT_NEO", "NAME", "STATUS"])
    def test_plain_text_is_rejected_and_points_at_the_source_filter(self, name):
        """Alphabetical order is not chronological order.

        `TEN_TT > 'Đang hoạt động'` skips every row sorting before it and
        'B10' sorts before 'B9', so a text cursor drops rows without ever
        failing. Confluent's JDBC Source connector accepts only a numeric or
        timestamp cursor and validates the type; we do the same.
        """
        kind, eligible, _, hint = watermark_column_capability(name, "VARCHAR2(200)")
        assert eligible is False
        # Refusing is only half the job — say where the need actually belongs.
        assert "Lọc thêm" in hint

    @pytest.mark.parametrize("name,expected_kind", [
        ("NGAY_TAO", "yyyymmdd"),      # name says day, stored as text
        ("UPDATED_AT", "iso_datetime"),  # name says timestamp, stored as text
        ("KY_DOI_SOAT", "date_key"),   # name says period, encoding still open
    ])
    def test_text_that_demonstrably_holds_a_date_stays_selectable(
        self, name, expected_kind,
    ):
        """A zero-padded date in a VARCHAR does order correctly.

        The refusal above is about text with no date evidence. Legacy estates
        really do keep `20260815` in a VARCHAR2(8), and that column is a
        perfectly good cursor.
        """
        kind, eligible, _, _ = watermark_column_capability(name, "VARCHAR2(20)")
        assert kind == expected_kind
        assert eligible is True


class TestMissingMetadata:
    """A column with no cached type belongs to the operator's judgement."""

    def test_unknown_type_stays_selectable_with_a_prompt_to_recrawl(self):
        kind, eligible, needs_confirmation, hint = watermark_column_capability(
            "SOME_COLUMN", None,
        )
        assert eligible is True
        # Missing type is not the same as ambiguous date encoding. Nothing to
        # confirm here — the operator picks it, the hint suggests recrawling.
        assert needs_confirmation is False
        assert "Crawl" in hint
        assert watermark_confidence("SOME_COLUMN", None) == "unverified"
