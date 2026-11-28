import uuid
from decimal import Decimal

import pytest

from app.core.exceptions import ValidationException
from app.models.pipeline_table import PipelineTable
from app.services.recon_auto_sql import derive_condition, derive_source_sql
from app.services.reconciliation_service import _coerce_probe_int, _row_cell
from app.services.reconciliation_validator import (
    validate_count_condition,
    validate_count_source_sql,
)


def _pt(watermark_column: str, data_type: str) -> PipelineTable:
    return PipelineTable(
        pipeline_id=uuid.uuid4(),
        source_schema="OCDM_STAGE",
        source_table="DWB_DATA_HRM",
        sink_table="bi_ocdm_stage_dwb_data_hrm",
        field_mappings=[],
        sync_mode="incremental",
        watermark_column=watermark_column,
        source_schema_snapshot=[
            {"name": watermark_column, "data_type": data_type, "is_nullable": True}
        ],
    )


def test_oracle_numeric_day_key_uses_yyyymmdd_key_window() -> None:
    pt = _pt("DAY_KEY", "NUMBER(8,0)")

    source_sql = derive_source_sql(pt, "oracle")
    condition = derive_condition(pt)

    assert "TRUNC(DAY_KEY)" not in source_sql
    assert (
        "DAY_KEY >= TO_NUMBER(TO_CHAR(TO_DATE(:ngay, 'YYYY-MM-DD'), 'YYYYMMDD'))"
        in source_sql
    )
    assert (
        "DAY_KEY < TO_NUMBER(TO_CHAR(TO_DATE(:ngay, 'YYYY-MM-DD') + 1, "
        "'YYYYMMDD'))"
        in source_sql
    )
    assert (
        "DAY_KEY >= CAST(DATE_FORMAT(DATE(:ngay), '%Y%m%d') AS BIGINT)"
        in condition
    )
    assert (
        "DAY_KEY < CAST(DATE_FORMAT(DATE_ADD(DATE(:ngay), INTERVAL 1 DAY), "
        "'%Y%m%d') AS BIGINT)"
        in condition
    )
    validate_count_source_sql(source_sql)
    validate_count_condition(condition)


def test_oracle_numeric_month_key_uses_yyyymm_equality() -> None:
    pt = _pt("MO_KEY", "NUMBER(6,0)")

    source_sql = derive_source_sql(pt, "oracle")
    condition = derive_condition(pt)

    assert (
        "MO_KEY = TO_NUMBER(TO_CHAR(TO_DATE(:ngay, 'YYYY-MM-DD'), 'YYYYMM'))"
        in source_sql
    )
    assert "MO_KEY = CAST(DATE_FORMAT(DATE(:ngay), '%Y%m') AS BIGINT)" in condition
    validate_count_source_sql(source_sql)
    validate_count_condition(condition)


def test_oracle_date_watermark_keeps_date_window() -> None:
    pt = _pt("UPDATED_AT", "TIMESTAMP(6)")

    source_sql = derive_source_sql(pt, "oracle")

    assert "TRUNC(UPDATED_AT) >= TO_DATE(:ngay, 'YYYY-MM-DD')" in source_sql
    validate_count_source_sql(source_sql)


def test_sqlserver_numeric_day_key_passes_validator() -> None:
    pt = _pt("DAY_KEY", "int")

    source_sql = derive_source_sql(pt, "sqlserver")

    assert "/* AUTO:incremental:sqlserver */" in source_sql
    assert "DAY_KEY >= CAST(FORMAT(CAST(:ngay AS date), 'yyyyMMdd') AS BIGINT)" in source_sql
    assert (
        "DAY_KEY < CAST(FORMAT(DATEADD(day, 1, CAST(:ngay AS date)), "
        "'yyyyMMdd') AS BIGINT)"
        in source_sql
    )
    validate_count_source_sql(source_sql)


def test_numeric_watermark_without_date_key_name_fails_clear() -> None:
    pt = _pt("OFFSET_ID", "NUMBER")

    with pytest.raises(ValidationException, match="watermark numeric"):
        derive_source_sql(pt, "oracle")


def test_probe_int_coercion_accepts_common_wrapped_shapes() -> None:
    assert _coerce_probe_int(Decimal("12"), "count") == 12
    assert _coerce_probe_int({"data": "123"}, "count") == 123
    assert _coerce_probe_int(["456"], "count") == 456
    assert _row_cell({"COUNT(*)": Decimal("7")}, 0, "dest count") == Decimal("7")
