"""Lake targets are named UPPERCASE like the SingleStore deployment (2026-09-26)."""
from __future__ import annotations

from app.schemas.pipeline import PipelineTableCreate
from app.services.pipeline_service import _apply_lake_sink_convention


def _t(table: str, sink: str | None = None, schema: str = "OCDM_STAGE") -> PipelineTableCreate:
    # The API requires a sink name (the wizard always sends its default); an
    # empty one only reaches the helper from internal callers, so it is built
    # without validation here.
    return PipelineTableCreate.model_construct(
        source_schema=schema, source_table=table, sink_table=sink or "", ordinal=0
    )


def test_a_new_table_gets_the_uppercase_convention():
    (out,) = _apply_lake_sink_convention([_t("summary_ioc_data_bh")], "bi")
    assert out.sink_table == "BI_OCDM_STAGE_SUMMARY_IOC_DATA_BH"


def test_an_operator_name_is_kept_but_uppercased():
    (out,) = _apply_lake_sink_convention([_t("X", "my_report_copy")], "bi")
    assert out.sink_table == "MY_REPORT_COPY"


def test_an_existing_target_is_never_recased_on_edit():
    """Re-casing would point the next run at a new, empty Iceberg table."""
    stored = {("OCDM_STAGE", "SUMMARY_IOC_DATA_BH"): "bi_ocdm_stage_summary_ioc_data_bh"}
    for sent in ("bi_ocdm_stage_summary_ioc_data_bh", "BI_OCDM_STAGE_SUMMARY_IOC_DATA_BH", ""):
        (out,) = _apply_lake_sink_convention(
            [_t("SUMMARY_IOC_DATA_BH", sent)], "bi", existing=stored
        )
        assert out.sink_table == "bi_ocdm_stage_summary_ioc_data_bh", sent


def test_a_real_rename_of_an_existing_target_is_honoured():
    stored = {("OCDM_STAGE", "SUMMARY_IOC_DATA_BH"): "bi_ocdm_stage_summary_ioc_data_bh"}
    (out,) = _apply_lake_sink_convention(
        [_t("SUMMARY_IOC_DATA_BH", "ioc_summary_v2")], "bi", existing=stored
    )
    assert out.sink_table == "IOC_SUMMARY_V2"
