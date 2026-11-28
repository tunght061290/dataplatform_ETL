import uuid

from app.models.pipeline import Pipeline
from app.models.pipeline_table import PipelineTable
from app.services.reconciliation_service import reconciliation_table_display_name


def test_reconciliation_table_display_uses_source_fqn_not_sink_slug() -> None:
    pipe = Pipeline(
        id=uuid.uuid4(),
        source_schema="OCDM_STAGE",
        source_table="DANHSACH_TB_KH_CHOT2024",
        sink_table="bi_ocdm_stage_danhsach_tb_kh_chot2024",
    )
    table = PipelineTable(
        pipeline_id=pipe.id,
        source_schema="OCDM_STAGE",
        source_table="DANHSACH_TB_KH_CHOT2024",
        sink_table="bi_ocdm_stage_danhsach_tb_kh_chot2024",
        field_mappings=[],
        sync_mode="full_load",
        delete_handling="none",
        ordinal=0,
    )

    assert reconciliation_table_display_name(pipe, table) == (
        "OCDM_STAGE.DANHSACH_TB_KH_CHOT2024"
    )


def test_reconciliation_table_display_legacy_pipeline_source_fallback() -> None:
    pipe = Pipeline(
        id=uuid.uuid4(),
        source_schema="CCS_ADMIN",
        source_table="MENU_API",
        sink_table="ccbs_ccs_admin_menu_api",
    )

    assert reconciliation_table_display_name(pipe, None) == "CCS_ADMIN.MENU_API"


def test_reconciliation_table_display_keeps_unmapped_stored_name() -> None:
    pipe = Pipeline(
        id=uuid.uuid4(),
        source_schema="CCS_ADMIN",
        source_table="MENU_API",
        sink_table="ccbs_ccs_admin_menu_api",
    )

    assert (
        reconciliation_table_display_name(
            pipe, None, "ccbs_ccs_admin_neo_user_web"
        )
        == "ccbs_ccs_admin_neo_user_web"
    )
