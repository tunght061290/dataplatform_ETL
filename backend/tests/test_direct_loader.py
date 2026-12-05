"""Pure contract tests for the direct HRM loader."""
from datetime import date, datetime, timezone
from types import SimpleNamespace

import pytest

from app.modules.notifications.dispatchers.channel_config import (
    _fingerprint,
    resolve_telegram_route,
    telegram_route_enabled,
)
from pyiceberg.types import StringType

from app.services.snapshot_contract import (
    METADATA_FILE,
    PreparedSnapshot,
    SnapshotTargetConfig,
)
from app.services.snapshot_inspect import _select_snapshot, _window
from app.services.snapshot_metadata import cast_value, iceberg_type, parse_metadata
from app.services.snapshot_progress import file_observations
from app.queue.tasks.snapshot_sync import windows_due_now
from app.services.snapshot_notifications import build_snapshot_message
from app.services.snapshot_remote import RemoteFileState, assert_files_ready
from app.modules.settings.service import SettingsService
from app.schemas.snapshot import SnapshotPipelineConfig


HEADER = "|".join(
    [
        "table_schema", "table_name", "ordinal_position", "column_name",
        "data_type", "udt_name", "character_maximum_length",
        "numeric_precision", "numeric_scale", "datetime_precision",
        "is_nullable", "column_default",
    ]
)


def _row(table: str, ordinal: int, column: str, data_type: str, udt: str, length: str = "") -> str:
    return "|".join(
        ["public", table, str(ordinal), column, data_type, udt, length, "", "", "6", "YES", r"\N"]
    )


def test_metadata_drives_new_tables_and_deduplicates_exact_rows() -> None:
    employee_id = _row("hr_employee", 1, "id", "bigint", "int8")
    text = "\n".join(
        [
            HEADER,
            employee_id,
            employee_id,
            _row("hr_employee", 2, "name", "character varying", "varchar", "255"),
            _row("brand_new_table", 1, "id", "integer", "int4"),
        ]
    )
    metadata = parse_metadata(text)
    assert list(metadata) == ["brand_new_table", "hr_employee"]
    assert [row["column_name"] for row in metadata["hr_employee"]] == ["id", "name"]
    assert iceberg_type(metadata["hr_employee"][1]) == StringType()


def test_native_oracle_type_names_are_rejected_instead_of_silently_texted() -> None:
    text = "\n".join(
        [
            HEADER,
            _row("hr_employee", 1, "id", "NUMBER", ""),
            _row("hr_employee", 2, "name", "VARCHAR2", "", "255"),
        ]
    )
    with pytest.raises(RuntimeError) as err:
        parse_metadata(text)
    assert "Oracle" in str(err.value)
    assert "hr_employee.id" in str(err.value)


def test_postgres_types_without_a_mapping_still_load_as_text() -> None:
    # jsonb/bytea/USER-DEFINED have no typed_type branch and must keep falling
    # back to LONGTEXT; rejecting them would break sources that load today.
    text = "\n".join(
        [
            HEADER,
            _row("hr_employee", 1, "id", "bigint", "int8"),
            _row("hr_employee", 2, "payload", "jsonb", "jsonb"),
            _row("hr_employee", 3, "state", "USER-DEFINED", "hr_state_enum"),
        ]
    )
    metadata = parse_metadata(text)
    assert iceberg_type(metadata["hr_employee"][1]) == StringType()
    assert iceberg_type(metadata["hr_employee"][2]) == StringType()


def test_source_code_builds_isolated_table_namespace() -> None:
    hrm = SnapshotTargetConfig(database="coe_gold_zone", source_code="HRM")
    erp = SnapshotTargetConfig(database="erp_gold_zone", source_code="ERP")
    assert hrm.current_table("employee") == "HRM_PUBLIC_EMPLOYEE"
    assert hrm.raw_table("employee") == "HRM_RAW_PUBLIC_EMPLOYEE"
    assert erp.current_table("employee") == "ERP_PUBLIC_EMPLOYEE"
    assert erp.history_table("employee") == "ERP_PUBLIC_EMPLOYEE_HIST"
    assert hrm.run_table == "HRM_SNAPSHOT_RUNS"
    assert erp.dq_table == "ERP_IMPORT_DQ_ERRORS"


def test_legacy_layout_uses_a_separate_raw_namespace() -> None:
    # On the lake Raw/Current/History are Iceberg tables; the exact history
    # slice replace is covered by test_hrm_snapshot_iceberg_20260925.
    target = SnapshotTargetConfig(
        database="raw_daily",
        raw_database="lake_raw",
        raw_table_name_mode="legacy",
        source_code="HRM",
    )
    assert target.raw_table("employee") == "HRM_PUBLIC_EMPLOYEE"
    assert target.current_table("employee") == "HRM_PUBLIC_EMPLOYEE"
    assert target.resolved_raw_database == "lake_raw"
    with pytest.raises(RuntimeError, match="namespace khác"):
        SnapshotTargetConfig(database="raw", raw_table_name_mode="legacy", source_code="HRM")


@pytest.mark.skip(reason="SingleStore-only: one managed database owns every layer there")
def test_singlestore_projects_legacy_raw_layout_to_managed_database(monkeypatch) -> None:
    from app.core.config import settings
    monkeypatch.setattr(settings, "LAKEHOUSE_DATABASE", "raw_daily")
    config = SnapshotPipelineConfig(
        target_database="raw_daily",
        raw_database="lake_raw",
        raw_table_name_mode="legacy",
        source_code="HRM",
    )
    assert config.target_database == "raw_daily"
    assert config.raw_database == "raw_daily"
    assert config.raw_table_name_mode == "isolated"

    same_database = SnapshotPipelineConfig(
        target_database="raw_daily",
        raw_database="raw_daily",
        raw_table_name_mode="legacy",
        source_code="HRM",
    )
    assert same_database.raw_database == "raw_daily"
    assert same_database.raw_table_name_mode == "isolated"


@pytest.mark.skip(reason="SS settings-cache keying; the lake suite fakes Redis in conftest")
def test_settings_cache_is_isolated_from_test_database() -> None:
    class FakeSession:
        def __init__(self, database: str):
            self.database = database

        def get_bind(self):
            return SimpleNamespace(url=SimpleNamespace(database=self.database))

    live = SettingsService(FakeSession("dataplatform_ss"))
    tests = SettingsService(FakeSession("dataplatform_test"))
    assert live._cache_key("telegram") == "settings:dataplatform_ss:telegram"
    assert tests._cache_key("telegram") == "settings:dataplatform_test:telegram"


def test_metadata_rejects_conflicting_duplicate() -> None:
    first = _row("hr_employee", 1, "id", "bigint", "int8")
    conflict = _row("hr_employee", 1, "id", "integer", "int4")
    with pytest.raises(RuntimeError, match="trùng nhưng khác"):
        parse_metadata("\n".join([HEADER, first, conflict]))


def test_snapshot_selection_and_safe_cast_rules() -> None:
    folders = ["20260816_230101", "20260817_120101"]
    assert _select_snapshot(folders, None, None) == "20260817_120101"
    assert _select_snapshot(folders, "20260816_230101", None) == "20260816_230101"
    assert _select_snapshot(folders, None, "2300", "20260816") == "20260816_230101"

    meta = {
        "data_type": "date", "udt_name": "date", "character_maximum_length": "",
        "numeric_precision": "", "numeric_scale": "", "datetime_precision": "6",
    }
    value, issue = cast_value("2026-08-17", meta)
    assert value == date(2026, 8, 17)
    assert issue is None
    value, issue = cast_value("0001-01-01", meta)
    assert value is None
    assert issue and issue[0] == "OUT_OF_TARGET_RANGE"


def test_snapshot_file_stability_gate() -> None:
    stable = {"a.csv": RemoteFileState("a.csv", True, 100, 20)}
    assert_files_ready(["a.csv"], stable, stable)
    changed = {"a.csv": RemoteFileState("a.csv", True, 101, 21)}
    with pytest.raises(RuntimeError, match="đang thay đổi"):
        assert_files_ready(["a.csv"], stable, changed)


def test_success_telegram_message_contains_reconciliation() -> None:
    message = build_snapshot_message(
        succeeded=True,
        pipeline_name="HRM Direct",
        run_number=7,
        snapshot_key="20260817_120101",
        result={
            "target_database": "coe_gold_zone",
            "source_code": "HRM",
            "reconciliation_status": "MATCH",
            "table_count": 38,
            "source_row_count": 100,
            "target_row_count": 100,
            "diff_count": 0,
            "dq_error_count": 2,
        },
        started_at=datetime(2026, 8, 18, 5, 10, tzinfo=timezone.utc),
        completed_at=datetime(2026, 8, 18, 5, 28, 23, tzinfo=timezone.utc),
    )
    assert "THÀNH CÔNG" in message
    assert "Đích: coe_gold_zone" in message
    assert "Mã nguồn: HRM" in message
    assert "Đối soát: MATCH" in message
    assert "Rows nguồn: 100" in message
    assert "Rows đích: 100" in message
    assert "Bắt đầu: 18/08/2026 12:10:00" in message
    assert "Hoàn tất: 18/08/2026 12:28:23" in message
    assert "Thời gian chạy: 18 phút 23 giây" in message


def test_file_observations_preserve_success_and_pin_error_to_one_csv() -> None:
    text = "\n".join(
        [
            HEADER,
            _row("employee", 1, "id", "bigint", "int8"),
            _row("department", 1, "id", "bigint", "int8"),
        ]
    )
    metadata = parse_metadata(text)
    prepared = PreparedSnapshot(
        snapshot_key="20260817_120101",
        window="1200",
        source_path=r"F:\FTP\HRM\20260817_120101",
        metadata=metadata,
        metadata_text=text,
        schema_hash="schema",
        manifest_hash="manifest",
        file_states={
            METADATA_FILE: RemoteFileState(METADATA_FILE, True, 100, 20),
            "employee.csv": RemoteFileState("employee.csv", True, 200, 20),
            "department.csv": RemoteFileState("department.csv", True, 50, 20),
        },
    )

    rows = file_observations(
        prepared,
        row_counts={"employee": 10, "department": 2},
        table_reconciliation=[
            {
                "table": "employee",
                "source_rows": 10,
                "raw_rows": 10,
                "current_rows": 10,
                "history_rows": 10,
                "dq_error_count": 0,
                "matched": True,
            }
        ],
        error_tables={
            "department": {
                "stage": "loading_raw",
                "state": "load_failed",
                "message": "department.csv record 4 thiếu cột",
            }
        },
    )

    by_table = {item["source_table"]: item for item in rows}
    assert by_table["employee"]["state"] == "reconciled"
    assert by_table["employee"]["details"]["current_rows"] == 10
    assert by_table["department"]["state"] == "load_failed"
    assert "record 4" in by_table["department"]["error_message"]


@pytest.mark.asyncio
async def test_named_telegram_routes_select_the_right_verified_group(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    token = "123456:test-token"
    section = {
        "bot_token": token,
        "destinations": [
            {
                "id": "snapshot-ops",
                "name": "Vận hành Snapshot",
                "chat_id": "-10001",
                "enabled": True,
                "verified_fingerprint": _fingerprint(token, "-10001"),
            },
            {
                "id": "batch-ops",
                "name": "Vận hành Batch",
                "chat_id": "-10002",
                "enabled": True,
                "verified_fingerprint": _fingerprint(token, "-10002"),
            },
        ],
        "routing": {
            "snapshot_ssh": {
                "destination_ids": ["snapshot-ops"],
                "success": True,
                "failure": True,
            },
            "batch": {
                "destination_ids": ["batch-ops"],
                "success": False,
                "failure": True,
            },
        },
    }

    async def fake_load(_db, section_name: str):
        assert section_name == "telegram"
        return section

    monkeypatch.setattr(
        "app.modules.notifications.dispatchers.channel_config._load_section",
        fake_load,
    )
    _token, _base, snapshot_destinations = await resolve_telegram_route(
        None, "snapshot_ssh"
    )
    _, _, batch_destinations = await resolve_telegram_route(None, "batch")

    assert _token == token
    assert [item.name for item in snapshot_destinations] == ["Vận hành Snapshot"]
    assert snapshot_destinations[0].verified is True
    assert [item.name for item in batch_destinations] == ["Vận hành Batch"]
    assert await telegram_route_enabled(None, "batch", "failure") is True
    assert await telegram_route_enabled(None, "batch", "success") is False


@pytest.mark.asyncio
async def test_unconfigured_route_still_resolves_a_destination(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A route nobody has touched must still be deliverable.

    `telegram_route_enabled` reports `failure` as on by default, so a route
    with no saved config is expected to notify. Resolution used to hand back
    the first destination only for `snapshot_ssh`, which left `batch` and
    `transform` enabled-but-undeliverable — the dispatcher found no
    destination and returned silently. On the pilot that meant only HRM ever
    reached Telegram while three daily batch jobs notified nothing.
    """
    token = "123456:test-token"
    section = {
        "bot_token": token,
        "ops_chat_id": "-10009",
        "verified_fingerprint": _fingerprint(token, "-10009"),
    }

    async def fake_load(_db, section_name: str):
        return section

    monkeypatch.setattr(
        "app.modules.notifications.dispatchers.channel_config._load_section",
        fake_load,
    )

    for route_key in ("snapshot_ssh", "batch", "transform"):
        _token, _base, destinations = await resolve_telegram_route(None, route_key)
        assert [item.chat_id for item in destinations] == ["-10009"], route_key
        assert await telegram_route_enabled(None, route_key, "failure") is True

    # An admin who clears every destination still means "send nowhere": the
    # empty list is a decision, not an absent config.
    section["routing"] = {"batch": {"destination_ids": [], "failure": True}}
    _token, _base, cleared = await resolve_telegram_route(None, "batch")
    assert cleared == []


# --- Nguồn mới: giờ giao dữ liệu và schema tuỳ biến -------------------------


def _row_in(schema: str, table: str, column: str) -> str:
    return "|".join(
        [schema, table, "1", column, "integer", "int4", "", "", "", "6", "YES", r"\N"]
    )


def test_delivery_window_accepts_any_declared_hour() -> None:
    # Mặc định vẫn là hai khung giờ của HRM.
    assert _window("20260907_120101") == "1200"
    assert _window("20260907_230101") == "2300"
    # Nguồn mới khai giờ khác thì dùng được ngay.
    assert _window("20260907_020000", ["0200", "1400"]) == "0200"
    assert _window("20260907_143000", ["0200", "1400"]) == "1400"


def test_delivery_window_names_the_declared_hours_when_it_cannot_match() -> None:
    with pytest.raises(RuntimeError) as err:
        _window("20260907_080000", ["0200", "1400"])
    message = str(err.value)
    assert "08h" in message          # giờ thực tế của thư mục
    assert "0200, 1400" in message   # giờ đã khai, để người dùng biết sửa gì


def test_select_snapshot_matches_any_window_hour() -> None:
    folders = ["20260907_020005", "20260907_143012"]
    assert _select_snapshot(folders, None, "1400", "20260907") == "20260907_143012"
    assert _select_snapshot(folders, None, "0200", "20260907") == "20260907_020005"


def test_metadata_reads_the_configured_schema_not_only_public() -> None:
    text = "\n".join([HEADER, _row_in("HRMPROD", "nhan_vien", "id")])
    parsed = parse_metadata(text, None, "HRMPROD")
    assert list(parsed) == ["nhan_vien"]


def test_metadata_error_names_the_schemas_the_file_actually_has() -> None:
    text = "\n".join([HEADER, _row_in("dbo", "nhan_vien", "id")])
    with pytest.raises(RuntimeError) as err:
        parse_metadata(text, None, "public")
    message = str(err.value)
    assert "'public'" in message
    assert "dbo" in message


@pytest.mark.parametrize("bad", ["2", "25:00", "12:60", "abc", ""])
def test_windows_config_rejects_bad_input(bad: str) -> None:
    with pytest.raises(ValueError, match="không hợp lệ"):
        SnapshotPipelineConfig(expected_windows=[bad])


def test_windows_config_accepts_hh_mm_and_sorts() -> None:
    cfg = SnapshotPipelineConfig(source_code="ERP", expected_windows=["23:00", "09"])
    assert cfg.expected_windows == ["0900", "2300"]


def test_windows_config_rejects_two_windows_in_the_same_hour() -> None:
    with pytest.raises(ValueError, match="Trùng giờ"):
        SnapshotPipelineConfig(source_code="ERP", expected_windows=["12:00", "12:30"])


def test_snapshot_config_requires_a_source_code_and_keeps_history_by_default() -> None:
    with pytest.raises(ValueError):
        SnapshotPipelineConfig()
    cfg = SnapshotPipelineConfig(source_code="ERP")
    assert cfg.source_schema == "public" and cfg.keep_history is True


# --- Lịch: mỗi giờ chỉ gọi đúng pipeline tới cữ ------------------------------

HRM_CFG = {
    "kind": "snapshot_ssh", "operating_mode": "direct",
    "expected_windows": ["1200", "2300"],
}
CCBS_CFG = {
    "kind": "snapshot_ssh", "operating_mode": "direct",
    "expected_windows": ["0200", "1400"],
}


def test_hourly_scheduler_only_wakes_pipelines_due_this_hour() -> None:
    assert windows_due_now(HRM_CFG, "12") == ["1200"]
    assert windows_due_now(HRM_CFG, "23") == ["2300"]
    # Giờ không khai thì không đụng tới — đây là điều giữ cho HRM không đổi
    # hành vi khi cron chuyển sang chạy 24 lần/ngày.
    for hour in ("00", "05", "11", "13", "22"):
        assert windows_due_now(HRM_CFG, hour) == []


def test_hourly_scheduler_serves_a_source_on_its_own_hours() -> None:
    assert windows_due_now(CCBS_CFG, "02") == ["0200"]
    assert windows_due_now(CCBS_CFG, "14") == ["1400"]
    assert windows_due_now(CCBS_CFG, "12") == []


def test_scheduler_ignores_pipelines_that_are_not_direct_snapshot() -> None:
    assert windows_due_now({"kind": "other", "operating_mode": "direct"}, "12") == []
    assert windows_due_now({"kind": "snapshot_ssh", "operating_mode": "shadow"}, "12") == []
    assert windows_due_now(None, "12") == []


def test_explicit_window_bypasses_the_hour_match() -> None:
    # Chạy tay hoặc entry point cũ: ép đúng window, không phụ thuộc giờ hiện tại.
    assert windows_due_now(HRM_CFG, "07", "2300") == ["2300"]


def test_config_without_expected_windows_falls_back_to_hrm_hours() -> None:
    legacy = {"kind": "hrm_snapshot", "operating_mode": "direct"}
    assert windows_due_now(legacy, "12") == ["1200"]
    assert windows_due_now(legacy, "23") == ["2300"]
    assert windows_due_now(legacy, "08") == []
