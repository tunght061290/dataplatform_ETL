"""Lake: a snapshot the run table records as published, whose run died before the platform stored its figures."""
import pytest

from app.services.hrm_remote import RemoteFileState
from app.services.hrm_snapshot_contract import METADATA_FILE, PreparedSnapshot, SnapshotTargetConfig
from app.services.hrm_snapshot_metadata import parse_metadata
from app.services.hrm_snapshot_loader import recover_published_snapshot

HEADER = "|".join([
    "table_schema", "table_name", "ordinal_position", "column_name", "data_type", "udt_name",
    "character_maximum_length", "numeric_precision", "numeric_scale", "datetime_precision",
    "is_nullable", "column_default",
])


def _row(table: str) -> str:
    return "|".join(["public", table, "1", "id", "bigint", "int8", "", "", "", "6", "YES", r"\N"])


def _prepared(key: str = "20261025_230102") -> PreparedSnapshot:
    text = "\n".join([HEADER, _row("employee"), _row("department")])
    return PreparedSnapshot(
        snapshot_key=key, window="2300", source_path=f"/HRM/{key}", metadata=parse_metadata(text),
        metadata_text=text, schema_hash="s", manifest_hash="m",
        file_states={
            METADATA_FILE: RemoteFileState(METADATA_FILE, True, 100, 20),
            "employee.csv": RemoteFileState("employee.csv", True, 200, 20),
            "department.csv": RemoteFileState("department.csv", True, 50, 20),
        },
    )


TARGET = SnapshotTargetConfig(database="raw_daily", source_code="HRM")
HISTORY = {"employee": 10, "department": 2}


def _count(current=None):
    current = current or {}

    def count(database, table, where=None, params=None):
        for name, rows in HISTORY.items():
            if table == TARGET.history_table(name):
                return rows
            if table in (TARGET.raw_table(name), TARGET.current_table(name)):
                return current.get(name, rows)
        raise AssertionError(table)
    return count


def _runs(*rows):
    return lambda database, table, flt: list(rows)


OK = {"SNAPSHOT_KEY": "20261025_230102", "STATUS": "success", "SOURCE_ROW_COUNT": 12,
      "TARGET_ROW_COUNT": 12, "RECON_STATUS": "MATCH", "RECON_MISMATCH_COUNT": 0}


def test_newest_snapshot_is_recovered():
    got = recover_published_snapshot(_prepared(), TARGET, count=_count(), runs=_runs(OK))
    assert got["table_rows"] == HISTORY and got["reconciliation_mismatch_count"] == 0
    assert got["recovered_from_target"]


def test_superseded_snapshot_uses_its_own_history_slice():
    newer = {**OK, "SNAPSHOT_KEY": "20261026_120102"}
    got = recover_published_snapshot(_prepared(), TARGET, count=_count(current={"employee": 99}),
                                     runs=_runs(OK, newer))
    assert got["reconciliation_mismatch_count"] == 0


def test_newest_snapshot_with_moved_current_is_a_mismatch():
    got = recover_published_snapshot(_prepared(), TARGET, count=_count(current={"department": 3}), runs=_runs(OK))
    assert got["reconciliation_mismatch_count"] == 1


@pytest.mark.parametrize("runs", [_runs(), _runs({**OK, "RECON_STATUS": "MISMATCH", "RECON_MISMATCH_COUNT": 1})])
def test_unrecorded_or_mismatched_snapshot_is_not_recovered(runs):
    with pytest.raises(RuntimeError, match="không khôi phục"):
        recover_published_snapshot(_prepared(), TARGET, count=_count(), runs=runs)


def test_slices_that_do_not_add_up_are_refused():
    with pytest.raises(RuntimeError, match="khác số đã ghi"):
        recover_published_snapshot(_prepared(), TARGET, count=_count(),
                                   runs=_runs({**OK, "SOURCE_ROW_COUNT": 13, "TARGET_ROW_COUNT": 13}))
