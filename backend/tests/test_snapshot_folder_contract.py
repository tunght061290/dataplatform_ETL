"""Snapshot folders as a general source (2026-12-03).

The feature was built for one Windows export host: PowerShell over SSH,
`information_schema_columns.csv`, `|`, `\\N`, folders `YYYYMMDD_HHMMSS`,
deliveries at 12:00 and 23:00 only. These pin what makes it a general source:
SFTP paths, a per-connection file contract (with the old convention as the
default), sources that ship no metadata file, any delivery time, and an
optional History layer.
"""
from __future__ import annotations

import io
import stat
from contextlib import contextmanager
from types import SimpleNamespace

import pytest

from app.schemas.snapshot import SnapshotObservationCreate
from app.services import snapshot_iceberg as ice
from app.services import snapshot_loader as loader
from app.services.snapshot_contract import (
    FileContract,
    PreparedSnapshot,
    SnapshotTargetConfig,
    file_contract,
)
from app.services.snapshot_inspect import read_metadata
from app.services.snapshot_metadata import parse_metadata
from app.services.snapshot_remote import SnapshotRemote, folder_key, remote_join, sftp_path
from tests.test_snapshot_iceberg_20260925 import META, FakeStaged


# ── paths and folder names ─────────────────────────────────────────────────

@pytest.mark.parametrize("raw, expected", [
    (r"E:\Exports\HRM", "/E:/Exports/HRM"),
    ("E:/Exports/HRM/", "/E:/Exports/HRM"),
    ("/data/exports", "/data/exports"),
])
def test_paths_take_the_form_sftp_serves(raw, expected):
    assert sftp_path(raw) == expected
    assert remote_join(raw, "20261201_120000") == expected + "/20261201_120000"


def test_folder_names_map_to_the_canonical_key_through_the_sources_format():
    assert folder_key("20261201_120005", "%Y%m%d_%H%M%S") == "20261201_120005"
    assert folder_key("2026-12-01_0815", "%Y-%m-%d_%H%M") == "20261201_081500"
    assert folder_key("backup", "%Y%m%d_%H%M%S") is None


def test_a_connection_without_contract_keys_reads_as_before():
    assert file_contract({}) == FileContract()
    assert file_contract({"metadata_file": ""}).metadata_file == ""  # no metadata file
    assert file_contract({"delimiter": ";", "encoding": "cp1258"}).delimiter == ";"


# ── SFTP listing ───────────────────────────────────────────────────────────

def _attr(name, *, folder=False, size=10, mtime=100):
    return SimpleNamespace(
        filename=name, st_mode=(stat.S_IFDIR if folder else stat.S_IFREG) | 0o755,
        st_size=size, st_mtime=mtime,
    )


class FakeSftp:
    def __init__(self, tree: dict[str, list], files: dict[str, str] | None = None):
        self.tree, self.files = tree, files or {}

    def listdir_attr(self, path):
        return self.tree[path]

    def open(self, path, _mode):
        body = io.BytesIO(self.files[path].encode("utf-8"))
        body.prefetch = lambda: None
        return body


def _remote(sftp: FakeSftp) -> SnapshotRemote:
    remote = SnapshotRemote(host="h", port=22, username="u", password="p",
                            expected_fingerprint="SHA256:x")
    remote.sftp = sftp
    return remote


def test_snapshot_folders_are_found_by_the_sources_format():
    remote = _remote(FakeSftp({"/exports": [
        _attr("2026-12-01_0800", folder=True), _attr("2026-12-02_0800", folder=True),
        _attr("tmp", folder=True), _attr("2026-12-03_0800", folder=False),
    ]}))
    assert remote.list_snapshot_folders("/exports", "%Y-%m-%d_%H%M") == {
        "20261201_080000": "2026-12-01_0800",
        "20261202_080000": "2026-12-02_0800",
    }


def test_file_states_come_from_one_listing():
    remote = _remote(FakeSftp({"/x/s": [_attr("a.csv", size=5, mtime=7), _attr("sub", folder=True)]}))
    states = remote.file_states("/x/s", ["a.csv", "b.csv", "sub"])
    assert (states["a.csv"].exists, states["a.csv"].size_bytes, states["a.csv"].modified_ticks) == (True, 5, 7)
    assert not states["b.csv"].exists and not states["sub"].exists


# ── sources without a metadata file ───────────────────────────────────────

def test_headers_describe_a_source_that_ships_no_metadata():
    folder = "/exp/20261201_080000"
    remote = _remote(FakeSftp(
        {folder: [_attr("customer.csv"), _attr("orders.csv"), _attr("readme.txt")]},
        {f"{folder}/customer.csv": "id;name\n1;An\n", f"{folder}/orders.csv": 'id;"total"\n'},
    ))
    contract = FileContract(metadata_file="", delimiter=";")
    text, extra_files = read_metadata(remote, folder, contract, "public")
    assert extra_files == []
    metadata = parse_metadata(text, None, "public", delimiter=";")
    assert sorted(metadata) == ["customer", "orders"]
    assert [c["column_name"] for c in metadata["orders"]] == ["id", "total"]
    assert {c["data_type"] for rows in metadata.values() for c in rows} == {"text"}


def test_the_contract_decides_delimiter_and_null_marker(monkeypatch):
    monkeypatch.setattr(ice, "BATCH_ROWS", 10)
    staged = FakeStaged()
    ice.stage_csv(
        io.StringIO("id;wage;ngay;active;ten\n1;NULL;2026-09-01;t;a\n"),
        table="t", metadata=META, staged=staged, snapshot_key="20261201_080000",
        current_name="ERP_PUBLIC_T", source_file="20261201_080000/t.csv",
        delimiter=";", null_marker="NULL",
    )
    raw_columns = staged.batches[0][0]
    assert staged.rows == 1 and raw_columns[1] == [None]


# ── any delivery time ─────────────────────────────────────────────────────

def _observation(key, window):
    return SnapshotObservationCreate(snapshot_key=key, window=window, source_path="/x/" + key)


def test_a_snapshot_can_be_recorded_at_any_declared_hour():
    assert _observation("20261201_081500", "0800").window == "0800"
    with pytest.raises(ValueError):
        _observation("20261201_091500", "0800")  # another hour
    with pytest.raises(ValueError):
        _observation("20261201_080000", "0815")  # before the window opens
    with pytest.raises(ValueError):
        _observation("20261201_250000", "2500")  # not a time


# ── History is optional ───────────────────────────────────────────────────

class _Tx:
    def __init__(self, log, name):
        self.log, self.name = log, name

    def overwrite(self, *_a, **_k):
        self.log.append((self.name, "overwrite"))

    append = delete = overwrite

    def commit_transaction(self):
        self.log.append((self.name, "commit"))


def test_without_history_only_raw_and_current_are_written(monkeypatch):
    log: list = []
    table = lambda name: SimpleNamespace(transaction=lambda: _Tx(log, name))  # noqa: E731
    monkeypatch.setattr(ice, "_arrow", lambda *_a: None)
    unit = ice.StagedTable(table("raw"), table("current"), None, None)
    unit.write([[1]], [[1]], "20261201", "20261201_080000/t.csv")
    unit.publish()
    assert {name for name, _ in log} == {"raw", "current"}


def test_reconcile_without_history_compares_raw_and_current_only(monkeypatch):
    target = SnapshotTargetConfig(database="raw", source_code="ERP", keep_history=False)
    prepared = PreparedSnapshot("20261201_080000", "0800", "/x", {"t": META}, "", "h", "m", {})
    counted: list = []

    def count(ns, name, *args):
        counted.append(name)
        return 3

    monkeypatch.setattr(loader, "count_rows", count)
    track = SimpleNamespace(
        published=["t"], source_counts={"t": 3}, dq_by_table={}, reconciliation=[],
        target_total=0, file_errors={}, emit=lambda *a, **k: None,
        fail=lambda *a, **k: pytest.fail("should reconcile"),
    )
    loader._reconcile(prepared, target, track)
    assert track.reconciliation[0]["matched"] is True
    assert track.reconciliation[0]["history_rows"] is None
    assert not any(name.endswith("_HIST") for name in counted)


def test_recovery_without_history_needs_the_newest_snapshot():
    target = SnapshotTargetConfig(database="raw", source_code="ERP", keep_history=False)
    prepared = PreparedSnapshot("20261201_080000", "0800", "/x", {"t": META}, "", "h", "m", {})
    runs = [
        {"SNAPSHOT_KEY": "20261201_080000", "STATUS": "success", "RECON_STATUS": "MATCH",
         "RECON_MISMATCH_COUNT": 0, "SOURCE_ROW_COUNT": 3, "TARGET_ROW_COUNT": 3},
        {"SNAPSHOT_KEY": "20261202_080000", "STATUS": "success", "RECON_STATUS": "MATCH",
         "RECON_MISMATCH_COUNT": 0, "SOURCE_ROW_COUNT": 3, "TARGET_ROW_COUNT": 3},
    ]
    with pytest.raises(RuntimeError, match="không giữ lịch sử"):
        loader.recover_published_snapshot(prepared, target, count=lambda *a: 3, runs=lambda *a: runs)
