"""Find a snapshot folder on the source and prove its files are complete.

The folder is chosen by delivery window, the metadata file is parsed (or, for
a source that ships none, the data files' header rows), and every expected
file must keep the same size and modification time across `stable_seconds`
before anything is loaded.
"""
from __future__ import annotations

import csv
import hashlib
import time as time_module
from datetime import datetime, timedelta, timezone
from typing import Callable, Iterable

from app.services.snapshot_remote import (
    RemoteFileState,
    SnapshotRemote,
    assert_files_ready,
    remote_join,
)
from app.services.snapshot_contract import (
    DATA_SUFFIX,
    FileContract,
    SnapshotSourceConfig,
    PreparedSnapshot,
    SnapshotTargetConfig,
    raise_if_canceled,
)
from app.services.snapshot_metadata import header_metadata, parse_metadata


DEFAULT_WINDOWS: tuple[str, ...] = ("1200", "2300")


def _window(snapshot: str, windows: Iterable[str] = DEFAULT_WINDOWS) -> str:
    """Map a snapshot folder to the delivery window it belongs to.

    A folder must belong to the declared hour and cannot predate its minute.
    """
    hour = snapshot[9:11]
    for window in windows:
        if window[:2] == hour and snapshot[9:13] >= window:
            return window
    listed = ", ".join(windows) or "(chưa khai)"
    raise RuntimeError(
        f"Snapshot {snapshot} rơi vào {hour}h, không khớp giờ giao dữ liệu đã khai ({listed})"
    )


def _select_snapshot(
    folders: list[str],
    explicit: str | None,
    window: str | None,
    target_date: str | None = None,
) -> str | None:
    if explicit:
        if explicit not in folders:
            raise RuntimeError(f"Không tìm thấy snapshot {explicit} trên nguồn SSH")
        return explicit
    candidates = folders
    if window:
        expected_hour = window[:2]
        run_date = target_date or datetime.now(timezone(timedelta(hours=7))).strftime("%Y%m%d")
        candidates = [x for x in folders if x[:8] == run_date and x[9:11] == expected_hour and x[9:13] >= window]
    return candidates[-1] if candidates else None


def read_metadata(
    remote: SnapshotRemote, source_path: str, contract: FileContract, source_schema: str,
) -> tuple[str, list[str]]:
    """The metadata text of one snapshot folder and the files it consists of.

    A source without a metadata file is described by its data files: one
    table per file, its columns the header row (read as text).
    """
    if contract.metadata_file:
        text = remote.read_text(
            remote_join(source_path, contract.metadata_file), encoding=contract.encoding
        )
        return text, [contract.metadata_file]
    headers: dict[str, list[str]] = {}
    for name in remote.list_files(source_path, DATA_SUFFIX):
        line = remote.read_first_line(remote_join(source_path, name), encoding=contract.encoding)
        header = next(csv.reader([line], delimiter=contract.delimiter, quotechar='"'), [])
        if not header:
            raise RuntimeError(f"{name} không có dòng tiêu đề")
        headers[name[: -len(DATA_SUFFIX)]] = header
    if not headers:
        raise RuntimeError(f"Thư mục {source_path} không có file dữ liệu {DATA_SUFFIX}")
    return header_metadata(headers, source_schema, contract.delimiter), []


def _manifest_hash(states: dict[str, RemoteFileState]) -> str:
    body = "\n".join(
        f"{name}|{state.size_bytes}|{state.modified_ticks}"
        for name, state in sorted(states.items())
    )
    return hashlib.sha256(body.encode()).hexdigest()


def inspect_snapshot(
    source: SnapshotSourceConfig,
    target: SnapshotTargetConfig,
    *,
    snapshot_key: str | None = None,
    window: str | None = None,
    stable_seconds: int = 60,
    poll_seconds: int = 300,
    max_wait_minutes: int = 0,
    source_tables: list[str] | None = None,
    cancel_check: Callable[[], bool] | None = None,
    source_schema: str = "public",
    expected_windows: Iterable[str] = DEFAULT_WINDOWS,
) -> PreparedSnapshot:
    """Discover metadata and prove every expected file is complete/stable."""
    expected_windows = tuple(expected_windows) or DEFAULT_WINDOWS
    deadline = time_module.monotonic() + max_wait_minutes * 60
    # Keep the scheduled business date fixed if the 23:00 wait crosses
    # midnight. Otherwise a late 23xx folder from the previous date would be
    # ignored after 00:00.
    target_date = datetime.now(timezone(timedelta(hours=7))).strftime("%Y%m%d")
    last_problem: str | None = None
    while True:
        raise_if_canceled(cancel_check)
        with SnapshotRemote(
            host=source.host, port=source.port, username=source.username,
            password=source.password, timeout=source.timeout,
            expected_fingerprint=source.ssh_fingerprint,
        ) as remote:
            contract = source.contract
            folder_names = remote.list_snapshot_folders(source.remote_base, contract.folder_format)
            folders = list(folder_names)
            selected = _select_snapshot(folders, snapshot_key, window, target_date)
            if selected:
                try:
                    if source_tables and selected != folders[-1]:
                        raise RuntimeError(
                            "Chỉ được chạy lại từng file của snapshot mới nhất để "
                            "không ghi dữ liệu cũ vào bảng current"
                        )
                    selected_window = _window(selected, expected_windows)
                    if window and selected_window != window:
                        raise RuntimeError("Window không khớp snapshot")
                    source_path = remote_join(source.remote_base, folder_names[selected])
                    metadata_text, extra_files = read_metadata(
                        remote, source_path, contract, source_schema
                    )
                    metadata = parse_metadata(
                        metadata_text, target, source_schema,
                        delimiter=contract.delimiter, null_marker=contract.null_marker,
                    )
                    requested: list[str] = []
                    if source_tables:
                        by_fold = {name.casefold(): name for name in metadata}
                        missing = [name for name in source_tables if name.casefold() not in by_fold]
                        if missing:
                            raise RuntimeError(
                                "Metadata không có bảng cần chạy lại: " + ", ".join(missing)
                            )
                        requested = [by_fold[name.casefold()] for name in source_tables]
                    active_tables = requested or list(metadata)
                    names = sorted([f"{table}{DATA_SUFFIX}" for table in active_tables] + extra_files)
                    first = remote.file_states(source_path, names)
                    if stable_seconds:
                        remaining = float(stable_seconds)
                        while remaining > 0:
                            raise_if_canceled(cancel_check)
                            interval = min(1.0, remaining)
                            time_module.sleep(interval)
                            remaining -= interval
                    raise_if_canceled(cancel_check)
                    second = remote.file_states(source_path, names)
                    assert_files_ready(names, first, second)
                    return PreparedSnapshot(
                        snapshot_key=selected,
                        window=selected_window,
                        source_path=source_path,
                        metadata=metadata,
                        metadata_text=metadata_text,
                        schema_hash=hashlib.sha256(metadata_text.encode()).hexdigest(),
                        manifest_hash=_manifest_hash(second),
                        file_states=second,
                        selected_tables=tuple(requested),
                    )
                except RuntimeError as exc:
                    if max_wait_minutes <= 0:
                        raise
                    last_problem = str(exc)
        raise_if_canceled(cancel_check)
        if time_module.monotonic() >= deadline:
            suffix = f" cho window {window}" if window else ""
            detail = f": {last_problem}" if last_problem else ""
            raise RuntimeError(f"Snapshot chưa sẵn sàng{suffix} trên nguồn SSH{detail}")
        remaining = float(max(1, poll_seconds))
        while remaining > 0:
            raise_if_canceled(cancel_check)
            interval = min(1.0, remaining)
            time_module.sleep(interval)
            remaining -= interval
