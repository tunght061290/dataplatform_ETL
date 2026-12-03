"""Snapshot SSH contracts shared by the inspector and the Iceberg loader.

A snapshot source (HRM on server 40) delivers one timestamped folder per
window: `information_schema_columns.csv` plus one pipe-delimited CSV per table.
On the Iceberg lake every source table becomes three tables in one namespace:

- ``<CODE>_RAW_PUBLIC_<T>``  verbatim text of the latest snapshot,
- ``<CODE>_PUBLIC_<T>``      typed copy of the latest snapshot,
- ``<CODE>_PUBLIC_<T>_HIST`` typed history, one slice per (DAY_KEY, SOURCE_FILE),

plus ``<CODE>_IMPORT_DQ_ERRORS`` (values that did not fit their type) and
``<CODE>_SNAPSHOT_RUNS`` (one row per snapshot). The names match the SS
deployment's so the same queries work on both.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any, Callable

from app.services.snapshot_remote import RemoteFileState

HISTORY_SUFFIX = "_HIST"
METADATA_FILE = "information_schema_columns.csv"
DATA_SUFFIX = ".csv"
IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*$")


def validate_identifier(name: str, label: str) -> None:
    if not IDENT_RE.fullmatch(name) or len(name) > 128:
        raise RuntimeError(f"{label} không hợp lệ: {name!r}")


@dataclass(frozen=True)
class FileContract:
    """How one source writes its snapshot folders (connection settings).

    The defaults are the convention the first source used — a
    `information_schema.columns` export named ``information_schema_columns.csv``,
    ``|``-separated UTF-8 files, ``\\N`` for NULL, folders named
    ``YYYYMMDD_HHMMSS`` — so a connection saved before these were settings
    reads exactly as before. An empty ``metadata_file`` means the source ships
    no metadata: tables are the data files present, columns their header row,
    every column text.
    """

    metadata_file: str = METADATA_FILE
    delimiter: str = "|"
    encoding: str = "utf-8-sig"
    null_marker: str = r"\N"
    folder_format: str = "%Y%m%d_%H%M%S"


def file_contract(extra: dict | None) -> FileContract:
    """The file contract a connection's `extra` declares. A key that is absent
    keeps the default; an empty metadata file name is meaningful (no file)."""
    extra = extra or {}
    defaults = FileContract()

    def pick(key: str, default: str) -> str:
        value = extra.get(key)
        return default if value is None else str(value)

    return FileContract(
        metadata_file=pick("metadata_file", defaults.metadata_file).strip(),
        delimiter=pick("delimiter", defaults.delimiter),
        encoding=pick("encoding", defaults.encoding),
        null_marker=pick("null_marker", defaults.null_marker),
        folder_format=pick("folder_format", defaults.folder_format),
    )


@dataclass(frozen=True)
class SnapshotSourceConfig:
    host: str
    port: int
    username: str
    password: str = field(repr=False)
    remote_base: str
    ssh_fingerprint: str
    timeout: int = 30
    contract: FileContract = field(default_factory=FileContract)


@dataclass(frozen=True)
class SnapshotTargetConfig:
    """Where one logical snapshot source lands.

    ``database`` is the Iceberg namespace (``raw`` on this lake). A separate
    ``raw_database`` namespace is honoured when configured; ``legacy`` naming
    (Raw tables named like Current) requires it, as on SS.
    """

    database: str
    source_code: str
    raw_database: str | None = None
    raw_table_name_mode: str = "isolated"
    # Off: no `_HIST` table — Raw and Current hold the latest snapshot only.
    keep_history: bool = True

    def __post_init__(self) -> None:
        validate_identifier(self.database, "Namespace đích")
        if not re.fullmatch(r"[A-Z][A-Z0-9_]{1,15}", self.source_code):
            raise RuntimeError(f"Mã nguồn không hợp lệ: {self.source_code!r}")
        if self.raw_database is not None:
            validate_identifier(self.raw_database, "Namespace Raw")
        if self.raw_table_name_mode not in {"isolated", "legacy"}:
            raise RuntimeError(
                f"Kiểu tên bảng Raw không hợp lệ: {self.raw_table_name_mode!r}"
            )
        if (
            self.raw_table_name_mode == "legacy"
            and self.resolved_raw_database.casefold() == self.database.casefold()
        ):
            raise RuntimeError("Raw kiểu legacy phải ở namespace khác Current/History")

    @property
    def resolved_raw_database(self) -> str:
        return self.raw_database or self.database

    @property
    def raw_prefix(self) -> str:
        return f"{self.source_code}_RAW_PUBLIC_"

    @property
    def current_prefix(self) -> str:
        return f"{self.source_code}_PUBLIC_"

    @property
    def dq_table(self) -> str:
        return f"{self.source_code}_IMPORT_DQ_ERRORS"

    @property
    def run_table(self) -> str:
        return f"{self.source_code}_SNAPSHOT_RUNS"

    def raw_table(self, source_table: str) -> str:
        if self.raw_table_name_mode == "legacy":
            return self.current_prefix + source_table.upper()
        return self.raw_prefix + source_table.upper()

    def current_table(self, source_table: str) -> str:
        return self.current_prefix + source_table.upper()

    def history_table(self, source_table: str) -> str:
        return self.current_table(source_table) + HISTORY_SUFFIX


@dataclass(frozen=True)
class PreparedSnapshot:
    snapshot_key: str
    window: str
    source_path: str
    metadata: dict[str, list[dict[str, str]]]
    metadata_text: str
    schema_hash: str
    manifest_hash: str
    file_states: dict[str, RemoteFileState]
    selected_tables: tuple[str, ...] = ()

    @property
    def table_count(self) -> int:
        return len(self.metadata)

    @property
    def column_count(self) -> int:
        return sum(len(rows) for rows in self.metadata.values())

    @property
    def active_metadata(self) -> dict[str, list[dict[str, str]]]:
        if not self.selected_tables:
            return self.metadata
        return {table: self.metadata[table] for table in self.selected_tables}

    @property
    def active_column_count(self) -> int:
        return sum(len(rows) for rows in self.active_metadata.values())


class SnapshotLoadError(RuntimeError):
    """Load failure enriched with the CSV/table that needs operator action."""

    def __init__(
        self,
        message: str,
        *,
        source_table: str | None,
        stage: str,
        partial_result: dict[str, Any] | None = None,
        file_errors: dict[str, dict[str, str]] | None = None,
    ) -> None:
        super().__init__(message)
        self.source_table = source_table
        self.stage = stage
        self.partial_result = partial_result or {}
        self.file_errors = file_errors or {}


class SnapshotCanceledError(RuntimeError):
    """Cooperative stop requested by the operator at a safe loader boundary."""

    def __init__(self, message: str = "Đã dừng theo yêu cầu người dùng") -> None:
        super().__init__(message)
        self.partial_result: dict[str, Any] = {}


def raise_if_canceled(cancel_check: Callable[[], bool] | None) -> None:
    if cancel_check is not None and cancel_check():
        raise SnapshotCanceledError()
