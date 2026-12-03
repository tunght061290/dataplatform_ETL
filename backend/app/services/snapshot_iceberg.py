"""Iceberg side of the Snapshot SSH loader (replaces SS `LOAD DATA` staging).

One CSV is read once over SSH. Every row is written, in batches, into three
open transactions — Raw (verbatim text), Current (typed) and the History slice
(typed + DAY_KEY + SOURCE_FILE) — and nothing becomes visible until the loader
commits them in its publish phase, after every CSV of the snapshot was read.
A CSV that fails leaves all three tables exactly as they were; its
transactions are simply never committed (their files become orphans).

Current and Raw are replaced whole (`overwrite`); History replaces only its own
slice (`overwrite_filter`), so a rerun of a snapshot never touches another day.
"""
from __future__ import annotations

import csv
from datetime import datetime
from typing import Any, Callable

import pyarrow as pa
import structlog

from app.core.config import settings
from app.integrations.iceberg_client import ensure_namespace, get_iceberg_catalog
from app.services.snapshot_contract import HISTORY_SUFFIX, raise_if_canceled
from app.services.snapshot_metadata import iceberg_type, to_iceberg

logger = structlog.get_logger(__name__)

BATCH_ROWS = 50_000
NULL_MARKER = r"\N"
csv.field_size_limit(1 << 30)


def _string():
    from pyiceberg.types import StringType
    return StringType()


def raw_fields(metadata: list[dict[str, str]]) -> list[tuple[str, Any]]:
    return [(row["column_name"].upper(), _string()) for row in metadata]


def typed_fields(metadata: list[dict[str, str]]) -> list[tuple[str, Any]]:
    return [(row["column_name"].upper(), iceberg_type(row)) for row in metadata]


def history_fields(metadata: list[dict[str, str]]) -> list[tuple[str, Any]]:
    return [("DAY_KEY", _string()), ("SOURCE_FILE", _string())] + typed_fields(metadata)


def dq_fields() -> list[tuple[str, Any]]:
    from pyiceberg.types import TimestampType
    names = ("SNAPSHOT_ID", "TABLE_NAME", "COLUMN_NAME", "SOURCE_PK", "SOURCE_VALUE",
             "SOURCE_DATA_TYPE", "TARGET_DATA_TYPE", "ERROR_CODE", "ERROR_MESSAGE")
    return [(name, _string()) for name in names] + [("DETECTED_AT", TimestampType())]


def run_fields() -> list[tuple[str, Any]]:
    from pyiceberg.types import IntegerType, LongType, TimestampType
    s, i, l, t = _string(), IntegerType(), LongType(), TimestampType()
    return [
        ("SNAPSHOT_KEY", s), ("WINDOW_KEY", s), ("STATUS", s), ("TABLE_COUNT", i),
        ("COLUMN_COUNT", i), ("SOURCE_ROW_COUNT", l), ("TARGET_ROW_COUNT", l),
        ("DQ_ERROR_COUNT", l), ("SCHEMA_HASH", s), ("STARTED_AT", t), ("COMPLETED_AT", t),
        ("ERROR_MESSAGE", s), ("RECON_STATUS", s), ("RECON_MISMATCH_COUNT", i),
    ]


def ensure_table(namespace: str, name: str, fields: list[tuple[str, Any]]):
    """Create, verify or extend (append-only) a table; refuse breaking drift."""
    from pyiceberg.exceptions import NoSuchTableError
    from pyiceberg.schema import Schema
    from pyiceberg.types import NestedField

    catalog = get_iceberg_catalog()
    try:
        table = catalog.load_table((namespace, name))
    except NoSuchTableError:
        ensure_namespace(namespace)
        schema = Schema(*[
            NestedField(index, field_name, field_type, required=False)
            for index, (field_name, field_type) in enumerate(fields, 1)
        ])
        return catalog.create_table((namespace, name), schema=schema)
    existing = [(field.name, field.field_type) for field in table.schema().fields]
    wanted = [field_name for field_name, _ in fields]
    if [field_name for field_name, _ in existing] != wanted[: len(existing)]:
        raise RuntimeError(f"{namespace}.{name} thay đổi thứ tự/tên cột không tương thích")
    for (field_name, field_type), (_, current) in zip(fields, existing):
        if field_type != current:
            raise RuntimeError(
                f"{namespace}.{name}.{field_name} đổi kiểu không tương thích "
                f"(đích={current}, metadata={field_type})"
            )
    if len(existing) < len(fields):
        with table.update_schema() as update:
            for field_name, field_type in fields[len(existing):]:
                update.add_column(field_name, field_type)
        table = catalog.load_table((namespace, name))
    return table


def existing_current_tables(namespace: str, prefix: str) -> set[str]:
    catalog = get_iceberg_catalog()
    try:
        names = [ident[-1] for ident in catalog.list_tables(namespace)]
    except Exception:  # noqa: BLE001 — a missing namespace has no tables yet
        return set()
    return {
        name.casefold() for name in names
        if name.casefold().startswith(prefix.casefold())
        and not name.upper().endswith(HISTORY_SUFFIX)
    }


def _arrow(table, columns: list[list[Any]]) -> pa.Table:
    schema = table.schema().as_arrow()
    arrays = [pa.array(values, type=field.type) for values, field in zip(columns, schema)]
    return pa.Table.from_arrays(arrays, schema=schema)


class StagedTable:
    """The open transactions of one source table (Raw, Current and, unless
    the pipeline keeps no history, the History slice), ready to publish."""

    def __init__(self, raw_table, current_table, history_table, slice_filter) -> None:
        self.tx_raw = raw_table.transaction()
        self.tx_current = current_table.transaction()
        self.tx_history = history_table.transaction() if history_table is not None else None
        self._tables = (raw_table, current_table, history_table)
        self._slice = slice_filter
        self.rows = 0
        self.dq: list[tuple[Any, ...]] = []

    def write(self, raw_columns: list[list[Any]], typed_columns: list[list[Any]],
              day_key: str, source_file: str) -> None:
        raw_table, current_table, history_table = self._tables
        count = len(raw_columns[0]) if raw_columns else 0
        raw = _arrow(raw_table, raw_columns)
        typed = _arrow(current_table, typed_columns)
        history = (
            _arrow(history_table, [[day_key] * count, [source_file] * count, *typed_columns])
            if self.tx_history is not None else None
        )
        if self.rows == 0:
            self.tx_raw.overwrite(raw)
            self.tx_current.overwrite(typed)
            if self.tx_history is not None:
                self.tx_history.overwrite(history, overwrite_filter=self._slice)
        else:
            self.tx_raw.append(raw)
            self.tx_current.append(typed)
            if self.tx_history is not None:
                self.tx_history.append(history)
        self.rows += count

    def finish_empty(self) -> None:
        from pyiceberg.expressions import AlwaysTrue

        self.tx_raw.delete(AlwaysTrue())
        self.tx_current.delete(AlwaysTrue())
        if self.tx_history is not None:
            self.tx_history.delete(self._slice)

    def publish(self) -> None:
        self.tx_raw.commit_transaction()
        self.tx_current.commit_transaction()
        if self.tx_history is not None:
            self.tx_history.commit_transaction()


def stage_csv(
    stream, *, table: str, metadata: list[dict[str, str]], staged: StagedTable,
    snapshot_key: str, current_name: str, source_file: str,
    on_progress: Callable[[int], None] | None = None,
    cancel_check: Callable[[], bool] | None = None,
    delimiter: str = "|",
    null_marker: str = NULL_MARKER,
) -> StagedTable:
    """Read one CSV into the staged transactions: `delimiter`-separated,
    '"' enclosed, no escape character, `null_marker` is NULL (the source's
    file contract; defaults '|' and ``\\N``)."""
    header = [row["column_name"] for row in metadata]
    names = [name.upper() for name in header]
    width = len(header)
    reader = csv.reader(stream, delimiter=delimiter, quotechar='"', doublequote=True)
    first = next(reader, None)
    if not first:
        raise RuntimeError(f"{table}.csv rỗng")
    if first != header:
        raise RuntimeError(f"{table}.csv header không khớp metadata")
    pk_index = names.index("ID") if "ID" in names else None
    day_key = snapshot_key[:8]
    raw_cols: list[list[Any]] = [[] for _ in range(width)]
    typed_cols: list[list[Any]] = [[] for _ in range(width)]
    buffered = 0
    for line_no, record in enumerate(reader, 2):
        if len(record) != width:
            raise RuntimeError(f"{table}.csv dòng {line_no} có {len(record)} cột, metadata {width}")
        if record == header:
            raise RuntimeError(f"{table} lặp dòng header trong phần dữ liệu")
        pk = None
        if pk_index is not None and record[pk_index] != null_marker:
            pk = f"ID={record[pk_index]}"
        for index, (value, meta) in enumerate(zip(record, metadata)):
            raw_value = None if value == null_marker else value
            raw_cols[index].append(raw_value)
            converted, issue = to_iceberg(raw_value, meta)
            typed_cols[index].append(converted)
            if issue:
                staged.dq.append((
                    snapshot_key, current_name, names[index], pk, raw_value,
                    meta["data_type"], str(iceberg_type(meta)), issue[0], issue[1],
                    datetime.now(),
                ))
        buffered += 1
        if buffered >= BATCH_ROWS:
            raise_if_canceled(cancel_check)
            staged.write(raw_cols, typed_cols, day_key, source_file)
            raw_cols = [[] for _ in range(width)]
            typed_cols = [[] for _ in range(width)]
            buffered = 0
            if on_progress is not None:
                on_progress(staged.rows)
    if buffered:
        staged.write(raw_cols, typed_cols, day_key, source_file)
    if staged.rows == 0:
        staged.finish_empty()
    if on_progress is not None:
        on_progress(staged.rows)
    return staged


def replace_rows(namespace: str, name: str, fields, rows: list[tuple[Any, ...]], row_filter) -> None:
    """Atomically replace the rows matching ``row_filter`` (DQ slice, run row)."""
    table = ensure_table(namespace, name, fields)
    tx = table.transaction()
    if rows:
        columns = [list(column) for column in zip(*rows)]
        tx.overwrite(_arrow(table, columns), overwrite_filter=row_filter)
    else:
        tx.delete(row_filter)
    tx.commit_transaction()


def read_rows(namespace: str, name: str, row_filter) -> list[dict[str, Any]]:
    from pyiceberg.exceptions import NoSuchTableError

    try:
        table = get_iceberg_catalog().load_table((namespace, name))
    except NoSuchTableError:
        return []
    return table.scan(row_filter=row_filter).to_arrow().to_pylist()


def count_rows(namespace: str, name: str, where: str = "", params: tuple = ()) -> int:
    """COUNT(*) through StarRocks — what readers of the lake actually see."""
    import pymysql

    from app.core.starrocks_dsn import parse_starrocks_dsn

    cfg = parse_starrocks_dsn(settings.STARROCKS_URL)
    conn = pymysql.connect(host=cfg.host, port=cfg.port, user=cfg.user, password=cfg.password,
                           connect_timeout=30, read_timeout=600, autocommit=True)
    try:
        with conn.cursor() as cur:
            cur.execute(f"SET CATALOG `{settings.STARROCKS_ICEBERG_CATALOG}`")
            cur.execute(f"SELECT COUNT(*) FROM `{namespace}`.`{name}`" + (f" WHERE {where}" if where else ""), params)
            return int(cur.fetchone()[0])
    finally:
        conn.close()
