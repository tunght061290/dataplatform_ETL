"""Row deletes on an Iceberg table that never hold a whole data file in memory.

PyIceberg 0.11's ``Table.delete`` is copy-on-write only (merge-on-read falls
back to it, pyiceberg/table/__init__.py:684): every data file the filter may
touch is read whole into Arrow (``ArrowScan.to_table``), filtered into a second
copy and written back. The lake's adopted history files each hold years of a
table — PIMA_PPS_SUBS_DATA_SRV_EY_17808_KQ: 7.6M rows from 2021 to 2026 per
file, 348 MB on disk, 2.3 GB once in Arrow — so reloading one old period
rewrote every such file at up to ~10 GB per run, and on 20/10/2026 the host
OOM-killed the run (and once SingleStore's SeaTunnel) four times.

Same commits as PyIceberg — a DELETE dropping in metadata the files the filter
covers whole, then one OVERWRITE replacing each partly covered file — but:

* a file is first checked on the filter's columns alone; one with no matching
  row is left as it is (PyIceberg reads it whole to find that out);
* a partly covered file is decoded ``BATCH_ROWS`` rows at a time and the rows
  it keeps are written out every ``flush_bytes``, so memory stays near one
  compressed row group plus one batch plus one flush, whatever the file's size.

PyIceberg's own readers are not used for the rewrite: ``to_record_batches``
lists all of a file's batches before yielding any (pyiceberg/io/pyarrow.py:1782)
and its fragment scanner pre-buffers and reads ahead whole row groups (2.5M
rows, ~760 MB decoded, in the 17808 files). The file is read with
``ParquetFile.iter_batches`` and projected to the table schema by PyIceberg's
``_to_requested_schema``, as ``_task_to_record_batches`` does (pyarrow.py:1651).
"""
from __future__ import annotations

import itertools
import uuid
from dataclasses import dataclass
from typing import Any, Optional

import pyarrow as pa

# Kept rows buffered before they are written out as data files.
FLUSH_BYTES = 64 * 1024 * 1024
# Rows decoded at a time from a data file being rewritten.
BATCH_ROWS = 65_536
# Read buffer for a data file being rewritten, raised to its largest column
# chunk: pyarrow's buffered stream fails on a chunk bigger than the buffer
# ("Cannot shrink read buffer if buffered data remains" — an 11.2 MB chunk of
# BSS_TINHCUOC_SD_GOI_DADV against 8 MB, 03/11/2026).
STREAM_BUFFER_BYTES = 8 * 1024 * 1024


@dataclass
class DeleteStats:
    files_checked: int = 0      # files the filter's bounds could not rule out
    files_untouched: int = 0    # ... holding no matching row after all
    files_rewritten: int = 0
    rows_deleted: int = 0       # by rewrites; whole-file drops are in the snapshot summary
    files_written: int = 0
    peak_buffer_bytes: int = 0


def _batches(scan: Any, task: Any, deletes: dict) -> Any:
    # The generator behind ArrowScan.to_record_batches, without its list().
    return scan._record_batches_from_scan_tasks_and_deletes([task], deletes)


def _stream_file(meta: Any, io: Any, task: Any, schema: Any, batch_rows: int) -> Any:
    """A data file's rows in the table's current schema, ``batch_rows`` at a time."""
    import pyarrow.parquet as pq
    from pyiceberg.io.pyarrow import (
        _get_column_projection_values,
        _to_requested_schema,
        pyarrow_to_schema,
    )
    from pyiceberg.schema import prune_columns
    from pyiceberg.types import ListType, MapType

    downcast = meta.format_version <= 2
    with io.new_input(task.file.file_path).open() as fin:
        footer = pq.read_metadata(fin)
        largest = max(
            (footer.row_group(g).column(c).total_compressed_size
             for g in range(footer.num_row_groups) for c in range(footer.num_columns)),
            default=0,
        )
        parquet = pq.ParquetFile(
            fin, metadata=footer, pre_buffer=False,
            buffer_size=max(STREAM_BUFFER_BYTES, largest + 1024 * 1024),
        )
        file_schema = pyarrow_to_schema(
            parquet.schema_arrow, meta.name_mapping(),
            downcast_ns_timestamp_to_us=downcast, format_version=meta.format_version,
        )
        missing = _get_column_projection_values(
            task.file, schema, meta.schema(), meta.specs().get(task.file.spec_id), file_schema.field_ids,
        )
        wanted = {i for i in schema.field_ids if not isinstance(schema.find_type(i), (MapType, ListType))}
        file_project = prune_columns(file_schema, wanted, select_full_types=False)
        for batch in parquet.iter_batches(batch_size=batch_rows,
                                          columns=[c.name for c in file_project.columns]):
            yield _to_requested_schema(
                schema, file_project, batch, downcast_ns_timestamp_to_us=downcast,
                projected_missing_fields=missing, allow_timestamp_tz_mismatch=True,
            )


def bounded_delete(
    tbl: Any,
    delete_filter: Any,
    *,
    snapshot_properties: Optional[dict[str, str]] = None,
    branch: Optional[str] = None,
    case_sensitive: bool = True,
    flush_bytes: int = FLUSH_BYTES,
    batch_rows: int = BATCH_ROWS,
) -> DeleteStats:
    """Delete the rows matching ``delete_filter`` from ``tbl`` (on ``branch``)."""
    from pyiceberg.expressions import AlwaysTrue
    from pyiceberg.expressions.visitors import bind, extract_field_ids
    from pyiceberg.io.pyarrow import (
        ArrowScan,
        _dataframe_to_data_files,
        _expression_to_complementary_pyarrow,
        _read_all_delete_files,
    )
    from pyiceberg.table import MAIN_BRANCH

    branch = branch or MAIN_BRANCH
    props = dict(snapshot_properties or {})
    stats = DeleteStats()
    with tbl.transaction() as tx:
        with tx.update_snapshot(snapshot_properties=props, branch=branch).delete() as dropped:
            dropped.delete_by_predicate(delete_filter, case_sensitive)
        if not dropped.rewrites_needed:
            return stats

        meta = tx.table_metadata
        schema = meta.schema()
        bound = bind(schema, delete_filter, case_sensitive)
        keep = _expression_to_complementary_pyarrow(bound, schema)
        filter_schema = schema.select(
            *(schema.find_column_name(i) for i in extract_field_ids(bound)),
            case_sensitive=case_sensitive,
        )
        tasks = list(tx._scan(row_filter=delete_filter, case_sensitive=case_sensitive)
                     .use_ref(branch).plan_files())
        commit_uuid = uuid.uuid4()
        counter = itertools.count(0)
        replaced: list[tuple[Any, list[Any]]] = []

        def write(parts: list[pa.Table]) -> list[Any]:
            return list(_dataframe_to_data_files(
                io=tbl.io, df=pa.concat_tables(parts), table_metadata=meta,
                write_uuid=commit_uuid, counter=counter,
            ))

        for task in tasks:
            stats.files_checked += 1
            deletes = _read_all_delete_files(tbl.io, [task])
            probe = ArrowScan(table_metadata=meta, io=tbl.io, projected_schema=filter_schema,
                              row_filter=delete_filter, case_sensitive=case_sensitive)
            if not any(batch.num_rows for batch in _batches(probe, task, deletes)):
                stats.files_untouched += 1
                continue
            if deletes:   # position deletes to apply: PyIceberg's reader (the lake writes none)
                rows = _batches(ArrowScan(table_metadata=meta, io=tbl.io, projected_schema=schema,
                                          row_filter=AlwaysTrue(), case_sensitive=case_sensitive),
                                task, deletes)
            else:
                rows = _stream_file(meta, tbl.io, task, schema, batch_rows)
            written: list[Any] = []
            buffer: list[pa.Table] = []
            buffered = 0
            for batch in rows:
                kept = pa.Table.from_batches([batch]).filter(keep)
                stats.rows_deleted += batch.num_rows - kept.num_rows
                if kept.num_rows:
                    buffer.append(kept)
                    buffered += kept.nbytes
                    stats.peak_buffer_bytes = max(stats.peak_buffer_bytes, buffered)
                if buffered >= flush_bytes:
                    written += write(buffer)
                    buffer, buffered = [], 0
            if buffer:
                written += write(buffer)
            replaced.append((task.file, written))
            stats.files_rewritten += 1
            stats.files_written += len(written)
            pa.default_memory_pool().release_unused()

        if replaced:
            with tx.update_snapshot(snapshot_properties=props, branch=branch).overwrite() as rewrite:
                rewrite.commit_uuid = commit_uuid
                for original, new_files in replaced:
                    rewrite.delete_data_file(original)
                    for data_file in new_files:
                        rewrite.append_data_file(data_file)
    return stats
