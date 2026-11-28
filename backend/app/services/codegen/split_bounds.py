"""Bounded dictionary reads; missing bounds do not silently trigger MIN/MAX."""
from __future__ import annotations
import asyncio
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Iterable
import structlog
from app.core.exceptions import ValidationException

logger = structlog.get_logger()
_BOUNDS_TIMEOUT_SEC = 10.0
_IN_LIST_LIMIT = 900
_CLEANUP_TIMEOUT_SEC = 2.0
_PENDING_BOUNDS: dict[tuple, asyncio.Task] = {}
BoundsMap = dict[tuple[str, str], dict[str, tuple[str, str]]]


class _BoundsCleanupError(RuntimeError):
    pass


@dataclass
class _BoundsRequest:
    deadline: float
    stop: threading.Event = field(default_factory=threading.Event)
    db: Any = None

    def checkpoint(self):
        remaining = self.deadline - time.monotonic()
        if self.stop.is_set() or remaining <= 0:
            raise TimeoutError("bounds planning deadline exceeded")
        if self.db is not None:
            self.db.call_timeout = max(1, int(remaining * 1000))

    def cancel(self):
        self.stop.set()
        db = self.db
        if db is not None:
            try:
                db.cancel()
            except Exception:
                pass  # worker owns close; never close concurrently


def _fetch_oracle_bounds_sync(conn_params, pairs, request=None) -> BoundsMap:
    from app.services.codegen.numeric_profile import _connect_oracle_sync
    request = request or _BoundsRequest(time.monotonic() + _BOUNDS_TIMEOUT_SEC)
    request.checkpoint()
    db = _connect_oracle_sync(conn_params)
    request.db = db
    out: BoundsMap = {}
    cur = None
    try:
        request.checkpoint()
        cur = db.cursor()
        ordered = sorted(pairs)
        # Exact pairs bound both cardinalities, without an owner/table cross product.
        for start in range(0, len(ordered), _IN_LIST_LIMIT):
            binds, predicates = {}, []
            for i, (owner, table) in enumerate(ordered[start:start + _IN_LIST_LIMIT]):
                binds[f"o{i}"], binds[f"t{i}"] = owner, table
                predicates.append(f"(s.owner = :o{i} AND s.table_name = :t{i})")
            request.checkpoint()
            cur.execute(
                f"""
                SELECT s.owner, s.table_name, s.column_name,
                       TO_CHAR(utl_raw.cast_to_number(s.low_value), 'TM9',
                               'NLS_NUMERIC_CHARACTERS=''.,'''),
                       TO_CHAR(utl_raw.cast_to_number(s.high_value), 'TM9',
                               'NLS_NUMERIC_CHARACTERS=''.,''')
                FROM all_tab_col_statistics s
                JOIN all_tab_columns c
                  ON c.owner = s.owner AND c.table_name = s.table_name
                 AND c.column_name = s.column_name
                WHERE ({' OR '.join(predicates)})
                  AND c.data_type IN ('NUMBER', 'FLOAT')
                  AND s.last_analyzed IS NOT NULL
                  AND s.low_value IS NOT NULL AND s.high_value IS NOT NULL
                """, binds,
            )
            while True:
                request.checkpoint()
                rows = cur.fetchmany(256)
                if not rows:
                    break
                for owner, table, column, low, high in rows:
                    if (owner, table) in pairs and low is not None and high is not None:
                        out.setdefault((owner, table), {})[column] = (str(low), str(high))
        request.checkpoint()
        return out
    finally:
        try:
            if cur is not None:
                cur.close()
        finally:
            try:
                db.close()
            except Exception as exc:
                raise _BoundsCleanupError("source connection close failed") from exc
            finally:
                request.db = None


def _consume(task):
    if not task.cancelled():
        task.exception()


def tables_needing_bounds(pipe, tables, columns_by_table, row_counts):
    """Only query statistics for tables that will actually use numeric ranges."""
    from app.services.codegen.seatunnel_generator import pick_split_strategy
    wanted = []
    for table in tables:
        if getattr(table, "partition_values", None):
            continue
        if getattr(table, "partition_lower_bound", None) is not None:
            continue
        key = (table.source_schema or "", table.source_table)
        strategy, _, _ = pick_split_strategy(
            table, columns_by_table.get(key),
            getattr(table, "partition_column", None) or getattr(pipe, "partition_column", None),
            row_count_est=row_counts.get(key, 0),
            sync_mode=getattr(table, "sync_mode", None) or pipe.sync_mode,
            reader_limit=getattr(table, "reader_parallelism", None) or pipe.parallelism,
        )
        if strategy == "column":
            wanted.append(table)
    return wanted


async def fetch_split_bounds(source_conn: Any, tables: Iterable[Any]) -> BoundsMap:
    if (getattr(source_conn, "db_type", "") or "").casefold() != "oracle":
        return {}
    pairs = {
        ((t.source_schema or "").upper(), (t.source_table or "").upper())
        for t in tables if getattr(t, "source_table", None)
    }
    if not pairs:
        return {}
    from app.services.codegen.numeric_profile import conn_params_from_connection
    request = _BoundsRequest(time.monotonic() + _BOUNDS_TIMEOUT_SEC)
    worker = None
    identity = (getattr(source_conn, "id", None), getattr(source_conn, "host", None),
                getattr(source_conn, "database_name", None), getattr(source_conn, "username", None))
    pending = _PENDING_BOUNDS.get(identity)
    if pending is not None and not pending.done():
        raise ValidationException("Kết nối metadata của nguồn chưa đóng; chưa submit pipeline mới.")
    try:
        params = conn_params_from_connection(source_conn)
        worker = asyncio.create_task(asyncio.to_thread(_fetch_oracle_bounds_sync, params, pairs, request))
        _PENDING_BOUNDS[identity] = worker
        def released(task):
            if _PENDING_BOUNDS.get(identity) is task:
                _PENDING_BOUNDS.pop(identity, None)
        worker.add_done_callback(released)
        return await asyncio.wait_for(asyncio.shield(worker), _BOUNDS_TIMEOUT_SEC)
    except (TimeoutError, asyncio.CancelledError) as exc:
        request.stop.set()
        cancel = asyncio.create_task(asyncio.to_thread(request.cancel))
        cancel.add_done_callback(_consume)
        if worker is not None:
            try:
                await asyncio.wait_for(asyncio.shield(worker), _CLEANUP_TIMEOUT_SEC)
            except TimeoutError:
                if not worker.done():
                    worker.add_done_callback(_consume)
                    raise ValidationException(
                        "Không xác nhận được đóng kết nối metadata sau timeout; chưa submit pipeline."
                    ) from exc
            except _BoundsCleanupError as cleanup:
                raise ValidationException("Đóng kết nối metadata thất bại; chưa submit pipeline.") from cleanup
            except Exception:
                pass  # worker's finally has already closed its connection
        if isinstance(exc, asyncio.CancelledError):
            raise
        logger.warning("split_bounds_unavailable", error="deadline exceeded", tables=len(pairs))
        return {}
    except _BoundsCleanupError as exc:
        raise ValidationException("Đóng kết nối metadata thất bại; chưa submit pipeline.") from exc
    except Exception as exc:
        logger.warning("split_bounds_unavailable", error=f"{type(exc).__name__}: {exc}"[:200], tables=len(pairs))
        return {}


def bounds_for(bounds, schema, table, column) -> tuple[str, str] | None:
    if not bounds or not column or not table:
        return None
    per_table = bounds.get(((schema or "").upper(), table.upper()))
    if not per_table:
        return None
    wanted = column.strip().strip('"').casefold()
    for name, pair in per_table.items():
        if str(name).casefold() == wanted:
            return pair
    return None
