"""What a retry still owes: its parent's failed tables that no later run has loaded."""

from __future__ import annotations

from typing import Any, Iterable, Optional

from sqlalchemy import select

from app.core.exceptions import ConflictException
from app.models.pipeline_run import PipelineRun
from app.models.pipeline_table import PipelineTableRun
from app.services.batch_run_contract import covers, parent_window, requested_window


class RetryAlreadyHealed(ConflictException):
    """Every table a retry was asked for has been loaded by a later run."""


def _same_data(pipe, parent, later, table) -> bool:
    """Whether `later`'s success loaded what `parent` failed to load."""
    if (getattr(table, "sync_mode", None) or pipe.sync_mode) != "incremental":
        return True  # a full load replaces everything the parent would have loaded
    wanted = parent_window(pipe, parent, table)
    got = requested_window(later, table)
    if wanted is None:
        # A cursor table: the parent did not commit its cursor, so a later
        # cursor read went on from where the parent had started. A reload of
        # a fixed range (a window) did not read that tail.
        return got is None
    if got is None:
        return False
    return covers(got, wanted, getattr(table, "watermark_value_kind", None))


async def healed_tables(session, pipe, parent, tables: Iterable[Any]) -> dict[str, int]:
    """Table id → number of a later run that already loaded what `parent` was asked to.

    A later success of a sliced table loaded *its* day's slice; only one whose
    window covers the parent's window repairs the parent.
    """
    by_id = {t.id: t for t in tables}
    if not by_id:
        return {}
    rows = (
        await session.execute(
            select(PipelineTableRun.pipeline_table_id, PipelineRun)
            .join(PipelineRun, PipelineRun.id == PipelineTableRun.run_id)
            .where(
                PipelineTableRun.pipeline_table_id.in_(list(by_id)),
                PipelineTableRun.status == "success",
                PipelineRun.pipeline_id == pipe.id,
                PipelineRun.id != parent.id,
                PipelineRun.created_at > parent.created_at,
            )
            .order_by(PipelineRun.created_at)
        )
    ).all()
    out: dict[str, int] = {}
    for table_id, later in rows:
        key = str(table_id)
        if key not in out and _same_data(pipe, parent, later, by_id[table_id]):
            out[key] = later.run_number
    return out


async def still_owed(session, pipe, parent, tables: list[Any]) -> list[Any]:
    """`tables` minus the ones a later run repaired; raises when none is left."""
    healed = await healed_tables(session, pipe, parent, tables)
    owed = [t for t in tables if str(t.id) not in healed]
    if not owed:
        done = ", ".join(
            f"{t.source_table} (run #{healed[str(t.id)]})" for t in tables
        )
        raise RetryAlreadyHealed(
            f"Không còn bảng nào cần chạy lại: đã được nạp thành công ở run sau — {done}."
        )
    return owed


def requested_retry_ids(
    tables: list[Any],
    retry_table_ids: Optional[Iterable[Any]],
    table_ordinals: Optional[Iterable[int]],
) -> Optional[set[str]]:
    """The subset a retry request names, as stable table ids (None = every failed table).

    Requests queued before ids were sent carry ordinals; they are read against
    the current tables, the only ones a retry can still load.
    """
    if retry_table_ids is not None:
        return {str(i) for i in retry_table_ids}
    if table_ordinals is not None:
        wanted = set(table_ordinals)
        return {str(t.id) for t in tables if t.ordinal in wanted}
    return None
