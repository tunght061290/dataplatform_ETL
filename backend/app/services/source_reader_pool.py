"""Source readers shared by the pipelines of one source connection.

Until 20/10/2026 a source connection ran one pipeline at a time: a second
pipeline on the same source was refused at launch and its schedule waited
(up to 90 minutes) for the first to end, however few readers either used.
Airflow pools, Dagster concurrency pools, AWS DMS and Fivetran all bound a
shared source by a budget of connections instead, and let independent loads
share it.

Each run now takes, when it is launched, the readers it will use from its
source's budget — the same budget one run was already held to: the
connection's pool size, the platform ceiling agreed with the DBAs
(``BATCH_SOURCE_MAX_READER_BUDGET``) and the account's SESSIONS_PER_USER less
one. The count is written on the run (``metadata.source_readers``), so a run
that ends gives its readers back by ending; nothing else has to be released.

* A run of one job, or of waves run one after another, takes the readers of
  its largest job.
* A run of independent table jobs takes what is free, at least its largest
  table's readers and at most half the budget, so two pipelines can always
  share a source; it then runs its tables within what it took.
* A run that cannot get its readers is refused as before
  (`SourceConnectionBusyException`) and its dispatch waits and asks again.

A run in flight without a recorded count (started before this) is counted as
holding the whole budget.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterable, Optional
from uuid import UUID

from sqlalchemy import text

from app.core.config import settings

IN_FLIGHT = ("pending", "queued", "running", "waiting_source", "canceling")


@dataclass(frozen=True)
class ReaderNeed:
    # The most readers one job of the run opens at once.
    floor: int
    # What the run would use if the source were free.
    desired: int


def source_reader_budget(source_conn: Any) -> int:
    """Readers all runs on this source connection may hold together."""
    from app.services.codegen import wave_planner
    from app.services.codegen.source_sessions import cached_session_limit

    return max(1, int(wave_planner.effective_session_budget(
        source_conn,
        settings.BATCH_SOURCE_MAX_READER_BUDGET,
        cached_session_limit(source_conn),
    )))


def run_reader_need(waves: Iterable[str], *, independent: bool) -> ReaderNeed:
    """Readers a run needs, from its rendered jobs (one per wave)."""
    from orchestration.assets import _source_session_gate as gate

    needs = [max(1, int(gate.wave_session_need(w) or 1)) for w in waves] or [1]
    if independent and len(needs) > 1:
        return ReaderNeed(floor=max(needs), desired=sum(needs))
    return ReaderNeed(floor=max(needs), desired=max(needs))


def allocate(*, budget: int, used: int, need: ReaderNeed, independent: bool) -> Optional[int]:
    """Readers this run gets now, or None when it has to wait.

    A run needing more than the whole budget still runs, alone.
    """
    budget = max(1, int(budget))
    free = budget - max(0, int(used))
    floor = min(need.floor, budget)
    if independent and need.desired > need.floor:
        share = max(floor, -(-budget // 2))
        take = min(need.desired, share, max(free, 0))
        if take >= floor:
            return take
        return floor if used <= 0 else None
    if floor <= free or used <= 0:
        return floor
    return None


async def source_reader_usage(
    session: Any, connection_id: UUID, *, budget: int, exclude_run_id: Optional[UUID] = None,
) -> tuple[int, list[str]]:
    """Readers held on this source by runs in flight, and who holds them."""
    rows = (await session.execute(text(
        """
        SELECT r.id, r.run_number, r.status, p.name, r.metadata->>'source_readers' AS readers
        FROM pipeline_runs r JOIN pipelines p ON p.id = r.pipeline_id
        WHERE p.source_connection_id = :connection_id
          AND r.status = ANY(:in_flight)
          AND COALESCE(r.metadata->>'source_claimed', 'true') <> 'false'
          AND (CAST(:exclude AS uuid) IS NULL OR r.id <> CAST(:exclude AS uuid))
        """
    ), {
        "connection_id": connection_id,
        "in_flight": list(IN_FLIGHT),
        "exclude": str(exclude_run_id) if exclude_run_id else None,
    })).mappings().all()
    used = 0
    holders: list[str] = []
    for row in rows:
        raw = row["readers"]
        held = int(raw) if raw is not None and str(raw).isdigit() else budget
        used += held
        holders.append(f"{row['name']} #{row['run_number']} ({held} luồng)")
    return used, holders
