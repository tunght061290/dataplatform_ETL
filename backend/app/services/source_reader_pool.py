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

Runs turned away for readers take their turns in the order they were queued
(14/12/2026). Each waiter asks again every two minutes, and until then the
one that happened to ask first after the source freed up got it: that
morning DAILY_LARGE, queued at 08:49, took the source at 08:51
from DAILY_WIDE, waiting since 08:45, which then waited 35
minutes more; on 12/12 WIDE gave up after 90 minutes of losing that race. A
run now leaves the readers to every earlier waiter that could start with
them (`turns_ahead`), and still starts beside them when there is room for
both. A smaller run may use readers an earlier waiter cannot use yet, unless
that waiter has waited half an hour: then nobody behind it starts, so the
readers come free for it. A waiter counts only while it keeps asking
(`WAITER_FRESH_SECONDS`), so one whose dispatch died holds nobody back.
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any, Iterable, Optional
from uuid import UUID

from sqlalchemy import text

from app.core.config import settings

IN_FLIGHT = ("pending", "queued", "running", "waiting_source", "canceling")

# A waiter asks again every two minutes (`pipeline_trigger`), after planning
# that can itself take a minute or two on a slow dictionary. One that has not
# asked for ten minutes is no longer waiting: its dispatch died, or is itself
# queued behind other dispatches.
WAITER_FRESH_SECONDS = 600
# After half an hour of waiting, nobody behind a waiter starts until it has
# its readers, even where they would fit beside the runs in flight.
WAITER_STRICT_AFTER_SECONDS = 1800

# Waits recorded before the need was kept on the run say it in their reason.
_REASON_NEED_RE = re.compile(r"cần (\d+)")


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


@dataclass(frozen=True)
class Waiter:
    """A run on the source that was turned away for readers and asks again."""

    label: str
    # The readers it needs to start (its largest job).
    need: int
    # Readers it holds now: one while it plans an attempt, none in between.
    holding: int
    waited_seconds: float


@dataclass(frozen=True)
class Turns:
    # Readers the earlier waiters that can start now will take first.
    reserved: int
    # Those waiters, oldest first.
    first: tuple[Waiter, ...]
    # An earlier waiter that cannot start yet and has waited too long for
    # anyone behind it to start.
    blocker: Optional[Waiter]


def turns_ahead(*, budget: int, used: int, waiters: Iterable[Waiter]) -> Turns:
    """What the waiters queued before a run claim ahead of it, oldest first.

    ``used`` counts every run in flight but the one asking, including what
    the waiters hold while they plan.
    """
    budget = max(1, int(budget))
    used = max(0, int(used))
    reserved = 0
    first: list[Waiter] = []
    for waiter in waiters:
        need = min(max(1, int(waiter.need)), budget)
        others = used - waiter.holding + reserved
        if need <= budget - others:
            reserved += need - waiter.holding
            first.append(waiter)
        elif waiter.waited_seconds >= WAITER_STRICT_AFTER_SECONDS:
            return Turns(reserved=reserved, first=tuple(first), blocker=waiter)
    return Turns(reserved=reserved, first=tuple(first), blocker=None)


def waiter_need(awaiting: Any) -> Optional[int]:
    """The readers a waiting run asked for, when its wait was for readers."""
    if not isinstance(awaiting, dict):
        return None
    need = awaiting.get("need")
    if isinstance(need, int) and not isinstance(need, bool) and need > 0:
        return need
    if "need" in awaiting:
        # Recorded by this version: a wait for something other than readers.
        return None
    match = _REASON_NEED_RE.search(str(awaiting.get("reason") or ""))
    return int(match.group(1)) if match else None


async def waiters_ahead(
    session: Any, connection_id: UUID, *, budget: int, run_id: Optional[UUID] = None,
) -> list[Waiter]:
    """Runs on this source waiting for readers that were queued before ``run_id``.

    Without ``run_id`` (a run created at its launch) every waiter is ahead.
    """
    rows = (await session.execute(text(
        """
        SELECT r.run_number, p.name,
               r.metadata->'awaiting_source' AS awaiting,
               COALESCE(r.metadata->>'source_claimed', 'true') <> 'false' AS claimed,
               r.metadata->>'source_readers' AS readers,
               EXTRACT(EPOCH FROM NOW() - COALESCE(
                   CAST(r.metadata->'awaiting_source'->>'since' AS timestamptz),
                   r.created_at)) AS waited
        FROM pipeline_runs r JOIN pipelines p ON p.id = r.pipeline_id
        WHERE p.source_connection_id = :connection_id
          AND r.status = 'queued'
          AND jsonb_typeof(r.metadata->'awaiting_source') = 'object'
          AND r.heartbeat_at > NOW() - make_interval(secs => :fresh)
          AND (CAST(:me AS uuid) IS NULL OR EXISTS (
              SELECT 1 FROM pipeline_runs m
              WHERE m.id = CAST(:me AS uuid)
                AND (r.created_at, r.id) < (m.created_at, m.id)))
        ORDER BY r.created_at, r.id
        """
    ), {
        "connection_id": connection_id,
        "fresh": WAITER_FRESH_SECONDS,
        "me": str(run_id) if run_id else None,
    })).mappings().all()
    waiters: list[Waiter] = []
    for row in rows:
        need = waiter_need(row["awaiting"])
        if need is None:
            continue
        raw = row["readers"]
        holding = 0
        if row["claimed"]:
            holding = int(raw) if raw is not None and str(raw).isdigit() else budget
        waiters.append(Waiter(
            label=f"{row['name']} #{row['run_number']}",
            need=need,
            holding=holding,
            waited_seconds=float(row["waited"] or 0),
        ))
    return waiters
