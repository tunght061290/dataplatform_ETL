"""A run's heartbeat through steps that report no progress of their own.

The orphan sweeper fails a running run whose heartbeat is older than ten
minutes. The read loops beat while they poll SeaTunnel, but a publish — a
COUNT of the candidate, ANALYZE, the renames, a range swap, an Iceberg verify —
is one long call with nothing beating, and on 13/10 publishes of up to 30
minutes were measured. A live worker could be reaped mid-publish and its
source released while it still wrote. Inside `keep_alive` the run beats on its
own; the cap keeps a step that hangs for good from holding the run forever.
"""
from __future__ import annotations

import asyncio
import contextlib
from typing import AsyncIterator

import structlog

from orchestration.assets import _pipeline_run_db as db

logger = structlog.get_logger(__name__)

BEAT_SECONDS = 60
# Far above the longest publish seen (30 min SS, ~67 min lake incl. verify);
# past it the step is stuck rather than slow, and the sweeper may reap it.
MAX_SECONDS = 3 * 3600


@contextlib.asynccontextmanager
async def keep_alive(
    run_id: str, *, max_seconds: float = MAX_SECONDS, beat_seconds: float = BEAT_SECONDS,
) -> AsyncIterator[None]:
    async def beat() -> None:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + max_seconds
        while True:
            await db.update_heartbeat(run_id)
            left = deadline - loop.time()
            if left <= 0:
                logger.warning("run_keep_alive_expired", run_id=run_id, max_seconds=max_seconds)
                return
            await asyncio.sleep(min(beat_seconds, left))

    task = asyncio.create_task(beat())
    try:
        yield
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await task


class RunNoLongerOwned(BaseException):
    """The run was finalized by someone else (the sweeper, a cancel); its worker
    must stop before publishing anything.

    A BaseException so the publish steps' `except Exception` handlers, which
    exist to keep one table's failure from ending the run, cannot swallow it
    and go on to overwrite the run's status as if it were still theirs.
    """


_CLOSED = ("success", "partial_success", "failed", "canceled")


async def assert_owned(run_id: str) -> None:
    """Raise `RunNoLongerOwned` when the run has already been finalized.

    An unknown run (no row) or an unreadable state is not "closed": the
    check exists to stop a reaped worker, never to block a live one.
    """
    import asyncpg

    try:
        conn = await asyncpg.connect(db.asyncpg_dsn())
        try:
            status = await conn.fetchval(
                "SELECT status FROM pipeline_runs WHERE id = $1::uuid", run_id,
            )
        finally:
            await conn.close()
    except Exception as exc:  # noqa: BLE001
        logger.warning("run_state_check_failed", run_id=run_id, error=str(exc)[:200])
        return
    if status in _CLOSED:
        raise RunNoLongerOwned(
            f"Run đã kết thúc ({status}) trước bước publish; bảng đang phục vụ giữ nguyên."
        )
