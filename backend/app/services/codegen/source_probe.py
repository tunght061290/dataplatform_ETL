"""One deadline and a cancellation owner for optional Oracle source probes."""
from __future__ import annotations

import asyncio
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Callable

_PENDING: dict[tuple, asyncio.Task] = {}


@dataclass
class ProbeRequest:
    deadline: float
    stopped: threading.Event = field(default_factory=threading.Event)
    db: Any = None

    def checkpoint(self) -> None:
        remaining = self.deadline - time.monotonic()
        if self.stopped.is_set() or remaining <= 0:
            raise TimeoutError("Source metadata probe deadline exceeded")
        if self.db is not None:
            self.db.call_timeout = max(1, int(remaining * 1000))

    def cancel(self) -> None:
        self.stopped.set()
        if self.db is not None:
            self.db.cancel()  # the worker alone owns cursor/connection close


class DeadlineCursor:
    def __init__(self, cursor, request: ProbeRequest):
        self.cursor, self.request = cursor, request

    def __getattr__(self, name):
        value = getattr(self.cursor, name)
        if name not in {"execute", "fetchone", "fetchmany", "fetchall"}:
            return value

        def bounded(*args, **kwargs):
            self.request.checkpoint()
            return value(*args, **kwargs)
        return bounded


def _consume(task):
    if not task.cancelled():
        task.exception()


async def run_oracle_probe(params: dict, worker: Callable, *args, timeout: float):
    # One probe per source per process. A timed-out thread retains its slot
    # until its finally block closes the connection; repeated UI clicks cannot
    # accumulate abandoned Oracle sessions.
    identity = tuple(str(params.get(k) or "") for k in ("host", "port", "database", "service_name", "service", "sid", "user"))
    deadline = time.monotonic() + timeout
    # Wait for the slot inside the same deadline: two tables opened together
    # in the wizard used to fail the second one outright.
    while (previous := _PENDING.get(identity)) is not None and not previous.done():
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Source metadata probe deadline exceeded")
        await asyncio.wait({previous}, timeout=remaining)
    request = ProbeRequest(deadline)
    task = asyncio.create_task(asyncio.to_thread(worker, params, *args, request=request))
    _PENDING[identity] = task

    def released(done):
        if _PENDING.get(identity) is done:
            _PENDING.pop(identity, None)
        _consume(done)
    task.add_done_callback(released)
    try:
        return await asyncio.wait_for(asyncio.shield(task), max(0.0, deadline - time.monotonic()))
    except (TimeoutError, asyncio.CancelledError):
        request.stopped.set()
        cancel = asyncio.create_task(asyncio.to_thread(request.cancel))
        cancel.add_done_callback(_consume)
        try:
            await asyncio.wait_for(asyncio.shield(task), 2)
        except (Exception, asyncio.CancelledError):
            pass
        raise
