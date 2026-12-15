"""Sync-flag writes of a run coalesce while one is in progress.

A 26-table pipeline that runs every 15 minutes asked for one write per table
as each finished; a write took ~8 s, so they queued faster than they landed
and the run's process lived ~3½ minutes past its last table only to write
them. A request made while a write is in progress now joins the one
queued behind it; that write reads the records when it starts, so it never
writes an older state than any request it took.
"""
from __future__ import annotations

import asyncio

import pytest

from orchestration.assets import seatunnel as st


@pytest.fixture(autouse=True)
def _fresh_chain(monkeypatch):
    monkeypatch.setattr(st, "_flag_chain", None)
    monkeypatch.setattr(st, "_flag_queued", None)


def _recorder(monkeypatch, gates: dict[int, asyncio.Event]):
    calls: list[tuple[list[str], object]] = []

    async def fake_sync_runs(run_ids, tables=None):
        calls.append((list(run_ids), None if tables is None else list(tables)))
        gate = gates.get(len(calls))
        if gate is not None:
            await gate.wait()
        return {}

    monkeypatch.setattr(st._sync_flag, "sync_runs", fake_sync_runs)
    return calls


async def _settle():
    for _ in range(5):
        await asyncio.sleep(0)


async def test_requests_during_a_write_join_one_queued_write(monkeypatch):
    first = asyncio.Event()
    calls = _recorder(monkeypatch, {1: first})

    st._flag_sync("r1", ["A"])
    await _settle()  # the first write is in progress
    for table in ("C", "B", "D", "B"):
        st._flag_sync("r1", [table])
    first.set()
    await st._flag_drain(5)

    assert calls == [(["r1"], ["A"]), (["r1"], ["B", "C", "D"])]


async def test_a_whole_run_request_widens_the_queued_write(monkeypatch):
    first = asyncio.Event()
    calls = _recorder(monkeypatch, {1: first})

    st._flag_sync("r1", ["A"])
    await _settle()
    st._flag_sync("r1", ["B"])
    st._flag_sync("r1")  # every table of the run
    st._flag_sync("r1", ["C"])
    first.set()
    await st._flag_drain(5)

    assert calls == [(["r1"], ["A"]), (["r1"], None)]


async def test_a_request_after_the_queued_write_started_queues_another(monkeypatch):
    first, second = asyncio.Event(), asyncio.Event()
    calls = _recorder(monkeypatch, {1: first, 2: second})

    st._flag_sync("r1", ["A"])
    await _settle()
    st._flag_sync("r1", ["B"])
    first.set()
    await _settle()  # the write for B has started and read the records
    st._flag_sync("r1", ["C"])
    second.set()
    await st._flag_drain(5)

    assert calls == [(["r1"], ["A"]), (["r1"], ["B"]), (["r1"], ["C"])]


async def test_a_failed_write_does_not_block_the_next(monkeypatch):
    calls: list[object] = []

    async def flaky(run_ids, tables=None):
        calls.append(list(tables or []))
        if len(calls) == 1:
            raise RuntimeError("store down")
        return {}

    monkeypatch.setattr(st._sync_flag, "sync_runs", flaky)
    st._flag_sync("r1", ["A"])
    st._flag_sync("r1", ["B"])  # joins the first: it has not started
    await _settle()
    st._flag_sync("r1", ["C"])
    await st._flag_drain(5)

    assert calls == [["A", "B"], ["C"]]


async def test_idle_requests_still_write_each_on_its_own(monkeypatch):
    calls = _recorder(monkeypatch, {})

    st._flag_sync("r1", ["A"])
    await st._flag_drain(5)
    st._flag_sync("r1", ["B"])
    await st._flag_drain(5)

    assert calls == [(["r1"], ["A"]), (["r1"], ["B"])]
