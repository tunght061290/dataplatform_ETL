"""A copy's fingerprint is read a group of columns at a time.

20/10/2026: moving BSS_TINHCUOC_DBTB (210 columns) to standard types sent
630 aggregates per part in one statement. The connection itself was lost to
idleness during the 40-minute copy of a part (`_sr_long` now reconnects).
"""
from __future__ import annotations

import pytest

from orchestration.assets import _numeric_heal as heal


@pytest.mark.asyncio
async def test_the_groups_add_up_to_the_one_statement_row(monkeypatch):
    from pyiceberg.types import DecimalType, StringType

    columns = [(f"C{i}", DecimalType(38, 0) if i % 2 else StringType()) for i in range(110)]
    statements: list[str] = []

    async def fake_long(conn, sql, params, *, heartbeat, stopped):
        statements.append(sql)
        names = [c for c, _ in columns if f"COUNT(`{c}`)" in sql]
        # COUNT(*), then per column its non-NULL count and its sum.
        return [(7, *[v for n in names for v in (int(n[1:]), int(n[1:]) * 10)])]

    monkeypatch.setattr(heal, "_sr_long", fake_long)
    row = await heal._fingerprint(None, "t", columns, "1=1", (), heartbeat=None, stopped=None)

    assert len(statements) == 3  # 48 + 48 + 14 columns
    assert all(s.count("COUNT(`") <= heal._FINGERPRINT_COLUMNS for s in statements)
    assert row[0] == 7
    assert row[1:] == tuple(v for i in range(110) for v in (i, i * 10))


@pytest.mark.asyncio
async def test_a_long_statement_reconnects_a_connection_left_idle(monkeypatch):
    """The copy of one part left the connection idle 40+ minutes; the next
    statement found it closed (20/10/2026)."""
    pings: list = []
    sent: list = []

    class _Conn:
        async def ping(self, reconnect=False):
            pings.append(reconnect)

    async def rows(conn, sql, params=()):
        sent.append(sql)
        return [(42,)] if sql == "SELECT CONNECTION_ID()" else [(1,)]

    async def never():
        return None

    monkeypatch.setattr(heal, "_sr_rows", rows)
    assert await heal._sr_long(_Conn(), "SELECT 1", (), heartbeat=never, stopped=never) == [(1,)]
    assert pings == [True] and sent[0] == "SELECT CONNECTION_ID()"
