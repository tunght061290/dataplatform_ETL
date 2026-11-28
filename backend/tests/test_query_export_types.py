"""Regression: query export must serialize non-JSON-native types without crashing.

Guards the bug class "Object of type X is not JSON serializable" — a DECIMAL /
datetime / UUID column would otherwise raise TypeError mid-export. Pure unit
tests (no event loop / db_session) so they never hit the cross-file flake.
"""
from __future__ import annotations

import json
from datetime import date, datetime
from decimal import Decimal
from uuid import UUID

from app.services import query_export

_COLS = ["id", "amount", "ts", "day", "raw"]
_ROW = [
    UUID("00000000-0000-0000-0000-000000000001"),
    Decimal("12345.6789"),
    datetime(2026, 5, 30, 21, 16, 54),
    date(2026, 5, 30),
    b"\x00\xff",
]


def test_to_json_handles_decimal_datetime_uuid_bytes():
    out = query_export.to_json(_COLS, [_ROW])
    parsed = json.loads(out.decode("utf-8"))[0]
    assert parsed["id"] == "00000000-0000-0000-0000-000000000001"
    assert parsed["amount"] == "12345.6789"  # exact precision preserved
    assert parsed["ts"] == "2026-05-30T21:16:54"
    assert parsed["day"] == "2026-05-30"
    assert parsed["raw"] == "00ff"


def test_to_csv_handles_decimal_datetime_uuid_bytes():
    out = query_export.to_csv(_COLS, [_ROW]).decode("utf-8")
    assert "12345.6789" in out
    assert "2026-05-30T21:16:54" in out
    assert "00000000-0000-0000-0000-000000000001" in out


def test_to_json_default_str_backstop_for_unforeseen_type():
    class Weird:
        def __str__(self) -> str:
            return "weird-value"

    # _to_jsonable doesn't know Weird; default=str backstop must catch it.
    out = query_export.to_json(["c"], [[Weird()]])
    assert json.loads(out.decode("utf-8"))[0]["c"] == "weird-value"
