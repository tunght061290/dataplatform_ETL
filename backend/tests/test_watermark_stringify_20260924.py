"""The committed cursor of a NUMBER watermark is stored as the number it is.

24/09 live incremental run on BSS DHSX.DS_HOME (KYCUOC, yyyymm): the
column is an Oracle NUMBER with no scale, SingleStore holds it as DECIMAL,
and the cursor was saved as "202607.0000000000" — shown to the operator as
"KYCUOC > 202607.0000000000".
"""
from datetime import date, datetime
from decimal import Decimal

import pytest

from orchestration.assets._pipeline_run_db import _stringify_max_val


@pytest.mark.parametrize("raw, expected", [
    (Decimal("202607.0000000000"), "202607"),
    (Decimal("202607"), "202607"),
    (Decimal("12.5000"), "12.5"),
    (Decimal("0.0000"), "0"),
    (Decimal("-3.10"), "-3.1"),
    (Decimal("1E+3"), "1000"),
    (202607.0, "202607"),
    (12.25, "12.25"),
    (202607, "202607"),
    ("202607", "202607"),
    (date(2026, 7, 1), "2026-07-01"),
    (datetime(2026, 7, 1, 8, 30), "2026-07-01T08:30:00"),
])
def test_cursor_string(raw, expected):
    assert _stringify_max_val(raw) == expected
