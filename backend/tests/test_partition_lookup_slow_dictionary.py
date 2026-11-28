"""A LIST partition lookup that times out waits, a refused one still fails.

12-18/10/2026: BSS_DAILY_FULLLOAD_LARGE failed four nights at 01:30 with
"Không đọc được metadata LIST partition của BCSS.VIEW_DOANHTHU" — the
dictionary query had hit its call timeout (DPY-4024), the same lookup answers
minutes later, and nothing re-ran the day. No live source here.
"""
from __future__ import annotations

import asyncio

import pytest

from app.core.exceptions import ValidationException
from app.services.batch_drift_service import SourceDictionarySlow
from app.services.codegen import partition_values as pv
from tests.test_partition_values import _oracle_conn, _table


@pytest.fixture(autouse=True)
def _no_secrets(monkeypatch):
    monkeypatch.setattr(
        "app.services.codegen.numeric_profile.conn_params_from_connection", lambda _conn: {}
    )


def _failing_lookup(error: BaseException):
    def _lookup(*_args, **_kwargs):
        raise error

    return _lookup


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error",
    [
        RuntimeError(
            "DPY-4024: call timeout of 25000 ms exceeded\n"
            "DPI-1067: call timeout of 25000 ms exceeded with ORA-03156"
        ),
        RuntimeError("ORA-12170: TNS:Connect timeout occurred"),
    ],
)
async def test_a_timed_out_lookup_is_worth_waiting_for(monkeypatch, error):
    monkeypatch.setattr(pv, "_fetch_oracle_list_sync", _failing_lookup(error))

    with pytest.raises(SourceDictionarySlow) as caught:
        await pv.resolve_partition_values(_oracle_conn(), [_table(partition_values="oracle:list")])

    assert "không chuyển sang quét MIN/MAX" in caught.value.message
    assert "DPY-4024" in caught.value.detail["cause"] or "ORA-12170" in caught.value.detail["cause"]


@pytest.mark.asyncio
async def test_the_outer_timeout_is_also_worth_waiting_for(monkeypatch):
    async def timed_out(awaitable, *_args, **_kwargs):
        awaitable.close()
        raise asyncio.TimeoutError()

    monkeypatch.setattr(pv.asyncio, "wait_for", timed_out)

    with pytest.raises(SourceDictionarySlow):
        await pv.resolve_partition_values(_oracle_conn(), [_table(partition_values="oracle:list")])


@pytest.mark.asyncio
async def test_a_refused_login_is_not_retried_on_a_timer(monkeypatch):
    # Retrying a refused login on a timer can lock the shared account.
    monkeypatch.setattr(
        pv, "_fetch_oracle_list_sync",
        _failing_lookup(RuntimeError("ORA-01017: invalid username/password; logon denied")),
    )

    with pytest.raises(ValidationException) as caught:
        await pv.resolve_partition_values(_oracle_conn(), [_table(partition_values="oracle:list")])

    assert not isinstance(caught.value, SourceDictionarySlow)
