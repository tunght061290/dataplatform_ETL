"""A slow Oracle dictionary delays a queued run instead of failing it.

12-18/10/2026: BSS_DAILY_FULLLOAD(_LARGE) on the lake lost six nightly runs to the schema guard's
ALL_OBJECTS query, the Postgres connection idling under it was reaped at 30 s,
and the error from closing that dead connection replaced the Oracle one.
Nothing reloaded the slot. No live source or database here.
"""
from __future__ import annotations

import sys
import types
import uuid
from types import SimpleNamespace

import pytest

from app.core.exceptions import ValidationException
from app.models.connection import Connection
from app.models.pipeline_table import PipelineTable
from app.services.batch_drift_service import BatchDriftService, SourceDictionarySlow
from orchestration.jobs import pipeline_trigger as trig


def _oracle_conn() -> Connection:
    return Connection(
        id=uuid.uuid4(),
        name="oracle-source",
        slug="oracle_source",
        sink_table_prefix="oracle_source",
        db_type="oracle",
        host="127.0.0.1",
        port=1521,
        database_name="ORCL",
        username="reader",
        encrypted_password=b"ciphertext",
        password_iv=b"iv",
    )


def _table() -> PipelineTable:
    return PipelineTable(
        id=uuid.uuid4(),
        pipeline_id=uuid.uuid4(),
        source_schema="TINHCUOC",
        source_table="DBTB_NV",
        sink_table="bss_tinhcuoc_dbtb_nv",
        field_mappings=[],
        ordinal=0,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error, slow",
    [
        ("DPY-4024: call timeout of 15000 ms exceeded\n"
         "DPI-1067: call timeout of 15000 ms exceeded with ORA-03156", True),
        ("ORA-12170: TNS:Connect timeout occurred", True),
        # Retrying a refused login on a timer can lock the shared account.
        ("ORA-01017: invalid username/password; logon denied", False),
    ],
)
async def test_only_a_timed_out_dictionary_is_worth_waiting_for(monkeypatch, error, slow):
    def _connect(**_kwargs):
        raise RuntimeError(error)

    monkeypatch.setitem(sys.modules, "oracledb", types.SimpleNamespace(connect=_connect))
    monkeypatch.setattr("app.core.oracle_client.ensure_thick_mode", lambda: None)
    monkeypatch.setattr("app.core.security.decrypt_password", lambda *_args: "secret")

    with pytest.raises(ValidationException) as caught:
        await BatchDriftService(None)._fetch_oracle_ddl_tokens(  # type: ignore[arg-type]
            _oracle_conn(), [_table()]
        )

    assert isinstance(caught.value, SourceDictionarySlow) is slow
    assert "Không xác nhận được schema Oracle" in caught.value.message


@pytest.fixture
def waits(monkeypatch):
    marks: list[tuple[int, int]] = []
    sleeps: list[int] = []

    async def _mark(run_id, attempt, message, max_attempts=0):  # noqa: ANN001
        marks.append((attempt, max_attempts))

    monkeypatch.setattr(trig, "_mark_waiting_for_source", _mark)
    monkeypatch.setattr(trig.time, "sleep", sleeps.append)
    return SimpleNamespace(marks=marks, sleeps=sleeps)


def _context():
    return SimpleNamespace(log=SimpleNamespace(warning=lambda *_a, **_k: None))


def _slow():
    return SourceDictionarySlow(
        "Không xác nhận được schema Oracle trong thời gian an toàn; "
        "Hãy thử lại khi DB nguồn bớt tải.",
        detail={"cause": "DPY-4024: call timeout of 15000 ms exceeded"},
    )


def test_a_slow_dictionary_is_asked_again_until_it_answers(waits):
    outcomes = [_slow(), _slow(), "run-id"]

    def dispatch():
        outcome = outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    assert trig._wait_out_slow_dictionary(_context(), "env-id", dispatch) == "run-id"
    # The queued run says why it waits, against its own budget, not the
    # source-busy one the UI would otherwise show as "1/45".
    assert waits.marks == [(1, trig._SLOW_DICTIONARY_MAX_ATTEMPTS), (2, trig._SLOW_DICTIONARY_MAX_ATTEMPTS)]
    assert waits.sleeps == [trig._SLOW_DICTIONARY_WAIT_SECONDS] * 2


def test_a_dictionary_that_never_answers_fails_with_the_oracle_reason(waits):
    calls = []

    def dispatch():
        calls.append(1)
        raise _slow()

    with pytest.raises(SourceDictionarySlow) as caught:
        trig._wait_out_slow_dictionary(_context(), "env-id", dispatch)

    assert len(calls) == trig._SLOW_DICTIONARY_MAX_ATTEMPTS
    assert len(waits.sleeps) == trig._SLOW_DICTIONARY_MAX_ATTEMPTS - 1
    assert f"Đã hỏi lại {trig._SLOW_DICTIONARY_MAX_ATTEMPTS} lần" in caught.value.message
    assert "DPY-4024" in caught.value.message


def test_other_refusals_are_not_waited_out(waits):
    def dispatch():
        raise ValidationException("Pipeline status='paused' — chỉ trigger được khi 'active'")

    with pytest.raises(ValidationException):
        trig._wait_out_slow_dictionary(_context(), "env-id", dispatch)
    assert waits.sleeps == []


@pytest.mark.asyncio
async def test_a_dead_connection_does_not_replace_the_error_that_explains_the_failure():
    class _Session:
        async def close(self):
            raise ConnectionError("cannot call Transaction.rollback(): the underlying connection is closed")

    with pytest.raises(SourceDictionarySlow):
        async with trig._session_keeping_error(_Session):
            raise _slow()
