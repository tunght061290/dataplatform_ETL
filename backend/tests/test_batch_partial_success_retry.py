"""One-shot auto retry after partial_success stays bounded and idempotent."""
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest

from app.core.exceptions import ValidationException
from app.services.pipeline_run_service import SourceConnectionBusyException
from orchestration.sensors import batch_partial_success_retry as auto_retry


@pytest.fixture(autouse=True)
def _claims_always_granted(request, monkeypatch):
    """The decision tests below are about what happens after the claim; the
    claim itself is tested against the database at the end of this file."""
    if "real_claim" in request.keywords:
        return
    from unittest.mock import AsyncMock

    monkeypatch.setattr(auto_retry, "_claim", AsyncMock(return_value=True))
    monkeypatch.setattr(auto_retry, "_release_claim", AsyncMock())
    owed = [SimpleNamespace(id=uuid4(), ordinal=o, source_table=f"T{o}") for o in (2, 3, 5)]
    monkeypatch.setattr(
        auto_retry, "_owed_tables",
        AsyncMock(return_value=(SimpleNamespace(), SimpleNamespace(), owed)),
    )
    monkeypatch.setattr(auto_retry, "retry_windows", lambda *_a: [])


def _candidate(**overrides):
    base = {
        "run_id": str(uuid4()),
        "pipeline_id": str(uuid4()),
        "run_number": 42,
        "triggered_by_user": str(uuid4()),
        "failed_ordinals": [2, 3, 5],
        "failed_tables": ["A", "B", "C"],
    }
    base.update(overrides)
    return base


@pytest.mark.asyncio
async def test_transient_refusal_does_not_stamp_so_next_tick_can_retry(
    monkeypatch,
):
    """Source-busy must not stamp: another tick will try once the run frees."""

    async def _enqueue(_candidate):
        raise ValidationException(
            "Pipeline đang có run #10 ở trạng thái 'running' — "
            "hãy chờ run kết thúc hoặc dừng run trước."
        )

    stamps: list[dict] = []

    async def _stamp(run_id, *, child_run_id, status, detail=None):
        stamps.append(
            {
                "run_id": run_id,
                "child_run_id": child_run_id,
                "status": status,
                "detail": detail,
            }
        )

    monkeypatch.setattr(auto_retry, "_enqueue_retry", _enqueue)
    monkeypatch.setattr(auto_retry, "_stamp_attempt", _stamp)

    result = await auto_retry._process_candidate(_candidate())

    assert result["outcome"] == "deferred"
    assert stamps == [], "transient refusal must not stamp attempted_at"


@pytest.mark.asyncio
async def test_persistent_refusal_stamps_so_next_tick_skips(monkeypatch):
    """A permanent business-rule refusal is stamped so we do not loop."""

    async def _enqueue(_candidate):
        raise ValidationException("Pipeline status='inactive' — chỉ trigger được khi 'active'")

    stamps: list[dict] = []

    async def _stamp(run_id, *, child_run_id, status, detail=None):
        stamps.append(
            {"run_id": run_id, "child_run_id": child_run_id, "status": status}
        )

    monkeypatch.setattr(auto_retry, "_enqueue_retry", _enqueue)
    monkeypatch.setattr(auto_retry, "_stamp_attempt", _stamp)

    candidate = _candidate()
    result = await auto_retry._process_candidate(candidate)

    assert result["outcome"] == "skipped"
    assert len(stamps) == 1
    assert stamps[0]["status"] == "skipped"
    assert stamps[0]["child_run_id"] is None


@pytest.mark.asyncio
async def test_launch_stamps_with_child_id(monkeypatch):
    """A successful enqueue stamps the child run id so the parent is done."""

    async def _enqueue(candidate):
        return {
            "child_run_id": str(uuid4()),
            "child_run_number": candidate["run_number"] + 1,
            "ordinals": candidate["failed_ordinals"],
        }

    stamps: list[dict] = []

    async def _stamp(run_id, *, child_run_id, status, detail=None):
        stamps.append(
            {"run_id": run_id, "child_run_id": child_run_id, "status": status}
        )

    monkeypatch.setattr(auto_retry, "_enqueue_retry", _enqueue)
    monkeypatch.setattr(auto_retry, "_stamp_attempt", _stamp)

    candidate = _candidate()
    result = await auto_retry._process_candidate(candidate)

    assert result["outcome"] == "launched"
    assert len(stamps) == 1
    assert stamps[0]["status"] == "launched"
    assert stamps[0]["child_run_id"] == result["child_run_id"]


@pytest.mark.asyncio
async def test_unexpected_error_stamps_error_so_we_do_not_loop(monkeypatch):
    """A hard crash also stamps: operator inspects and reruns by hand."""

    async def _enqueue(_candidate):
        raise RuntimeError("Dagster connection reset")

    stamps: list[dict] = []

    async def _stamp(run_id, *, child_run_id, status, detail=None):
        stamps.append({"status": status, "detail": detail})

    monkeypatch.setattr(auto_retry, "_enqueue_retry", _enqueue)
    monkeypatch.setattr(auto_retry, "_stamp_attempt", _stamp)

    result = await auto_retry._process_candidate(_candidate())

    assert result["outcome"] == "error"
    assert stamps == [{"status": "error", "detail": "Dagster connection reset"}]


def test_transient_marker_detection():
    """Every marker we know about is Vietnamese; keep the classifier honest."""
    assert auto_retry._is_transient_refusal(
        "Pipeline đang có run #7 ở trạng thái 'running'"
    )
    assert auto_retry._is_transient_refusal("Source connection busy")
    # Wording emitted by _source_busy_exception — same shape the sensor sees
    # in production when a sibling pipeline holds the source connection.
    assert auto_retry._is_transient_refusal(
        "DB nguồn đang được pipeline 'BSS_QLSC_VIEWS_FULLLOAD_DAILY' "
        "dùng ở run #33 (running). Hệ thống tuần tự hóa các pipeline cùng "
        "connection để không vượt ngân sách JDBC session/I/O đã thống nhất "
        "với DBA."
    )
    assert not auto_retry._is_transient_refusal(
        "Pipeline status='inactive' — chỉ trigger được khi 'active'"
    )
    assert not auto_retry._is_transient_refusal("")


@pytest.mark.asyncio
async def test_source_busy_exception_defers_via_type(monkeypatch):
    """The typed subclass must defer even if the message wording drifts —
    string markers alone cannot be trusted once the human-facing text is
    reworded (this is exactly how run 20 of BSS_QLSC_V_CEM_BRCD_NET_DAILY
    got stamped `skipped` and stayed failed for a full cron cycle)."""

    async def _enqueue(_candidate):
        # Message on purpose does NOT contain any legacy _TRANSIENT_MARKERS,
        # to prove the isinstance branch is what saves us.
        raise SourceConnectionBusyException(
            "wording drift that no substring in _TRANSIENT_MARKERS catches"
        )

    stamps: list[dict] = []

    async def _stamp(run_id, *, child_run_id, status, detail=None):
        stamps.append({"run_id": run_id, "status": status})

    monkeypatch.setattr(auto_retry, "_enqueue_retry", _enqueue)
    monkeypatch.setattr(auto_retry, "_stamp_attempt", _stamp)

    result = await auto_retry._process_candidate(_candidate())

    assert result["outcome"] == "deferred"
    assert stamps == [], "typed source-busy must not stamp attempted_at"


def test_transient_failure_detection_socket_timeout():
    """A socket read timeout is what an Oracle heavy view hits at the 30-min
    JDBC ceiling. Re-run it once; the daily cron is 24 h away otherwise."""
    assert auto_retry._is_transient_failure("Socket read timed out")
    assert auto_retry._is_transient_failure(
        "Socket read timed out\n→ Kết nối JDBC hết thời gian chờ ..."
    )
    assert auto_retry._is_transient_failure("java.io.IOException: broken pipe")
    assert auto_retry._is_transient_failure("Connection reset by peer")
    assert auto_retry._is_transient_failure("Read timed out")


def test_transient_failure_detection_rejects_logic_errors():
    """A reconciliation mismatch or promotion refusal is NOT transient — do not
    mask a real defect by silently rerunning."""
    assert not auto_retry._is_transient_failure(
        "Đối soát TTS_QLSCDV_XL_XULY_v2 không đạt: SeaTunnel không gán được ..."
    )
    assert not auto_retry._is_transient_failure(
        "TTS_QLSCDV_XL_XULY: Không thể chuyển sang bảng mới"
    )
    assert not auto_retry._is_transient_failure(
        "Orphaned by sweeper (status=queued, stuck in-flight >30 min ...)"
    )
    assert not auto_retry._is_transient_failure(None)
    assert not auto_retry._is_transient_failure("")


def test_ora_02391_counts_as_transient_but_sql_defects_do_not():
    """Being over the session ceiling is contention; a bad table name is not.

    The pipeline that prompted this died on ORA-02391 night after night — the
    account was momentarily at its concurrent-session limit, which clears on
    its own. Its ORA neighbours must stay excluded: retrying a missing table
    or bad credentials only delays the fix.
    """
    assert auto_retry._is_transient_failure(
        "ORA-02391: exceeded simultaneous SESSIONS_PER_USER limit"
    )
    assert auto_retry._is_transient_failure("Socket read timed out")

    assert not auto_retry._is_transient_failure(
        "ORA-00942: table or view does not exist"
    )
    assert not auto_retry._is_transient_failure(
        "ORA-01017: invalid username/password"
    )
    assert not auto_retry._is_transient_failure(
        "Đối soát BSS_X_v2 không đạt: nguồn đọc=10, thực tế đích=9"
    )


@pytest.mark.asyncio
async def test_each_retry_carries_the_next_attempt_number(monkeypatch):
    """The chain has to count itself, or it cannot know when to stop.

    A single retry is not enough for a nightly load whose failures are
    contention: attempt two often lands. The number recorded here is what the
    candidate query reads back, so it is the only thing bounding the chain.
    """
    recorded: list[tuple[str, int]] = []

    async def _record(child_run_id, attempt):
        recorded.append((child_run_id, attempt))

    child = SimpleNamespace(id=uuid4(), run_number=99)

    class _Svc:
        def __init__(self, **_kw):
            pass

        async def enqueue(self, *_a, **kw):
            self.reason = kw.get("reason")
            return child

        async def aclose(self):
            pass

    monkeypatch.setattr(auto_retry, "_record_child_attempt", _record)
    monkeypatch.setattr(auto_retry, "PipelineRunService", _Svc)

    result = await auto_retry._enqueue_retry(
        _candidate(parent_status="failed", attempt=2)
    )

    assert result["attempt"] == 3
    assert recorded == [(str(child.id), 3)]


@pytest.mark.asyncio
async def test_a_first_failure_starts_the_chain_at_one(monkeypatch):
    """A run that has never been retried carries no attempt number yet."""
    recorded: list[tuple[str, int]] = []

    async def _record(child_run_id, attempt):
        recorded.append((child_run_id, attempt))

    child = SimpleNamespace(id=uuid4(), run_number=7)

    class _Svc:
        def __init__(self, **_kw):
            pass

        async def enqueue(self, *_a, **_kw):
            return child

        async def aclose(self):
            pass

    monkeypatch.setattr(auto_retry, "_record_child_attempt", _record)
    monkeypatch.setattr(auto_retry, "PipelineRunService", _Svc)

    result = await auto_retry._enqueue_retry(_candidate())

    assert result["attempt"] == 1
    assert recorded == [(str(child.id), 1)]


@pytest.mark.asyncio
async def test_a_retry_reloads_the_slices_its_parent_was_loading(monkeypatch):
    """A dynamic slice resolves from the day a run is prepared: left alone, a
    retry the next morning loads that day's slice and the failed one never
    comes back. The parent's recorded windows go with the retry."""
    from unittest.mock import AsyncMock

    windows = [{"table_id": str(uuid4()), "backfill_from": "20260927", "backfill_to": "20260927"}]
    monkeypatch.setattr(auto_retry, "retry_windows", lambda *_a: windows)
    monkeypatch.setattr(auto_retry, "_record_child_attempt", AsyncMock())
    seen: dict = {}

    class _Svc:
        def __init__(self, **_kw):
            pass

        async def enqueue(self, *_a, **kw):
            seen.update(kw)
            return SimpleNamespace(id=uuid4(), run_number=8)

        async def aclose(self):
            pass

    monkeypatch.setattr(auto_retry, "PipelineRunService", _Svc)

    await auto_retry._enqueue_retry(_candidate())

    assert seen["backfill_tables"] == windows
    assert seen["table_ordinals"] == [2, 3, 5]
    # The subset travels as stable ids; ordinals are only for display.
    assert len(seen["retry_table_ids"]) == 3


@pytest.mark.asyncio
async def test_a_parent_whose_tables_were_all_reloaded_since_is_closed_as_healed(monkeypatch):
    """A failure a later run has already fixed must not be retried, and the
    parent must not come back on every tick either."""
    from unittest.mock import AsyncMock

    from app.services.batch_retry_scope import RetryAlreadyHealed

    monkeypatch.setattr(
        auto_retry, "_owed_tables",
        AsyncMock(side_effect=RetryAlreadyHealed("đã được nạp ở run #12")),
    )
    stamps: list[dict] = []

    async def _stamp(run_id, *, child_run_id, status, detail=None):
        stamps.append({"status": status, "child": child_run_id, "detail": detail})

    monkeypatch.setattr(auto_retry, "_stamp_attempt", _stamp)
    result = await auto_retry._process_candidate(_candidate())

    assert result["outcome"] == "healed"
    assert stamps == [{"status": "healed", "child": None, "detail": "đã được nạp ở run #12"}]


@pytest.mark.asyncio
async def test_a_table_that_can_no_longer_be_retried_is_left_to_an_operator(monkeypatch):
    from unittest.mock import AsyncMock

    from app.core.exceptions import ConflictException

    monkeypatch.setattr(
        auto_retry, "_owed_tables",
        AsyncMock(side_effect=ConflictException("Bảng A đã bị xóa")),
    )
    stamps: list[str] = []

    async def _stamp(run_id, *, child_run_id, status, detail=None):
        stamps.append(status)

    monkeypatch.setattr(auto_retry, "_stamp_attempt", _stamp)
    result = await auto_retry._process_candidate(_candidate())

    assert result["outcome"] == "skipped"
    assert stamps == ["skipped"]


def test_candidate_query_collects_stable_table_ids():
    """A table's ordinal at the parent's time may name another table today."""
    import inspect

    sql = inspect.getsource(auto_retry._fetch_candidates)

    assert "tr.pipeline_table_id::text" in sql
    assert "failed_table_ids" in sql


def test_a_killed_session_is_retried_but_a_bad_query_is_not():
    """ORA-00028 means something outside killed us, not that the read is wrong.

    The nightly BSS load died on it at the 45-minute mark — a resource
    manager or a DBA ending long-running work — and no retry fired, so the
    serving table stayed a day behind. The driver reports it through
    SeaTunnel as the bare error code rather than the ORA- spelling, which is
    why the literal the sensor sees is matched too.
    """
    assert auto_retry._is_transient_failure(
        "ORA-00028: your session has been killed"
    )
    assert auto_retry._is_transient_failure(
        'Error : 28, Position : 908, Sql = SELECT CAST(src."PHANVUNG_ID" ...'
    )

    # A different error that merely contains the digits must not slip through.
    assert not auto_retry._is_transient_failure(
        "ORA-00942: table or view does not exist (error 28 tables scanned)"
    )



@pytest.mark.real_claim
@pytest.mark.asyncio
async def test_a_parent_can_be_claimed_once_and_released_by_a_deferral(db_session, admin_user):
    """Claim before enqueue: a crash after the child exists can no longer
    leave the parent eligible for a second retry."""
    from app.models.connection import Connection
    from app.models.pipeline import Pipeline
    from app.models.pipeline_run import PipelineRun

    conn = Connection(name='retry-claim', slug='retry-claim', db_type='postgresql', host='h', port=5432, database_name='d', username='u', roles=['source'])
    db_session.add(conn)
    await db_session.flush()
    pipe = Pipeline(name='retry-claim', source_connection_id=conn.id, source_table='A', sink_table='A', status='active', created_by=admin_user.id)
    db_session.add(pipe)
    await db_session.flush()
    run = PipelineRun(pipeline_id=pipe.id, run_number=1, status='partial_success', triggered_by='manual', run_metadata={})
    db_session.add(run)
    await db_session.commit()

    assert await auto_retry._claim(str(run.id)) is True
    assert await auto_retry._claim(str(run.id)) is False
    await auto_retry._release_claim(str(run.id))
    assert await auto_retry._claim(str(run.id)) is True
