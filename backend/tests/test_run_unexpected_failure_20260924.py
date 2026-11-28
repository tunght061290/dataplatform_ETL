"""An unexpected error inside a batch run must finalize the run at once.

2026-09-24: orchestration code that needed `batch_publish_intents` ran before
the migration creating it. The lookup raised outside every handler, Dagster
marked the step failed within a second, and `pipeline_runs` stayed `running`
with a heartbeat nobody renewed. The orphan sweeper closed each run 10–20
minutes later and the freshness reconciler started another that died the same
way — every scheduled load of the morning was lost that way.
"""
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

RUN_ID = "61ed5a2e-f24f-4a48-b050-1339b9b48856"


def _cfg(st):
    return st.IngestPipelineConfig(
        pipeline_id="26c9c18a-a1b9-4e08-b3ad-c15195ca9e41",
        pipeline_run_id=RUN_ID, seatunnel_config="unused", sync_mode="full_load",
    )


def _ctx(errors=None):
    return SimpleNamespace(log=SimpleNamespace(
        info=lambda *_: None, warning=lambda *_: None,
        error=lambda msg: (errors if errors is not None else []).append(msg),
    ))


def _stub_db(monkeypatch, st, open_status="running"):
    for name in ("mark_running", "merge_run_metadata", "mark_table_runs_started",
                 "ensure_sink_namespace", "mark_terminal", "mark_table_runs_terminal"):
        monkeypatch.setattr(st.db, name, AsyncMock())
    monkeypatch.setattr(st.db, "run_still_open", AsyncMock(return_value=open_status))


@pytest.mark.asyncio
async def test_the_incident_path_marks_the_run_failed(monkeypatch):
    """The exact failure of the morning: the open-intent lookup raises."""
    from orchestration.assets import _schema_rebuild as sr
    from orchestration.assets import seatunnel as st

    class Client:
        async def __aenter__(self): return self
        async def __aexit__(self, *a): pass
        async def list_running_jobs(self, **k): return []

    monkeypatch.setattr(st, "SeaTunnelClient", Client)
    monkeypatch.setattr(st.settings, "USE_ICEBERG_SINK", False)
    _stub_db(monkeypatch, st)
    missing = RuntimeError('relation "batch_publish_intents" does not exist')
    monkeypatch.setattr(sr, "heal_publish_intents", AsyncMock(side_effect=missing))
    monkeypatch.setattr(sr, "open_publish_intents_for_pipeline", AsyncMock(side_effect=missing))

    with pytest.raises(RuntimeError, match="batch_publish_intents"):
        await st._run_all_waves(_ctx(), _cfg(st))

    st.db.mark_terminal.assert_awaited_once()
    kwargs = st.db.mark_terminal.await_args.kwargs
    assert kwargs["status"] == "failed"
    assert "batch_publish_intents" in kwargs["error_message"]
    assert st.db.mark_table_runs_terminal.await_args.kwargs["status"] == "failed"


@pytest.mark.asyncio
async def test_a_run_already_finalized_is_left_alone(monkeypatch):
    """Expected failures finalize the run themselves, with better detail."""
    from orchestration.assets import seatunnel as st

    _stub_db(monkeypatch, st, open_status=None)
    monkeypatch.setattr(st, "_run_ingest", AsyncMock(side_effect=RuntimeError("job failed")))

    with pytest.raises(RuntimeError):
        await st._run_all_waves(_ctx(), _cfg(st))
    st.db.mark_terminal.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_cancel_in_flight_ends_as_canceled(monkeypatch):
    from orchestration.assets import seatunnel as st

    _stub_db(monkeypatch, st, open_status="canceling")
    monkeypatch.setattr(st, "_run_ingest", AsyncMock(side_effect=KeyError("x")))

    with pytest.raises(KeyError):
        await st._run_all_waves(_ctx(), _cfg(st))
    assert st.db.mark_terminal.await_args.kwargs["status"] == "canceled"


@pytest.mark.asyncio
async def test_a_duplicate_delivery_never_finalizes_the_owners_run(monkeypatch):
    from orchestration.assets import seatunnel as st

    _stub_db(monkeypatch, st)
    monkeypatch.setattr(
        st, "_run_ingest", AsyncMock(side_effect=st.BatchRunAlreadyActive("owned"))
    )

    with pytest.raises(st.BatchRunAlreadyActive):
        await st._run_all_waves(_ctx(), _cfg(st))
    st.db.run_still_open.assert_not_awaited()
    st.db.mark_terminal.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_failure_to_finalize_keeps_the_original_error(monkeypatch):
    from orchestration.assets import seatunnel as st

    _stub_db(monkeypatch, st)
    monkeypatch.setattr(st.db, "run_still_open", AsyncMock(side_effect=OSError("db down")))
    monkeypatch.setattr(st, "_run_ingest", AsyncMock(side_effect=ValueError("root cause")))
    errors: list = []

    with pytest.raises(ValueError, match="root cause"):
        await st._run_all_waves(_ctx(errors), _cfg(st))
    assert errors and "db down" in errors[0]
