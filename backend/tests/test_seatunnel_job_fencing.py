"""A SeaTunnel job must not outlive its run and write into the next one.

The failure this guards against, observed live on 2026-09-11:

* run #17 died mid-flight; the sweeper marked it failed but had no job id to
  kill, because the id was only written when a run reached terminal.
* Its SeaTunnel job kept running for another 20 minutes.
* run #18 truncated the same target and loaded 4,333 rows.
* The survivor wrote 430 more into that target. The target held 4,763, the
  transport had counted 4,333, reconciliation refused to promote, and the
  pipeline failed for the fourth day running.
"""
from types import SimpleNamespace

import pytest

from orchestration.assets.seatunnel import _fence_stale_pipeline_jobs


class _Client:
    def __init__(self, running, fail_stop=()):
        self.running = running
        self.fail_stop = set(fail_stop)
        self.stopped = []

    async def list_running_jobs(self, *, strict=False):
        return self.running

    async def stop_job_confirmed(self, job_id):
        if job_id in self.fail_stop:
            raise RuntimeError("stop refused")
        self.stopped.append(job_id)


def _ctx():
    logs = []
    return SimpleNamespace(log=SimpleNamespace(warning=logs.append), _logs=logs)


def _cfg():
    return SimpleNamespace(
        pipeline_id="26c9c18a-a1b9-4e08-b3ad-c15195ca9e41",
        pipeline_run_id="61ed5a2e-f24f-4a48-b050-1339b9b48856",
    )


@pytest.mark.asyncio
async def test_stops_older_job_of_same_pipeline():
    """The exact shape of the live incident: a previous run's job still up."""
    client = _Client([
        {"jobId": "1150614726418563073", "jobName": "dp_pipeline_26c9c18a_2203ceab"},
    ])
    await _fence_stale_pipeline_jobs(
        _ctx(), client, _cfg(), "dp_pipeline_26c9c18a_61ed5a2e"
    )
    assert client.stopped == ["1150614726418563073"]


@pytest.mark.asyncio
async def test_never_stops_this_runs_own_job():
    """Fencing runs just before submit, but a wave retry could see our own."""
    client = _Client([
        {"jobId": "999", "jobName": "dp_pipeline_26c9c18a_61ed5a2e"},
    ])
    with pytest.raises(RuntimeError, match="đã có job"):
        await _fence_stale_pipeline_jobs(
            _ctx(), client, _cfg(), "dp_pipeline_26c9c18a_61ed5a2e"
        )
    assert client.stopped == []


@pytest.mark.asyncio
async def test_leaves_other_pipelines_alone():
    """Another pipeline's healthy job must survive — it shares the cluster."""
    client = _Client([
        {"jobId": "111", "jobName": "dp_pipeline_542b71a9_a61f0ebf"},
        {"jobId": "222", "jobName": "dp_pipeline_ffffffff_11111111"},
    ])
    await _fence_stale_pipeline_jobs(
        _ctx(), client, _cfg(), "dp_pipeline_26c9c18a_61ed5a2e"
    )
    assert client.stopped == []


@pytest.mark.asyncio
async def test_listing_failure_blocks_before_mutation():
    class Broken(_Client):
        async def list_running_jobs(self, *, strict=False):
            assert strict
            raise RuntimeError("unreachable")
    with pytest.raises(RuntimeError, match="BATCH_FENCE_UNCONFIRMED"):
        await _fence_stale_pipeline_jobs(_ctx(), Broken([]), _cfg(), "dp_pipeline_26c9c18a_61ed5a2e")


@pytest.mark.asyncio
async def test_unconfirmed_stop_blocks_the_new_run():
    client = _Client([{"jobId": "aaa", "jobName": "dp_pipeline_26c9c18a_old11111"}], fail_stop={"aaa"})
    with pytest.raises(RuntimeError, match="BATCH_FENCE_UNCONFIRMED"):
        await _fence_stale_pipeline_jobs(_ctx(), client, _cfg(), "dp_pipeline_26c9c18a_61ed5a2e")


@pytest.mark.asyncio
async def test_missing_job_id_is_not_proof_of_absence():
    client = _Client([{"jobId": " ", "jobName": "dp_pipeline_26c9c18a_old11111"}])
    with pytest.raises(RuntimeError, match="BATCH_FENCE_UNCONFIRMED"):
        await _fence_stale_pipeline_jobs(_ctx(), client, _cfg(), "dp_pipeline_26c9c18a_61ed5a2e")
