from datetime import datetime, timedelta, timezone

from app.scripts.report_batch_startup_timings import summarize


def test_startup_report_uses_available_samples_without_inventing_zeroes():
    t0 = datetime(2026, 9, 4, tzinfo=timezone.utc)
    rows = [
        {
            "metadata": {
                "startup_phase_ms": {"numeric_profile": 10, "hocon_codegen": 2},
                "trigger_total_ms": 30,
                "dagster_accepted_at": t0.isoformat(),
                "worker_started_at": (t0 + timedelta(seconds=1)).isoformat(),
                "worker_pre_submit_ms": 500,
                "seatunnel_submitted_at": (t0 + timedelta(seconds=2)).isoformat(),
            },
            "created_at": t0,
            "started_at": t0 + timedelta(seconds=1),
            "data_started_at": t0 + timedelta(seconds=5),
        },
        {
            "metadata": {},
            "created_at": t0,
            "started_at": t0 + timedelta(seconds=3),
            "data_started_at": None,
        },
    ]

    result = summarize(rows)

    assert result["api.numeric_profile"]["samples"] == 1
    assert result["dagster.accept_to_worker"]["p50_ms"] == 1000
    assert result["dagster.accept_to_seatunnel_submit"]["p50_ms"] == 2000
    assert result["seatunnel.submit_to_first_row"]["p95_ms"] == 3000
    assert result["legacy.created_to_worker"]["samples"] == 2
