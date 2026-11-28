from datetime import datetime, timezone
from uuid import uuid4

from app.schemas.pipeline import PipelineRunResponse
from orchestration.sensors.reconciliation_trigger import _verification_summary


def _response(status: str, verification: str | None = None):
    metadata = (
        {"verification": {"status": verification}}
        if verification is not None else None
    )
    return PipelineRunResponse(
        id=uuid4(),
        pipeline_id=uuid4(),
        run_number=1,
        status=status,
        triggered_by="manual",
        run_metadata=metadata,
        created_at=datetime.now(timezone.utc),
    )


def test_load_and_verification_success_are_independent():
    loaded = _response("success")
    assert loaded.load_success is True
    assert loaded.verified_success is None

    mismatch = _response("success", "UNMATCH")
    assert mismatch.load_success is True
    assert mismatch.verified_success is False

    verified = _response("success", "MATCH")
    assert verified.load_success is True
    assert verified.verified_success is True


def test_verification_summary_uses_worst_status():
    assert _verification_summary(["MATCH", "UNMATCH"])["status"] == "UNMATCH"
    summary = _verification_summary(["MATCH", "ERROR", "UNMATCH"])
    assert summary["status"] == "ERROR"
    assert summary["checks"] == 3

def test_verification_without_checks_is_not_a_match():
    summary = _verification_summary([])
    assert summary["status"] == "NOT_CHECKED"
    assert summary["checks"] == 0


def test_partial_run_cannot_be_reported_fully_verified():
    summary = _verification_summary(["MATCH"], run_status="partial_success")
    assert summary["status"] == "PARTIAL_MATCH"
    assert summary["scope"] == "published_tables"


def _run(metadata, ordinals=None):
    return PipelineRunResponse(
        id=uuid4(),
        pipeline_id=uuid4(),
        run_number=109,
        status="failed",
        triggered_by="auto_retry",
        retry_of_table_ordinals=ordinals,
        run_metadata=metadata,
        created_at=datetime.now(timezone.utc),
    )


def test_subset_run_names_its_tables_by_id_not_by_slot():
    # 04/11: the retry of GEO was refused before it had a snapshot; once GEO
    # was removed, slot 1 belonged to DWD_VNP_CUST_DNA_DAY.
    refused = _run({"trigger_request": {
        "table_ordinals": [1],
        "retry_table_ids": ["geo"],
        "backfill_tables": [{"table_id": "geo"}],
    }}, [1])
    assert refused.table_ids == ["geo"]
    dumped = refused.model_dump(mode="json")
    assert dumped["table_ids"] == ["geo"]

    prepared = _run(
        {
            "trigger_request": {"table_ordinals": [1], "table_ids": ["stale"]},
            "config_snapshot": {"tables": [{"id": "a"}, {"id": "b"}]},
        },
        [1, 2],
    )
    assert prepared.table_ids == ["a", "b"]
    assert "config_snapshot" not in prepared.model_dump(mode="json")["run_metadata"]

    gated = _run({"scheduled_readiness": {"table_ids": ["r1"]}}, [0])
    assert gated.table_ids == ["r1"]
    backfill = _run({"trigger_request": {"backfill_tables": [{"table_id": "bf"}]}})
    assert backfill.table_ids == ["bf"]


def test_run_over_every_table_lists_none():
    full = _run({"config_snapshot": {"tables": [{"id": "a"}, {"id": "b"}]}})
    assert full.table_ids is None
    assert _run(None).table_ids is None
    assert _run({"trigger_request": {"table_ordinals": [3]}}, [3]).table_ids is None
