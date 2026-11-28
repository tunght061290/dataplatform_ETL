"""Small, opt-in policy for the operational digest and schema advisories."""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
import structlog

from app.modules.settings.models import SystemSetting

logger = structlog.get_logger(__name__)

_JOB_EVENT_TYPES = frozenset({
    "PIPELINE_FAILED", "PIPELINE_PARTIAL_SUCCESS", "PIPELINE_SUCCESS",
    "PIPELINE_FRESHNESS_LATE", "SCHEMA_CHANGE", "RECONCILIATION_UNMATCH",
    "RECONCILIATION_ERROR", "DQ_FAILED", "DQ_OWNER_ALERT", "TRANSFORM_FAILED",
})


def _uuid(value):
    try:
        return UUID(str(value)) if value is not None else None
    except (ValueError, TypeError, AttributeError):
        return None


def _automatic_pipeline(pipe) -> bool | None:
    config = getattr(pipe, "snapshot_config", None) or {}
    if (isinstance(config, dict)
            and config.get("kind") in {"snapshot_ssh", "hrm_snapshot"}
            and config.get("operating_mode", "direct") == "direct"
            and config.get("expected_windows")):
        # HRM's separate window scheduler intentionally stores schedule_type
        # manual; its declared windows are the automatic schedule authority.
        return True
    schedule = str(getattr(pipe, "schedule_type", "") or "").lower()
    if schedule == "manual":
        return False
    if schedule in {"cron", "event"}:
        return True
    return None


async def _manual_pipeline_run(db, run) -> bool | None:
    """A retry belongs to its root attempt, even when clicked manually."""
    from app.models.pipeline_run import PipelineRun

    pipeline_id = run.pipeline_id
    seen = set()
    for _depth in range(32):
        if run.id in seen or run.pipeline_id != pipeline_id:
            return None
        seen.add(run.id)
        parent = getattr(run, "parent_run_id", None)
        if parent:
            run = await db.get(PipelineRun, parent)
            if run is None:
                return None
            continue
        if getattr(run, "is_retry", False):
            # A retained retry can outlive its deleted parent. Its manual
            # trigger alone is insufficient evidence to silence the incident.
            return None
        trigger = str(getattr(run, "triggered_by", "") or "").lower()
        if trigger in {"schedule", "scheduled", "event"}:
            return False
        if trigger in {"manual", "api"}:
            return True
        return None
    return None


async def should_suppress_manual_event(db, event) -> bool:
    """Silence proven manual work in team Telegram; leave personal inbox intact.

    This is opt-in via etl_digest.policy.{enabled,automatic_only}. Infrastructure
    and source catalog discovery are outside the job filter. Missing history,
    mismatched identifiers and DB errors fail open to preserve automatic alerts.
    """
    event_type = getattr(event, "event_type", None)
    if event_type not in _JOB_EVENT_TYPES:
        return False
    resource_type = getattr(event, "resource_type", None)
    metadata = getattr(event, "event_metadata", None) or {}
    if not isinstance(metadata, dict):
        return False
    if event_type == "SCHEMA_CHANGE" and resource_type != "pipeline":
        return False
    try:
        policy = await load_digest_policy(db)
        if not (policy.get("enabled") and policy.get("automatic_only")):
            return False
        from app.models.pipeline import Pipeline
        from app.models.pipeline_run import PipelineRun

        resource_id = _uuid(getattr(event, "resource_id", None)) if resource_type == "pipeline" else None
        metadata_id = _uuid(metadata.get("pipeline_id"))
        if resource_id is not None and metadata_id is not None and resource_id != metadata_id:
            return False
        pipeline_id = resource_id or metadata_id
        run_id = _uuid(metadata.get("run_id"))
        if metadata.get("run_id"):
            if run_id is None:
                return False
            run = await db.get(PipelineRun, run_id)
            if run is None or (pipeline_id is not None and run.pipeline_id != pipeline_id):
                return False
            pipeline_id = run.pipeline_id
        else:
            run = None
        if pipeline_id is None:
            return False
        pipe = await db.get(Pipeline, pipeline_id)
        if pipe is None:
            return False
        if _automatic_pipeline(pipe) is False:
            return True
        if run is not None:
            return await _manual_pipeline_run(db, run) is True
        return _automatic_pipeline(pipe) is False
    except Exception as exc:  # noqa: BLE001 — never silence on uncertain lookup.
        logger.warning("manual_telegram_policy_lookup_failed", error_type=type(exc).__name__)
        return False


async def load_digest_policy(db) -> dict:
    row = await db.scalar(select(SystemSetting.value).where(
        SystemSetting.section == "etl_digest", SystemSetting.key == "policy",
    ))
    return dict(row) if isinstance(row, dict) else {}


def is_schema_advisory(event) -> bool:
    if event.event_type != "SCHEMA_CHANGE":
        return False
    metadata = event.event_metadata or {}
    return (metadata.get("kind") == "new_tables_detected"
            or str(event.severity).lower() == "info")


async def defer_schema_advisory(db, event) -> bool:
    if not is_schema_advisory(event):
        return False
    policy = await load_digest_policy(db)
    return bool(policy.get("enabled") and policy.get("schema_advisories_in_digest"))


async def record_schema_advisory(event) -> None:
    """Retain an advisory even when nobody subscribes to personal inbox rows."""
    from app.core.database import AsyncSessionLocal

    original = event.event_metadata or {}
    metadata = {key: original[key] for key in (
        "kind", "connection_id", "connection_name", "new_tables", "changes",
        "totals", "count", "truncated", "crawl_run_id",
    ) if key in original}
    fingerprint = {"resource_id": event.resource_id,
                   "diff": {k: v for k, v in metadata.items() if k != "crawl_run_id"}}
    key = hashlib.sha256(json.dumps(fingerprint, sort_keys=True, default=str).encode()).hexdigest()
    now = datetime.now(timezone.utc).isoformat()
    value = {"event_type": "SCHEMA_CHANGE", "severity": event.severity,
             "resource_id": event.resource_id, "resource_name": event.resource_name,
             "event_metadata": metadata, "created_at": now, "last_seen_at": now}
    async with AsyncSessionLocal() as session:
        stmt = insert(SystemSetting).values(section="etl_digest_advisory", key=key,
            value=value, is_secret=False, description="Schema advisory deferred to daily digest")
        # Keep the original created_at inside the payload: re-observation is
        # not a new change and must not be announced again the next morning.
        stmt = stmt.on_conflict_do_update(index_elements=[SystemSetting.section, SystemSetting.key],
            set_={"value": SystemSetting.value.op("||")({"last_seen_at": now}),
                  "updated_at": datetime.now(timezone.utc)})
        await session.execute(stmt)
        await session.commit()
