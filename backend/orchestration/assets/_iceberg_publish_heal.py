"""Settle Iceberg publishes whose run died, and tidy the refs they leave.

A run owns its intents while it is alive. Once it is finished or gone — killed
by a deploy, an OOM, the orphan sweeper — an intent still open means the run
stopped somewhere between forking and tidying. The decision is made from the
catalog, never guessed: if ``main`` already stands on the head that was
verified, the publish happened and is recorded as such; otherwise the branch
is dropped and ``main`` keeps serving what it served. An unverified branch is
never published by the healer.
"""
from __future__ import annotations

import asyncio
from typing import Any

import asyncpg
import structlog

from orchestration.assets import _iceberg_branch_ops as ops
from orchestration.assets import _iceberg_publish_intents as intents
from orchestration.assets._iceberg_publish import settle_unpublished
from orchestration.assets._pipeline_run_db import asyncpg_dsn

logger = structlog.get_logger(__name__)

TAG_RETENTION_DAYS = 7
# Closed intents are kept this long for audit, then deleted.
INTENT_RETENTION_DAYS = 30
SWEEP_LIMIT = 50


async def heal_intents(min_age_seconds: int = 120) -> dict[str, Any]:
    healed: dict[str, list[str]] = {"resolved": [], "abandoned": [], "errors": []}
    for intent in await intents.orphaned(min_age_seconds):
        label = f"{intent['database_name']}.{intent['base_table']}"
        try:
            outcome = await settle_unpublished(
                intent,
                f"Run {intent['run_id']} ({intent.get('run_status') or 'không còn'}) "
                "dừng trước khi publish",
            )
        except Exception as exc:  # noqa: BLE001 — retried next tick
            healed["errors"].append(f"{label}: {str(exc)[:200]}")
            continue
        healed[outcome].append(label)
        if outcome == "abandoned" and intent.get("run_id"):
            await intents.demote(
                intent["run_id"], [intent["base_table"]], status="failed",
                message="Run dừng trước bước publish — nhánh tạm đã bỏ, bảng "
                        "đang phục vụ giữ nguyên dữ liệu lần trước.",
            )
    healed["intents"] = healed["resolved"] + healed["abandoned"]  # type: ignore[assignment]
    return healed


async def sweep_refs() -> dict[str, Any]:
    """Retry failed branch removals, drop expired rollback tags, prune rows."""
    done: dict[str, Any] = {"branches": 0, "tags": 0, "errors": [], "pruned": 0}
    for intent in await intents.cleanup_backlog(TAG_RETENTION_DAYS, SWEEP_LIMIT):
        detail = intent["detail"]
        if detail.get("kind") == "source_set_first":
            # [OpenSpec 011] An uncertified first load: its table, not a branch.
            from orchestration.assets import _iceberg_source_set as sset

            try:
                outcome = "done"
                if intent["phase"] == "abandoned":
                    await asyncio.to_thread(
                        sset.drop_first_load, intent["database_name"], intent["base_table"],
                        int(detail.get("staged_at_ms") or 0),
                    )
            except Exception as exc:  # noqa: BLE001 — retried next sweep
                done["errors"].append(f"{intent['base_table']}: {str(exc)[:200]}")
                continue
            await intents.merge_detail(intent["id"], {"cleanup": outcome})
            done["branches"] += 1
            continue
        drop_branch = detail.get("cleanup") == "pending"
        drop_tag = (
            intent["backup_table"]
            if intent["backup_table"] and not detail.get("tag_removed")
            and not drop_branch
            else None
        )
        try:
            await asyncio.to_thread(
                ops.finish, intent["database_name"], intent["base_table"],
                branch=intent["candidate_table"] if drop_branch else None,
                drop_tag=drop_tag,
            )
        except Exception as exc:  # noqa: BLE001 — retried next sweep
            done["errors"].append(f"{intent['base_table']}: {str(exc)[:200]}")
            continue
        patch: dict[str, Any] = {}
        if drop_branch:
            patch["cleanup"] = "done"
            done["branches"] += 1
        if drop_tag:
            patch["tag_removed"] = "expired"
            done["tags"] += 1
        await intents.merge_detail(intent["id"], patch)
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        result = await conn.execute(
            """
            DELETE FROM batch_publish_intents
            WHERE phase IN ('resolved', 'abandoned')
              AND resolved_at < now() - make_interval(days => $1)
              AND COALESCE(detail->>'cleanup', 'done') = 'done'
              AND (backup_table = '' OR detail->>'tag_removed' IS NOT NULL)
            """,
            INTENT_RETENTION_DAYS,
        )
        done["pruned"] = int(result.split()[-1])
    finally:
        await conn.close()
    return done
