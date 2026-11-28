"""Arq cron — settle Iceberg batch publishes whose run died, tidy their refs.

A batch write into a table that already serves data goes through a staging
branch and is published by moving ``main`` onto it (see
`orchestration.assets._iceberg_publish`). A run killed between forking and
publishing leaves an open intent; the healer settles it from the catalog every
minute, and the sweep drops refs a settled publish could not remove.
"""
from __future__ import annotations

from typing import Any

import structlog

logger = structlog.get_logger(__name__)


async def batch_publish_healer(ctx: dict) -> dict[str, Any]:
    from orchestration.assets._iceberg_publish_heal import heal_intents

    from orchestration.assets._retype_recovery import settle_open

    result = await heal_intents()
    if result.get("intents") or result.get("errors"):
        logger.warning("batch_publish_intents_healed", **result)
    # Retype swaps (numeric self-heal, standard-type migration) whose process
    # died between its renames: finished or undone from the catalog.
    try:
        retypes = await settle_open()
    except Exception as exc:  # noqa: BLE001 — retried next tick
        retypes = {"errors": [str(exc)[:200]]}
    if any(retypes.get(k) for k in ("retype_done", "retype_undone", "retype_stuck", "errors")):
        logger.warning("lake_retypes_settled", **retypes)
    result["retypes"] = retypes
    return result


async def batch_orphan_table_sweep(ctx: dict) -> dict[str, Any]:
    """Drop branches a settled publish left, and rollback tags past retention."""
    from orchestration.assets._iceberg_publish_heal import sweep_refs

    result = await sweep_refs()
    if result.get("branches") or result.get("tags") or result.get("errors"):
        logger.warning("batch_publish_refs_swept", **result)
    return result
