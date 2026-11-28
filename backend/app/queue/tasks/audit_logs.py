"""Fire-and-forget audit log tasks for T1.2 / T2.8.

`index_query_log` indexes a SQL execution record into `query-history` (alias),
`index_access_log` indexes a table-level access record into `access-history`.
ILM templates + rollover backing indices are created by
`integrations.es_lifecycle.bootstrap_lifecycles()` at worker startup.

Idempotency: deterministic `_id` (sha1 of user|query|ts) prevents duplicates
on Arq retry. Fail-soft: if `ctx["es"]` is None (ES disabled / unreachable)
the task logs a `stub` outcome and returns — the queue still drains.
"""
from __future__ import annotations

import hashlib
from typing import Any

import structlog

logger = structlog.get_logger(__name__)


def _derive_doc_id(payload: dict[str, Any]) -> str:
    """Deterministic doc ID from payload — same input always yields same ID."""
    key = f"{payload.get('user_id', '?')}|{payload.get('query_id', '?')}|{payload.get('ts', '?')}"
    return hashlib.sha1(key.encode()).hexdigest()


async def _index(ctx: dict, alias: str, payload: dict[str, Any]) -> dict[str, Any]:
    """Shared indexing path. Returns {doc_id, indexed | stub}."""
    doc_id = _derive_doc_id(payload)
    es = ctx.get("es")
    if es is None:
        logger.info("es_index_stub", alias=alias, doc_id=doc_id)
        return {"doc_id": doc_id, "stub": True}
    try:
        await es.index(index=alias, id=doc_id, document=payload)
        return {"doc_id": doc_id, "indexed": True}
    except Exception as exc:
        # Arq will retry per job_try; raising keeps the retry semantics.
        logger.warning(
            "es_index_failed", alias=alias, doc_id=doc_id,
            try_=ctx.get("job_try", 1), error=str(exc),
        )
        raise


async def index_query_log(ctx: dict, payload: dict[str, Any]) -> dict[str, Any]:
    """T1.2 — index a SQL query execution record."""
    return await _index(ctx, "query-history", payload)


async def index_access_log(ctx: dict, payload: dict[str, Any]) -> dict[str, Any]:
    """T2.8 — index a table-level access record."""
    return await _index(ctx, "access-history", payload)
