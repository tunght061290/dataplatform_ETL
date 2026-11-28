"""AsyncElasticsearch singleton for T1.2 (Query History) + T2.8 (Access History).

Fail-soft semantics: if ES_URL is empty or the cluster is unreachable the
factory returns None — callers must handle that case (admin APIs fall back
to PG, worker indexing skips). The platform never blocks on ES outages.
"""
from __future__ import annotations

from typing import Optional

import structlog

from app.core.config import settings

logger = structlog.get_logger(__name__)


_client: Optional["AsyncElasticsearch"] = None  # type: ignore[name-defined]


async def get_es_client():
    """Return live `AsyncElasticsearch` instance, or None if disabled/unreachable.

    Caches the client. On first call we ping the cluster — if the ping fails
    the client is closed and cached as None so subsequent calls don't keep
    hammering a dead service.
    """
    global _client
    if _client is not None:
        return _client
    if not settings.ES_URL:
        return None
    try:
        from elasticsearch import AsyncElasticsearch
    except ImportError:
        logger.warning("es_module_missing", hint="pip install elasticsearch")
        return None

    auth = None
    if settings.ES_USERNAME:
        auth = (settings.ES_USERNAME, settings.ES_PASSWORD)
    try:
        client = AsyncElasticsearch(
            hosts=[settings.ES_URL],
            basic_auth=auth,
            request_timeout=settings.ES_REQUEST_TIMEOUT,
            retry_on_timeout=False,
        )
        # cheap connectivity probe — if it fails we treat ES as unavailable
        ok = await client.ping()
        if not ok:
            await client.close()
            logger.warning("es_ping_false", url=settings.ES_URL)
            return None
    except Exception as exc:  # pragma: no cover — ES outage at boot
        logger.warning("es_client_init_failed", error=str(exc))
        return None

    _client = client
    logger.info("es_client_initialized", url=settings.ES_URL)
    return _client


async def close_es_client() -> None:
    """Close the cached client (FastAPI shutdown / worker shutdown)."""
    global _client
    if _client is None:
        return
    try:
        await _client.close()
    except Exception as exc:  # pragma: no cover
        logger.warning("es_client_close_failed", error=str(exc))
    _client = None
