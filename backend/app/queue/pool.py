"""Arq Redis pool singleton.

Initialized at FastAPI startup (lifespan), closed at shutdown. Inject into
endpoints via `get_pool()` to enqueue fire-and-forget jobs.

Queue uses Redis DB 1 to isolate from auth blacklist (DB 0). DB 1 is dedicated
to Arq job state — if Redis hits memory pressure under `allkeys-lru` policy,
jobs in DB 1 can be evicted. Mitigation documented in
docs/INFRA_01_REDIS_QUEUE_DESIGN.md §4.
"""
from __future__ import annotations

import structlog
from arq import create_pool
from arq.connections import ArqRedis, RedisSettings

from app.core.config import settings

logger = structlog.get_logger(__name__)

_pool: ArqRedis | None = None


def _redis_settings() -> RedisSettings:
    """Build RedisSettings pointing at DB 1 (queue), regardless of REDIS_URL db suffix."""
    url = settings.REDIS_URL
    # Strip any trailing /<db> suffix then append /1
    if "/" in url.split("//", 1)[-1]:
        base, _, _ = url.rpartition("/")
        # Only strip if last segment is a digit (db index)
        if _.isdigit():
            url = base
    return RedisSettings.from_dsn(f"{url.rstrip('/')}/1")


async def init_pool() -> None:
    """Create the global Arq pool. Idempotent — safe to call multiple times."""
    global _pool
    if _pool is not None:
        return
    _pool = await create_pool(_redis_settings())
    logger.info("arq_pool_initialized")


async def close_pool() -> None:
    """Close the pool (FastAPI shutdown)."""
    global _pool
    if _pool is None:
        return
    await _pool.aclose()
    _pool = None
    logger.info("arq_pool_closed")


def get_pool() -> ArqRedis:
    """Return the live pool. Raises if init_pool() was not called."""
    if _pool is None:
        raise RuntimeError(
            "Arq pool not initialized — ensure init_pool() ran in app lifespan."
        )
    return _pool


async def ping() -> bool:
    """Lightweight health check — does Redis DB 1 respond?"""
    if _pool is None:
        return False
    try:
        result = await _pool.ping()
        return bool(result)
    except Exception as exc:  # pragma: no cover — only fires on Redis outage
        logger.warning("arq_pool_ping_failed", error=str(exc))
        return False
