"""Async SQLAlchemy engine + session factory + get_db dependency."""
from typing import AsyncGenerator

from sqlalchemy.ext.asyncio import (
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import DeclarativeBase

from app.core.config import settings


class Base(DeclarativeBase):
    """Base ORM class — tất cả models kế thừa từ đây."""
    pass


# [2026-05-22] Pool downsized 20+10 → 10+5 (worst case 15/process).
# Why: PG default max_connections was hit (app-api + worker each holding
# 30) when a SeaTunnel JDBC source/Iceberg-catalog leak dropped 50+
# idle conns onto the platform DB, causing Dagster ops to lose their
# ability to update `pipeline_runs.status` and runs to stick at
# 'running' forever. PG is also bumped to 300 (docker-compose.dev.yml)
# so this is defense-in-depth.
# Also enable `pool_recycle=1800` so long-lived processes (dagster
# subprocess pool) don't sit on stale TCP for hours.
# [2026-05-22 reliability audit] connect_args sets server-side guards
# that an asyncio-level timeout cannot enforce:
#   - statement_timeout (60s) — PG kills any query that exceeds this even
#     if the client process disappears. Without it, asyncpg-side
#     `asyncio.wait_for(..., 60)` cancels the Python coroutine but the
#     PG backend keeps executing → connection slot held until natural
#     completion, defeating max_connections sizing.
#   - idle_in_transaction_session_timeout (30s) — defense-in-depth
#     matching `docker-compose.full.yml` (cf. F1 hardening): drops
#     sessions stuck mid-transaction (e.g. a Dagster op that died
#     between BEGIN and COMMIT).
#   - server_settings via asyncpg vs SQLAlchemy → use asyncpg-native
#     `server_settings` dict.
_PG_SERVER_SETTINGS = {
    "statement_timeout": "60000",  # ms
    # [2026-06-03] Nâng 30s→300s: endpoint AI on-prem (ollama CPU) giữ transaction
    # auth (require_roles đọc user) mở SUỐT LLM call dài (~50s, tối đa 180s timeout).
    # 30s cũ → PG giết tx idle → "connection is closed" → HTTP 500 (transform AI).
    # statement_timeout 60s vẫn chặn query treo. (GPU sẽ làm LLM nhanh, hết cần.)
    "idle_in_transaction_session_timeout": "300000",  # ms
    "application_name": "dataplatform-api",
}
engine = create_async_engine(
    settings.DATABASE_URL,
    echo=settings.DEBUG,
    pool_size=10,
    max_overflow=5,
    pool_pre_ping=True,
    pool_recycle=1800,
    connect_args={"server_settings": _PG_SERVER_SETTINGS},
)

AsyncSessionLocal = async_sessionmaker(
    engine,
    class_=AsyncSession,
    expire_on_commit=False,
)


# [2026-06-09] Pool RIÊNG cho monitoring (health collector, snapshot cache).
# Why: health_check_cron chạy mỗi 60s — không được phép tranh connection với
# request path của user. Pool nhỏ (2+1), application_name riêng để tách biệt
# trên `pg_stat_activity`. Mọi truy vấn từ collector PG (ngoài request path)
# phải đi qua đây.
_MONITORING_SERVER_SETTINGS = {
    "statement_timeout": "5000",  # ms — health probe ngắn
    "idle_in_transaction_session_timeout": "10000",
    "application_name": "dataplatform-monitoring",
}
monitoring_engine = create_async_engine(
    settings.DATABASE_URL,
    echo=False,
    pool_size=2,
    max_overflow=1,
    pool_pre_ping=True,
    pool_recycle=1800,
    connect_args={"server_settings": _MONITORING_SERVER_SETTINGS},
)

MonitoringSessionLocal = async_sessionmaker(
    monitoring_engine,
    class_=AsyncSession,
    expire_on_commit=False,
)


async def get_db() -> AsyncGenerator[AsyncSession, None]:
    """FastAPI dependency — yield AsyncSession + auto commit/rollback."""
    async with AsyncSessionLocal() as session:
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise
        finally:
            await session.close()


# ─── STARROCKS ENGINE (Sprint A — 2026-05-14) ──────────────────────────────
# Engine thứ 2 cho StarRocks (MySQL wire protocol via aiomysql).
# Lazy-init để Phase 1-3 (chưa setup StarRocks) không crash khi import.
# Dùng cho mart layer queries (lakehouse.mart) + SQL Workspace analytical
# + cross-catalog INSERT INTO mart.* SELECT FROM iceberg_catalog.raw.*
_starrocks_engine = None


def get_starrocks_engine():
    """Trả async engine StarRocks. None nếu STARROCKS_URL chưa config."""
    global _starrocks_engine
    if _starrocks_engine is None and settings.STARROCKS_URL:
        _starrocks_engine = create_async_engine(
            settings.STARROCKS_URL,
            pool_size=3,
            # pool_pre_ping is BROKEN on aiomysql 0.2.0 + SQLAlchemy 2.0.49:
            # do_ping calls AsyncAdapt_aiomysql_connection.ping() but the wrapper
            # requires a `reconnect` arg → "ping() missing 1 required positional
            # argument: 'reconnect'" → intermittent 500 on any StarRocks query
            # when a pooled conn is reused. Disable pre_ping and refresh
            # connections aggressively instead (StarRocks idle timeout >> 280s).
            pool_recycle=280,
        )
    return _starrocks_engine


async def get_starrocks_db() -> AsyncGenerator[AsyncSession, None]:
    """FastAPI dependency — StarRocks session.

    Raise RuntimeError nếu STARROCKS_URL chưa config (Phase 1-3 fallback).
    """
    engine = get_starrocks_engine()
    if engine is None:
        raise RuntimeError("STARROCKS_URL chưa config — StarRocks engine unavailable")
    async with AsyncSession(engine) as session:
        try:
            yield session
        except Exception:
            await session.rollback()
            raise
