"""FastAPI application entrypoint."""
import asyncio
import logging
from contextlib import asynccontextmanager

import structlog
from fastapi import FastAPI
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from prometheus_fastapi_instrumentator import Instrumentator
from slowapi.errors import RateLimitExceeded

from app.api.v1 import admin_access_history as admin_access_history_router
from app.api.v1 import admin_tables as admin_tables_router
from app.api.v1 import auth as auth_router
from app.api.v1 import catalog as catalog_router
from app.api.v1 import catalog_lookup as catalog_lookup_router
from app.api.v1 import connections as connections_router
from app.api.v1 import pat as pat_router
from app.api.v1 import pipelines as pipelines_router
from app.api.v1 import query as query_router
from app.api.v1 import query_history_admin as query_history_admin_router
from app.api.v1 import query_profile as query_profile_router
from app.api.v1 import reconciliation as reconciliation_router
from app.api.v1 import users as users_router
from app.modules.audit.api import router as audit_router
from app.modules.monitoring.api import router as monitoring_router
from app.modules.notifications.api import router as notifications_router
from app.modules.pipeline.readiness_api import router as readiness_router
from app.modules.role_access.api import router as role_access_router
from app.modules.search.api import router as search_router
from app.modules.settings.api import (
    ldap_login_router,
    public_router as settings_public_router,
    router as settings_router,
)
from app.core.config import settings
from app.core.exceptions import AppException
from app.middleware.audit import AuditMiddleware
from app.middleware.error_handler import (
    app_exception_handler,
    general_exception_handler,
    validation_exception_handler,
)
from app.middleware.rate_limit import limiter, rate_limit_exceeded_handler

# ─── structlog setup ─────────────────────────────────────────────────────
logging.basicConfig(level=settings.LOG_LEVEL)
structlog.configure(
    processors=[
        structlog.contextvars.merge_contextvars,
        structlog.processors.add_log_level,
        structlog.processors.TimeStamper(fmt="iso"),
        (
            structlog.processors.JSONRenderer()
            if settings.LOG_FORMAT == "json"
            else structlog.dev.ConsoleRenderer()
        ),
    ],
    wrapper_class=structlog.make_filtering_bound_logger(
        logging.getLevelName(settings.LOG_LEVEL)
    ),
    cache_logger_on_first_use=True,
)
logger = structlog.get_logger()


_HEARTBEAT_INTERVAL_SEC = 30


async def _heartbeat_loop() -> None:
    """Publish the API's liveness + memory position every 30s until shutdown."""
    import redis.asyncio as aioredis

    from app.modules.monitoring.runtime_health import publish_heartbeat

    while True:
        try:
            client = aioredis.from_url(str(settings.REDIS_URL), decode_responses=True)
            try:
                await publish_heartbeat(client, "api")
            finally:
                await client.aclose()
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001 — never take the API down over telemetry
            logger.debug("api_heartbeat_failed", exc_info=True)
        await asyncio.sleep(_HEARTBEAT_INTERVAL_SEC)


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("app_startup", env=settings.ENVIRONMENT, debug=settings.DEBUG)
    # [P1-2 audit 2026-05-19] Warn if TRUSTED_PROXIES is empty while CORS
    # allows non-localhost origins — strong hint we're behind nginx/traefik
    # and ops forgot to populate the trust list. Without TRUSTED_PROXIES the
    # XFF header is rejected, so audit log records the proxy IP not the
    # real client IP. See memory `project_trusted_proxies_deploy.md`.
    cors_origins = settings.cors_origins_list
    has_remote_origin = any(
        not (o.startswith("http://localhost") or o.startswith("http://127.0.0.1"))
        for o in cors_origins
    )
    if not settings.TRUSTED_PROXIES.strip() and has_remote_origin:
        logger.warning(
            "trusted_proxies_empty_with_remote_cors",
            cors_origins=cors_origins,
            hint="Set TRUSTED_PROXIES to your reverse proxy CIDR if behind nginx/traefik.",
        )
    # INFRA-1 (2026-05-16): Arq queue pool. Fail-soft on missing `arq` package
    # (running on an image built before requirements.txt update) OR Redis outage.
    # Queue is fire-and-forget — API must still serve even when queue is down.
    try:
        from app.queue.pool import init_pool
        await init_pool()
    except ModuleNotFoundError as exc:
        logger.warning(
            "arq_module_missing",
            error=str(exc),
            hint="rebuild app-api image: docker compose up -d --build app-api",
        )
    except Exception as exc:  # pragma: no cover — Redis outage at boot
        logger.warning("arq_pool_init_failed", error=str(exc))

    # Cross-worker role/session invalidation. Each Uvicorn worker subscribes
    # to Redis, then forwards authz events only to WebSockets connected to
    # that process. This keeps role propagation instant with --workers 6.
    try:
        from app.services.user_access_events import (
            start_user_access_event_listener,
        )

        start_user_access_event_listener()
    except Exception as exc:  # pragma: no cover — fail-soft, route poll remains
        logger.warning("user_access_event_listener_init_failed", error=str(exc))

    # INFRA-2 (2026-05-17): Elasticsearch ILM bootstrap. Fail-soft — when ES
    # is unreachable the admin History endpoints fall back to PG and the
    # worker indexing tasks no-op. App must still boot.
    try:
        from app.integrations.es_client import get_es_client
        from app.integrations.es_lifecycle import bootstrap_lifecycles
        es = await get_es_client()
        if es is not None:
            await bootstrap_lifecycles(es)
    except Exception as exc:  # pragma: no cover — ES outage at boot
        logger.warning("es_lifecycle_bootstrap_failed", error=str(exc))

    # Publish this process's liveness + cgroup memory so the worker's health
    # cron can report an API that died or is about to be OOM-killed. Nothing
    # else observes the API from outside; a 502 is the only prior signal.
    heartbeat_task = asyncio.create_task(_heartbeat_loop())

    yield

    heartbeat_task.cancel()

    # Stop cross-worker authz listener before closing shared infrastructure.
    try:
        from app.services.user_access_events import (
            stop_user_access_event_listener,
        )

        await stop_user_access_event_listener()
    except Exception as exc:  # pragma: no cover
        logger.warning("user_access_event_listener_close_failed", error=str(exc))

    # INFRA-1: close Arq pool (fail-soft same as init)
    try:
        from app.queue.pool import close_pool
        await close_pool()
    except ModuleNotFoundError:
        pass
    except Exception as exc:  # pragma: no cover
        logger.warning("arq_pool_close_failed", error=str(exc))
    # [2026-05-22 reliability audit] Dispose async DB engines on shutdown.
    # Without this, every app-api restart leaves pool_size + max_overflow
    # = 15 conns in PG `idle` state until pool_recycle (1800s) expires.
    # Rolling deploy × 5 restarts = 75 phantom conns → trips PG limit at
    # customer sites. Same logic for StarRocks (lazy-init, may not exist).
    try:
        from app.core.database import engine
        await engine.dispose()
    except Exception as exc:  # pragma: no cover
        logger.warning("pg_engine_dispose_failed", error=str(exc))
    try:
        from app.core.database import _starrocks_engine
        if _starrocks_engine is not None:
            await _starrocks_engine.dispose()
    except Exception as exc:  # pragma: no cover
        logger.warning("starrocks_engine_dispose_failed", error=str(exc))
    # [2026-05-22] Best-effort PyIceberg catalog disposal — singleton
    # holds a SQLAlchemy engine internally that must release its PG pool.
    try:
        from app.integrations.iceberg_client import dispose_iceberg_catalog
        dispose_iceberg_catalog()
    except Exception as exc:  # pragma: no cover
        logger.warning("iceberg_catalog_dispose_failed", error=str(exc))
    logger.info("app_shutdown")


app = FastAPI(
    title="ETL Hub API",
    version="1.0.0",
    lifespan=lifespan,
    docs_url="/docs" if settings.DEBUG else None,
    redoc_url="/redoc" if settings.DEBUG else None,
    openapi_url="/openapi.json" if settings.DEBUG else None,
)

# ─── Rate limiter ────────────────────────────────────────────────────────
app.state.limiter = limiter
app.add_exception_handler(RateLimitExceeded, rate_limit_exceeded_handler)

# ─── CORS ────────────────────────────────────────────────────────────────
app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origins_list,
    allow_credentials=True,
    allow_methods=["*"],
    # [P1-5 re-audit 2026-05-19] Narrowed from wildcard for NHNN TT09
    # banking auditor compliance. With httpOnly cookies, FE only needs
    # Content-Type (JSON bodies) + Authorization (PAT bearer tokens).
    # X-Request-ID reserved for future client-side tracing.
    allow_headers=["Content-Type", "Authorization", "X-Request-ID"],
)

# ─── Audit middleware ────────────────────────────────────────────────────
app.add_middleware(AuditMiddleware)

# ─── Exception handlers ──────────────────────────────────────────────────
# Order matters: specific handlers registered LAST take precedence in FastAPI
# for the same exception type, but here all exception types are disjoint.
app.add_exception_handler(AppException, app_exception_handler)
app.add_exception_handler(RequestValidationError, validation_exception_handler)
app.add_exception_handler(Exception, general_exception_handler)

# ─── Routers ─────────────────────────────────────────────────────────────
app.include_router(auth_router.router, prefix="/api/v1")
app.include_router(users_router.router, prefix="/api/v1")
app.include_router(connections_router.router, prefix="/api/v1")
# Source catalog (crawled tables/columns the pipeline wizard reads).
app.include_router(catalog_router.router, prefix="/api/v1")
app.include_router(catalog_lookup_router.router, prefix="/api/v1")
# Readiness checks live under /pipelines/{pipeline_id}/readiness-checks;
# registered before pipelines_router so no future catch-all can shadow them.
app.include_router(readiness_router, prefix="/api/v1")
app.include_router(pipelines_router.router, prefix="/api/v1")
app.include_router(reconciliation_router.router, prefix="/api/v1")
app.include_router(query_router.router, prefix="/api/v1")
app.include_router(monitoring_router, prefix="/api/v1")
app.include_router(notifications_router, prefix="/api/v1")
app.include_router(audit_router, prefix="/api/v1")
app.include_router(role_access_router, prefix="/api/v1")
app.include_router(settings_router, prefix="/api/v1")
app.include_router(settings_public_router, prefix="/api/v1")
app.include_router(ldap_login_router, prefix="/api/v1")
app.include_router(search_router, prefix="/api/v1")
# Iceberg trash: tables a pipeline dropped can be restored (admin-only).
app.include_router(admin_tables_router.router, prefix="/api/v1")
# Query Profile of SQL Workspace queries (admin + de)
app.include_router(query_profile_router.router, prefix="/api/v1")
# Account-wide query history (admin + de)
app.include_router(query_history_admin_router.router, prefix="/api/v1")
# Access history (admin)
app.include_router(admin_access_history_router.router, prefix="/api/v1")
# PAT — Personal Access Tokens
app.include_router(pat_router.router, prefix="/api/v1")

# ─── Prometheus metrics (Sprint E1 — 2026-05-15) ─────────────────────────
# Expose /metrics. Import metrics package để register collectors vào registry.
from app.core import metrics  # noqa: F401, E402

Instrumentator(
    should_group_status_codes=True,
    should_ignore_untemplated=True,
    excluded_handlers=["/metrics", "/health", "/ready", "/openapi.json", "/docs"],
).instrument(app).expose(app, endpoint="/metrics", include_in_schema=False)


# ─── Health endpoints ────────────────────────────────────────────────────
# Banking-grade separation:
#   /livez  — process alive, ZERO downstream check (LB / autoheal probe)
#   /ready  — downstream connectivity probe (traffic gating, monitoring)
#   /health — legacy alias of /livez (frontend status indicator backward compat)
#   /healthz/queue — Arq pool specific (kept for INFRA-1 monitoring)
#
# Why split: customer LB / autoheal phải probe /livez. Nếu probe /ready và
# PG hiccup 30s → autoheal restart toàn bộ app-api → cascade chết toàn site
# trong khi vấn đề chỉ là PG transient.

@app.get("/livez", tags=["health"])
async def livez():
    """Liveness probe — process alive, không probe downstream.

    LB + autoheal nên probe endpoint này (interval ~15s). Returns 200 luôn
    miễn là FastAPI process còn nhận request. Process zombie / dead-lock sẽ
    timeout → autoheal restart.
    """
    return {"status": "alive"}


@app.get("/health", tags=["health"])
async def health():
    """Legacy alias của /livez. FE status indicator nên migrate qua /livez."""
    return {"status": "alive"}


@app.get("/ready", tags=["health"])
async def ready():
    """Readiness probe — kiểm tra downstream dependencies.

    Trả 200 nếu tất cả critical deps (PG, Redis) reachable; 503 nếu fail.
    Non-critical deps (StarRocks, OM, MinIO, Dagster) report status nhưng
    KHÔNG fail readiness — chúng nó degraded khả năng dùng tính năng cụ thể
    nhưng app-api vẫn serve auth/audit/UI shell được.

    Customer monitoring (Prom/Telegram) nên scrape endpoint này; LB KHÔNG
    nên dùng (xem /livez above).
    """
    import asyncio as _asyncio
    import httpx as _httpx
    from app.core.database import AsyncSessionLocal as _SLocal
    from sqlalchemy import text as _text

    checks: dict[str, dict] = {}

    async def _pg() -> tuple[bool, str | None]:
        try:
            async with _SLocal() as s:
                await _asyncio.wait_for(s.execute(_text("SELECT 1")), timeout=2.0)
            return True, None
        except Exception as exc:  # noqa: BLE001
            return False, str(exc)[:200]

    async def _redis() -> tuple[bool, str | None]:
        try:
            import redis.asyncio as _redis
            r = _redis.from_url(settings.REDIS_URL, socket_timeout=2)
            await _asyncio.wait_for(r.ping(), timeout=2.0)
            await r.aclose()
            return True, None
        except Exception as exc:  # noqa: BLE001
            return False, str(exc)[:200]

    async def _dagster() -> tuple[bool, str | None]:
        try:
            q = '{"query":"{workspaceOrError{__typename ... on Workspace{locationEntries{loadStatus}}}}"}'
            async with _httpx.AsyncClient(timeout=3.0) as c:
                r = await c.post(
                    settings.DAGSTER_GRAPHQL_URL,
                    content=q,
                    headers={"Content-Type": "application/json"},
                )
            ok = r.status_code == 200 and '"loadStatus":"LOADED"' in r.text
            return ok, None if ok else f"loadStatus != LOADED (HTTP {r.status_code})"
        except Exception as exc:  # noqa: BLE001
            return False, str(exc)[:200]

    async def _minio() -> tuple[bool, str | None]:
        """Probe S3 object store (MinIO fast-path, generic S3 fallback for SeaweedFS/Ceph)."""
        endpoint = (settings.S3_ENDPOINT or "").rstrip("/")
        if not endpoint:
            return False, "S3_ENDPOINT not configured"
        try:
            async with _httpx.AsyncClient(timeout=2.0) as c:
                r = await c.get(f"{endpoint}/minio/health/live")
            if r.status_code == 200:
                return True, None
        except Exception:  # noqa: BLE001 — fall through to S3 API check
            pass

        # Generic S3-compatible check (SeaweedFS, Ceph RGW, AWS S3, Garage...)
        def _s3_list_buckets() -> None:
            import boto3
            from botocore.config import Config as BotoConfig

            client = boto3.client(
                "s3",
                endpoint_url=endpoint,
                aws_access_key_id=settings.S3_ACCESS_KEY,
                aws_secret_access_key=settings.S3_SECRET_KEY,
                region_name="us-east-1",
                config=BotoConfig(
                    connect_timeout=2,
                    read_timeout=2,
                    retries={"max_attempts": 1},
                ),
            )
            client.list_buckets()

        try:
            await _asyncio.wait_for(_asyncio.to_thread(_s3_list_buckets), timeout=3.0)
            return True, None
        except Exception as exc:  # noqa: BLE001
            return False, str(exc)[:200]

    async def _sr() -> tuple[bool, str | None]:
        # Probe the StarRocks FE's /api/health over HTTP — cheaper than an
        # aiomysql connection per /ready scrape. Host/port from settings (an
        # HA deployment points them at the FE load balancer).
        try:
            host = settings.STARROCKS_FE_HTTP_HOST
            port = settings.STARROCKS_FE_HTTP_PORT
            async with _httpx.AsyncClient(timeout=3.0) as c:
                r = await c.get(f"http://{host}:{port}/api/health")
            ok = r.status_code == 200 and '"status":"OK"' in r.text
            return ok, None if ok else f"HTTP {r.status_code}"
        except Exception as exc:  # noqa: BLE001
            return False, str(exc)[:200]

    pg, redis_r, dag, mi, sr = await _asyncio.gather(
        _pg(), _redis(), _dagster(), _minio(), _sr()
    )
    checks["postgres"] = {"ok": pg[0], "error": pg[1], "critical": True}
    checks["redis"] = {"ok": redis_r[0], "error": redis_r[1], "critical": True}
    checks["dagster"] = {"ok": dag[0], "error": dag[1], "critical": False}
    checks["minio"] = {"ok": mi[0], "error": mi[1], "critical": False}
    checks["starrocks"] = {"ok": sr[0], "error": sr[1], "critical": False}

    critical_ok = all(v["ok"] for v in checks.values() if v["critical"])
    status_code = 200 if critical_ok else 503

    from fastapi.responses import JSONResponse as _JSONResponse
    return _JSONResponse(
        status_code=status_code,
        content={
            "status": "ready" if critical_ok else "not_ready",
            "checks": checks,
        },
    )


@app.get("/healthz/queue", tags=["health"])
async def healthz_queue():
    """INFRA-1: lightweight Arq queue health. Returns 200 with ok=true/false.

    Frontend status indicator / Prometheus scrape can hit this every 30s.
    Fail-soft: returns ok=false if arq module not installed (image not rebuilt).
    """
    try:
        from app.queue.pool import ping
    except ModuleNotFoundError:
        return {"ok": False, "backend": "arq", "db": 1, "reason": "module_missing"}
    ok = await ping()
    return {"ok": ok, "backend": "arq", "db": 1}
