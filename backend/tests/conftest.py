"""Test fixtures: async DB session, HTTP client, admin user.

Strategy:
- `engine` (session scope): dùng `TEST_DATABASE_URL` (DB `dataplatform_test`,
  tách hẳn khỏi prod). Tạo schema 1 lần, drop khi xong — KHÔNG ảnh hưởng app.
- `db_session` (per test): session để TEST tự setup data, commit DB.
- `client` (per test): override get_db để app tạo SESSION RIÊNG cho mỗi request,
  tránh asyncpg "another operation is in progress" khi test + app dùng chung session.
- TRUNCATE users sau mỗi test để cô lập.
"""
import os
import re


def _isolate_from_production() -> None:
    """Point every connection the code under test can open away from production.

    Runs before anything from `app` is imported, because `Settings` is built
    once at import. Until 2026-09-23 only this file's own engine used the test
    database: code that builds its own engine from `settings.DATABASE_URL` —
    the batch scheduler, the dispatch job, `_pipeline_run_db` — reached the
    PRODUCTION `dataplatform_ss` from inside the suite. Nine tests failed for
    exactly that reason (their rows were in the test DB, the code looked in
    production), and it was a foreign key, not the harness, that stopped their
    inserts from landing there.

    External systems are pointed at a closed local port for the same reason:
    the suite runs on the API container's network, so an unmocked call to
    SingleStore, Kafka, SeaTunnel, Kafka Connect, Redis or OpenMetadata would
    otherwise reach the live one. Failing fast is the intended outcome.
    """
    configured = os.environ.get("DATABASE_URL", "")
    test_url = os.environ.get("TEST_DATABASE_URL") or (
        configured.rsplit("/", 1)[0] + "/dataplatform_test" if configured else ""
    )
    if not test_url:
        return
    test_db = test_url.rsplit("/", 1)[-1].split("?", 1)[0]
    if not test_db.endswith("_test"):
        raise RuntimeError(
            f"Refusing to run tests against database {test_db!r}: the test "
            "database name must end with '_test'."
        )
    os.environ["TEST_DATABASE_URL"] = test_url
    os.environ["DATABASE_URL"] = test_url

    def _same_server_test_db(url: str) -> str:
        return re.sub(r"/[^/?]+(\?|$)", f"/{test_db}\\1", url, count=1) if url else url

    for key in ("DATABASE_URL_SYNC", "DAGSTER_PG_URL"):
        if os.environ.get(key):
            os.environ[key] = _same_server_test_db(os.environ[key])

    closed = "127.0.0.1:9"  # discard port: nothing listens, connect fails at once
    for key, value in {
        "LAKEHOUSE_URL": f"mysql+aiomysql://test:test@{closed}/test_lakehouse",
        "STARROCKS_URL": f"mysql+aiomysql://test:test@{closed}/test_lakehouse",
        "SEATUNNEL_API_URL": f"http://{closed}",
        "KAFKA_CONNECT_URL": f"http://{closed}",
        "KAFKA_BOOTSTRAP_SERVERS": closed,
        "REDIS_URL": f"redis://{closed}/0",
        "OM_HOST": f"http://{closed}",
        # The lake's own catalog. Without this a CDC table-operation test that
        # took the Iceberg branch created a namespace and two tables in the
        # production catalog (2026-09-26); they were empty and were dropped.
        "ICEBERG_REST_URI": f"http://{closed}",
        "STARROCKS_FE_HTTP_HOST": closed.split(":")[0],
        "STARROCKS_FE_HTTP_PORT": closed.split(":")[1],
        # The SingleStore stack's PostgreSQL the catalog mirror reads.
        "CATALOG_MIRROR_DATABASE_URL": f"postgresql+asyncpg://test:test@{closed}/test_mirror",
    }.items():
        os.environ[key] = value

    # Switches the deployment turns on keep their code defaults here; a test
    # that exercises one sets it itself. With the lake's table jobs on for
    # every pipeline (20/10/2026), tests expecting one job per run failed.
    os.environ["BATCH_TABLE_JOBS_PIPELINES"] = ""


_isolate_from_production()

from typing import AsyncGenerator  # noqa: E402 — must follow the isolation above

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.core.config import settings
from app.core.database import Base, get_db
from app.core.security import hash_password
from app.main import app
from app.middleware.rate_limit import limiter
from app.models.user import User


class _FakeRedis:
    """In-memory stand-in for the async Redis client, shared per test.

    The suite used to reach the live Redis: policy-cache invalidation deleted
    and wrote keys there whenever a test granted or revoked access. Only the
    commands the application actually calls are implemented; an unexpected one
    raises, so a new dependency on Redis shows up as a test failure instead of
    a quiet call to a real server.
    """

    def __init__(self, store: dict):
        self._store = store

    async def get(self, key):
        return self._store.get(key)

    async def mget(self, keys, *more):
        names = list(keys) if isinstance(keys, (list, tuple)) else [keys, *more]
        return [self._store.get(k) for k in names]

    async def set(self, key, value, ex=None, px=None, nx=False, xx=False, **_kw):
        if nx and key in self._store:
            return None
        if xx and key not in self._store:
            return None
        self._store[key] = value
        return True

    async def setex(self, key, _ttl, value):
        self._store[key] = value
        return True

    async def delete(self, *keys):
        return sum(1 for k in keys if self._store.pop(k, None) is not None)

    async def exists(self, *keys):
        return sum(1 for k in keys if k in self._store)

    async def ping(self):
        return True

    async def publish(self, _channel, _message):
        return 0

    async def scan_iter(self, match=None, **_kw):
        import fnmatch

        for key in list(self._store):
            if match is None or fnmatch.fnmatch(str(key), str(match)):
                yield key

    async def eval(self, *_args, **_kw):
        return None

    async def aclose(self):
        return None

    async def close(self):
        return None


@pytest.fixture(autouse=True)
def _no_live_redis(monkeypatch):
    """Every `redis.asyncio.from_url(...)` in the app gets the in-memory fake."""
    import redis.asyncio as redis_async

    store: dict = {}
    monkeypatch.setattr(redis_async, "from_url", lambda *_a, **_k: _FakeRedis(store))
    monkeypatch.setattr(
        redis_async.Redis, "from_url", classmethod(lambda cls, *_a, **_k: _FakeRedis(store))
    )
    # Settings keep one Redis client per event loop and a process-wide copy
    # of each section; neither may carry one test's fake store into the next.
    from app.modules.settings import service as settings_service
    settings_service._REDIS_BY_LOOP.clear()
    settings_service._LOCAL_CACHE.clear()
    yield store


# slowapi `limiter` is a module-level singleton with in-memory storage —
# its counter (e.g. 5/min on /auth/login) persists across tests in the
# same pytest process. Without this autouse reset, the 6th test hits 429
# from the *previous* test's login attempts. Reset before each test so
# every test starts at a clean counter.
@pytest.fixture(autouse=True)
def _reset_rate_limiter():
    limiter.reset()
    yield


@pytest_asyncio.fixture(scope="session")
async def engine():
    """Test engine — dùng TEST_DATABASE_URL (DB `dataplatform_test` tách prod)."""
    # NullPool: tránh connection reuse giữa các test → tránh asyncpg state leak
    eng = create_async_engine(settings.TEST_DATABASE_URL, echo=False, poolclass=NullPool)
    async with eng.begin() as conn:
        await conn.execute(text('CREATE EXTENSION IF NOT EXISTS "uuid-ossp"'))
        # Test DB sạch — không cần TRUNCATE (không share với app)
        await conn.run_sync(Base.metadata.create_all)
    yield eng
    async with eng.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
    await eng.dispose()


@pytest_asyncio.fixture
async def db_session(engine) -> AsyncGenerator[AsyncSession, None]:
    """Session cho test setup (admin_user fixture, custom data). Commits to DB.
    Sau test: TRUNCATE để test sau sạch.
    """
    SessionLocal = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    async with SessionLocal() as session:
        try:
            yield session
        finally:
            await session.close()
    # Cleanup trên session mới (tránh conflict nếu session trên còn pending op)
    async with SessionLocal() as cleanup:
        await cleanup.execute(text("TRUNCATE TABLE users CASCADE"))
        await cleanup.commit()


@pytest_asyncio.fixture
async def admin_user(db_session: AsyncSession) -> User:
    user = User(
        username="admin",
        email="admin@example.com",
        full_name="Test Admin",
        hashed_password=hash_password("Admin@123456"),
        roles=["admin"],
        is_active=True,
    )
    db_session.add(user)
    await db_session.commit()
    await db_session.refresh(user)
    return user


@pytest_asyncio.fixture
async def client(engine, monkeypatch) -> AsyncGenerator[AsyncClient, None]:
    """HTTP client. Mỗi request app gọi → tạo session mới từ cùng engine.

    Quan trọng: KHÔNG share session với test fixture → tránh asyncpg
    "another operation is in progress".
    """
    SessionLocal = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    # Audit middleware opens its own session outside get_db. Keep it on the
    # same isolated NullPool engine rather than the application's global
    # pool, which otherwise leaks connections across pytest event loops.
    from app.middleware import audit
    monkeypatch.setattr(audit, 'AsyncSessionLocal', SessionLocal)

    async def _override_get_db():
        async with SessionLocal() as session:
            try:
                yield session
                await session.commit()
            except Exception:
                await session.rollback()
                raise
            finally:
                await session.close()

    app.dependency_overrides[get_db] = _override_get_db
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac
    app.dependency_overrides.clear()
