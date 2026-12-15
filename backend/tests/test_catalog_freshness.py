"""Unit tests cho 4-layer catalog auto-refresh (2026-05-28).

Layer 1 — lazy refresh (CatalogService.get_freshness + trigger_refresh_if_stale).
Layer 2 — ConnectionService auto-crawl sau Test Connection success.
Layer 4 — run_crawl_job phát hiện bảng mới + emit notification (NO auto-add).

Tests run với SQLite test DB (db_session fixture). KHÔNG hit Dagster — mock
`_launch_dagster_job` để khỏi cần webserver up.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from uuid import UUID

import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import encrypt_password
from app.models.catalog import CatalogCrawlRun, SourceTableCache
from app.models.connection import Connection
from app.models.user import User
from app.repositories.catalog_repository import (
    CatalogCrawlRunRepository,
    SourceTableCacheRepository,
)
from app.repositories.connection_repository import ConnectionRepository
from app.services.catalog_service import (
    DEFAULT_CACHE_TTL_SECONDS,
    CatalogService,
)


@pytest_asyncio.fixture
async def src_conn(db_session: AsyncSession, admin_user: User) -> Connection:
    ct, iv = encrypt_password("freshness_pwd")
    c = Connection(
        name="freshness_src",
        slug="freshness_src",
        db_type="postgresql",
        host="src",
        port=5432,
        database_name="sales",
        username="src_user",
        encrypted_password=ct,
        password_iv=iv,
        ssl_enabled=False,
        conn_timeout=10,
        max_pool_size=5,
        roles=["source"],
        created_by=admin_user.id,
        last_test_status="untested",
    )
    db_session.add(c)
    await db_session.commit()
    await db_session.refresh(c)
    return c


async def _seed_cache_row(
    session: AsyncSession,
    *,
    connection_id: UUID,
    schema: str,
    table: str,
    last_crawled_at: datetime,
) -> None:
    session.add(
        SourceTableCache(
            connection_id=connection_id,
            schema_name=schema,
            table_name=table,
            row_count_est=10,
            size_bytes_est=1000,
            columns=[],
            last_crawled_at=last_crawled_at,
        )
    )
    await session.commit()


def _svc(db: AsyncSession) -> CatalogService:
    return CatalogService(
        conn_repo=ConnectionRepository(db),
        cache_repo=SourceTableCacheRepository(db),
        run_repo=CatalogCrawlRunRepository(db),
    )


# ─── Layer 1: freshness API ─────────────────────────────────────────────


@pytest.mark.asyncio
async def test_freshness_never_crawled_is_stale(
    db_session: AsyncSession, src_conn: Connection
):
    fresh = await _svc(db_session).get_freshness(src_conn.id)
    assert fresh.last_crawled_at is None
    assert fresh.age_seconds is None
    assert fresh.is_stale is True
    assert fresh.is_refreshing is False
    assert fresh.total_tables == 0


@pytest.mark.asyncio
async def test_freshness_recent_crawl_not_stale(
    db_session: AsyncSession, src_conn: Connection
):
    now = datetime.now(timezone.utc)
    await _seed_cache_row(
        db_session,
        connection_id=src_conn.id,
        schema="public",
        table="users",
        last_crawled_at=now,
    )
    fresh = await _svc(db_session).get_freshness(src_conn.id, ttl_seconds=300)
    assert fresh.last_crawled_at is not None
    assert fresh.is_stale is False
    assert fresh.total_tables == 1


@pytest.mark.asyncio
async def test_freshness_old_crawl_is_stale(
    db_session: AsyncSession, src_conn: Connection
):
    """TTL bị clamp sàn 24h (2026-06-03, FE-proof): ttl gửi vào nhỏ hơn
    86400 bị nâng lên 86400 — crawl phải cũ hơn 24h mới tính stale."""
    old = datetime.now(timezone.utc) - timedelta(seconds=86400 + 600)
    await _seed_cache_row(
        db_session,
        connection_id=src_conn.id,
        schema="public",
        table="users",
        last_crawled_at=old,
    )
    fresh = await _svc(db_session).get_freshness(src_conn.id, ttl_seconds=60)
    assert fresh.is_stale is True
    assert fresh.age_seconds is not None and fresh.age_seconds >= 86400


@pytest.mark.asyncio
async def test_freshness_ttl_clamped_to_24h_floor(
    db_session: AsyncSession, src_conn: Connection
):
    """Crawl 600s trước — DƯỚI sàn 24h → KHÔNG stale dù FE gửi ttl=60s."""
    recent = datetime.now(timezone.utc) - timedelta(seconds=600)
    await _seed_cache_row(
        db_session,
        connection_id=src_conn.id,
        schema="public",
        table="users",
        last_crawled_at=recent,
    )
    fresh = await _svc(db_session).get_freshness(src_conn.id, ttl_seconds=60)
    assert fresh.is_stale is False


@pytest.mark.asyncio
async def test_freshness_active_run_marks_refreshing(
    db_session: AsyncSession, src_conn: Connection
):
    run = CatalogCrawlRun(
        connection_id=src_conn.id,
        status="running",
        trigger_source="manual",
    )
    db_session.add(run)
    await db_session.commit()
    await db_session.refresh(run)

    fresh = await _svc(db_session).get_freshness(src_conn.id)
    assert fresh.is_refreshing is True
    assert fresh.refreshing_run_id == run.id


# ─── Layer 1: trigger_refresh_if_stale ──────────────────────────────────


@pytest.mark.asyncio
async def test_trigger_if_stale_noop_when_fresh(
    db_session: AsyncSession, src_conn: Connection, monkeypatch
):
    now = datetime.now(timezone.utc)
    await _seed_cache_row(
        db_session,
        connection_id=src_conn.id,
        schema="public",
        table="t1",
        last_crawled_at=now,
    )
    # No Dagster — but should never be invoked.
    called = {"n": 0}

    async def _fail_launch(*a, **kw):
        called["n"] += 1
        return None

    monkeypatch.setattr(
        "app.services.catalog_service._launch_dagster_job", _fail_launch
    )
    result = await _svc(db_session).trigger_refresh_if_stale(src_conn.id)
    assert result is None
    assert called["n"] == 0


@pytest.mark.asyncio
async def test_trigger_if_stale_skips_when_already_refreshing(
    db_session: AsyncSession, src_conn: Connection, monkeypatch
):
    db_session.add(
        CatalogCrawlRun(
            connection_id=src_conn.id,
            status="pending",
            trigger_source="manual",
        )
    )
    await db_session.commit()
    called = {"n": 0}

    async def _fail_launch(*a, **kw):
        called["n"] += 1
        return None

    monkeypatch.setattr(
        "app.services.catalog_service._launch_dagster_job", _fail_launch
    )
    result = await _svc(db_session).trigger_refresh_if_stale(src_conn.id)
    assert result is None
    assert called["n"] == 0


@pytest.mark.asyncio
async def test_trigger_if_stale_fires_when_stale_idle(
    db_session: AsyncSession, src_conn: Connection, monkeypatch
):
    # Cache empty + no active run → must fire.
    async def _mock_launch(*a, **kw):
        return "dagster-run-xyz"

    monkeypatch.setattr(
        "app.services.catalog_service._launch_dagster_job", _mock_launch
    )
    result = await _svc(db_session).trigger_refresh_if_stale(
        src_conn.id, trigger_source="auto_lazy"
    )
    assert result is not None
    assert result.status == "pending"
    assert result.trigger_source == "auto_lazy"
    assert result.dagster_run_id == "dagster-run-xyz"


# ─── Repository: list_all_table_pairs (Layer 4 snapshot) ────────────────


@pytest.mark.asyncio
async def test_list_all_table_pairs(
    db_session: AsyncSession, src_conn: Connection
):
    now = datetime.now(timezone.utc)
    await _seed_cache_row(
        db_session,
        connection_id=src_conn.id,
        schema="public",
        table="users",
        last_crawled_at=now,
    )
    await _seed_cache_row(
        db_session,
        connection_id=src_conn.id,
        schema="public",
        table="orders",
        last_crawled_at=now,
    )
    await _seed_cache_row(
        db_session,
        connection_id=src_conn.id,
        schema="audit",
        table="logs",
        last_crawled_at=now,
    )

    repo = SourceTableCacheRepository(db_session)
    pairs = await repo.list_all_table_pairs(src_conn.id)
    assert set(pairs) == {
        ("public", "users"),
        ("public", "orders"),
        ("audit", "logs"),
    }


@pytest.mark.asyncio
async def test_list_all_table_pairs_empty(
    db_session: AsyncSession, src_conn: Connection
):
    repo = SourceTableCacheRepository(db_session)
    pairs = await repo.list_all_table_pairs(src_conn.id)
    assert pairs == []


# ─── Layer 4: new-table detection notification + audit ──────────────────


@pytest.mark.asyncio
async def test_emit_new_tables_notification_dispatches_and_audits(
    db_session: AsyncSession, src_conn: Connection, monkeypatch
):
    """`_emit_new_tables_notification` must call emit_event + insert audit row."""
    from app.services import catalog_service as cs_mod
    from app.modules.notifications.schemas import NotificationEvent

    captured: dict = {}

    async def _capture_emit(session, event: NotificationEvent):
        captured["event"] = event

    monkeypatch.setattr(
        "app.modules.notifications.emit.emit_event", _capture_emit
    )

    await cs_mod._emit_new_tables_notification(
        db_session,
        connection=src_conn,
        new_pairs=[("public", "orders_new"), ("public", "logs_new")],
        crawl_run_id=src_conn.id,  # any UUID works for the test
    )
    await db_session.commit()

    ev = captured.get("event")
    assert ev is not None
    assert ev.event_type == "SCHEMA_CHANGE"
    assert ev.resource_type == "connection"
    assert ev.resource_id == str(src_conn.id)
    assert ev.event_metadata["kind"] == "new_tables_detected"
    assert ev.event_metadata["count"] == 2
    # [2026-05-28] action_url phải None — FE intercept click theo metadata.kind
    # và mở dialog inline (không navigate); link sẽ rẽ sai context.
    assert ev.action_url is None
    assert {
        (t["schema"], t["table"])
        for t in ev.event_metadata["new_tables"]
    } == {("public", "orders_new"), ("public", "logs_new")}

    # Audit row inserted
    from app.modules.audit.models import AuditLog
    from sqlalchemy import select

    rows = (
        await db_session.execute(
            select(AuditLog).where(
                AuditLog.event_type == "CATALOG_NEW_TABLES_DETECTED",
                AuditLog.resource_id == str(src_conn.id),
            )
        )
    ).scalars().all()
    assert len(rows) == 1
    assert rows[0].event_metadata["count"] == 2


# ─── Layer 4 robustness: snapshot-failed guard ──────────────────────────


@pytest.mark.asyncio
async def test_snapshot_failure_suppresses_new_tables_diff(
    db_session: AsyncSession, src_conn: Connection, monkeypatch
):
    """If `list_all_table_pairs` raises, run_crawl_job MUST NOT mark every
    crawled table as new (regression guard — would spam 1000s of false-
    positive notifications on a cache read blip).
    """
    from app.services import catalog_service as cs_mod

    # Stub crawler to yield 3 tables (all "look new" if snapshot were empty).
    # Yield 4-tuple (records, skipped, touched, completed_schemas) per
    # 2026-06-11 incremental contract; non-Oracle test → touched=[], schemas=[].
    async def _fake_crawl(_conn, *, existing_ddl_map=None, index_scope=None):
        yield (
            [
                {
                    "schema_name": "public",
                    "table_name": "users",
                    "row_count_est": 10,
                    "size_bytes_est": 100,
                    "columns": [],
                },
                {
                    "schema_name": "public",
                    "table_name": "orders",
                    "row_count_est": 10,
                    "size_bytes_est": 100,
                    "columns": [],
                },
            ],
            0,
            [],
            [],
        )

    # catalog_service import `crawl_source` (dispatcher theo db_type) — patch
    # đúng symbol module này dùng (crawl_postgres không còn được import).
    monkeypatch.setattr(cs_mod, "crawl_source", _fake_crawl)

    # Stub list_all_table_pairs to raise — simulates a transient DB error.
    # Stub upsert + delete_stale + reindex so the test focuses purely on the
    # snapshot-failure → diff-suppressed contract.
    from app.repositories import catalog_repository as cr_mod

    async def _raise(*_a, **_kw):
        raise RuntimeError("simulated cache list failure")

    async def _noop_upsert(self, _conn_id, batch):
        from app.repositories.catalog_repository import UpsertBatchResult

        return UpsertBatchResult(upserted=len(batch))

    async def _noop_delete_stale(self, *_a, **_kw):
        return 0

    monkeypatch.setattr(
        cr_mod.SourceTableCacheRepository, "list_all_table_pairs", _raise
    )
    monkeypatch.setattr(
        cr_mod.SourceTableCacheRepository, "upsert_batch", _noop_upsert
    )
    monkeypatch.setattr(
        cr_mod.SourceTableCacheRepository, "delete_stale", _noop_delete_stale
    )

    # Track whether emit fired — if it does, the guard failed.
    fired = {"n": 0}

    async def _spy_emit(*_a, **_kw):
        fired["n"] += 1

    monkeypatch.setattr(cs_mod, "_emit_new_tables_notification", _spy_emit)

    # Pre-create the crawl run row (run_crawl_job expects it to exist).
    run = CatalogCrawlRun(
        connection_id=src_conn.id,
        status="pending",
        trigger_source="manual",
    )
    db_session.add(run)
    await db_session.commit()
    await db_session.refresh(run)

    result = await cs_mod.run_crawl_job(
        session=db_session,
        connection_id=src_conn.id,
        crawl_run_id=run.id,
    )
    # Crawl itself succeeded (2 tables ingested), but diff was suppressed
    # because snapshot failed — emit must NOT have been called.
    assert result["tables_crawled"] == 2
    assert fired["n"] == 0
    assert result["new_tables"] == []


@pytest.mark.asyncio
async def test_sources_without_a_catalog_are_never_crawled(
    db_session: AsyncSession, src_conn: Connection, monkeypatch
):
    """15/12/2026: a snapshot_folder source reached catalog_sync_op and failed
    there. Manual refresh refuses it up front; the lazy paths skip it."""
    from app.core.exceptions import ValidationException

    src_conn.db_type = "snapshot_folder"
    await db_session.commit()
    launched = {"n": 0}

    async def _launch(*a, **kw):
        launched["n"] += 1
        return "dagster-run-xyz"

    monkeypatch.setattr("app.services.catalog_service._launch_dagster_job", _launch)
    with pytest.raises(ValidationException, match="snapshot_folder"):
        await _svc(db_session).trigger_refresh(src_conn.id)
    assert await _svc(db_session).trigger_refresh_if_stale(src_conn.id) is None
    assert launched["n"] == 0
