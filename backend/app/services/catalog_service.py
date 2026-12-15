"""Catalog orchestration service — Phase 3.6.

Tách 2 vai trò:
1. `CatalogService` (sync API layer): trigger crawl qua Dagster GraphQL,
   list cache, expand pattern. Dùng từ FastAPI handler (rẻ, không hit nguồn).
2. `run_crawl_job()` (async, sync-compatible): orchestrator chính cho 1
   lần crawl — Dagster `catalog_sync_job` op gọi. Bind crawler generator
   với upsert repo + update progress + handle error.

D-035: API CHỈ trigger, không await crawl. Worker (Dagster) gọi `run_crawl_job`.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import AsyncIterator, Literal, Optional
from uuid import UUID

import httpx
import structlog

from app.core.config import settings
from app.core.exceptions import (
    ConflictException,
    NotFoundException,
    ValidationException,
)
from app.models.catalog import CatalogCrawlRun
from app.repositories.catalog_repository import (
    CatalogCrawlRunRepository,
    SchemaChangeRecord,
    SourceTableCacheRepository,
)
from app.repositories.connection_repository import ConnectionRepository
from app.repositories.pipeline_table_repository import PipelineTableRepository
from app.services.catalog_crawler import CRAWLABLE_DB_TYPES, crawl_source
from app.services.catalog_oracle_views import VIEW, include_views
from sqlalchemy.ext.asyncio import AsyncSession

logger = structlog.get_logger()


# [2026-05-28 lazy refresh] Default TTL = 5 phút. FE truyền `max_age_seconds`
# qua query string khi cần override. Cron schedule mặc định mỗi 6h (xem
# orchestration/schedules/catalog.py) — TTL ở đây áp cho lazy/wizard path.
# [2026-06-03] Nâng 5 phút → 24h: giảm số lần TỰ ĐỘNG crawl lại nguồn (mở wizard
# trong 24h chỉ đọc cache, KHÔNG chạm Oracle). Nguồn như BI bị DBA giám sát truy
# cập liên tục → chặn. User vẫn Refresh THỦ CÔNG bất kỳ lúc nào (cooldown 60s).
DEFAULT_CACHE_TTL_SECONDS = 86400

# [SAFETY #2 2026-06-02] Cooldown giữa 2 lần refresh THỦ CÔNG cùng connection —
# chống spam nút Refresh → nhiều crawl đụng nguồn (sự cố "select liên tục →
# treo/sập"). Chỉ áp cho trigger_source='manual'; đường auto_lazy đã có TTL.
_MANUAL_REFRESH_COOLDOWN_SECONDS = 60

# Phải khớp Literal trong `schemas/catalog.py::CatalogCrawlRunResponse.trigger_source`.
# Service trước đây nhận `str` tự do → caller truyền 'manual_bulk'/'manual_retry'
# vẫn ghi DB được, đến lúc FE list runs thì pydantic crash → 500 (toast "Mất kết nối").
TriggerSource = Literal["manual", "schedule", "auto_lazy", "test_success"]

# [2026-06-17] Auto-mark heavy: sau crawl success, nếu tổng bảng vượt ngưỡng
# này → set `crawl_filter.auto_crawl_disabled=true` (chỉ khi admin chưa set
# explicit). Giữ 1 chiều — sau đó schedule 6h skip, nightly 20:00 tiếp quản,
# wizard không trigger LIVE nữa. Ngưỡng 10k: BILND2 (658) / BI (548) / db60
# (19k explicit false) đều bypass; BSS (27k) / billing (295k) / CCBS (491k)
# rơi vào nightly. Bias an toàn — false positive chỉ làm nguồn rơi vào nightly,
# không hại nguồn.
HEAVY_TABLE_THRESHOLD = 10_000


@dataclass
class CatalogFreshness:
    """Snapshot trạng thái độ tươi cache cho 1 connection.

    Used by:
    - `GET /connections/{id}/catalog/freshness` (FE poll)
    - `trigger_refresh_if_stale()` (Layer 1/2 lazy trigger)
    """
    connection_id: UUID
    last_crawled_at: Optional[datetime]
    age_seconds: Optional[int]
    is_stale: bool
    is_refreshing: bool
    total_tables: int
    refreshing_run_id: Optional[UUID] = None


class CatalogService:
    """Sync API layer — gọi từ FastAPI handler."""

    def __init__(
        self,
        conn_repo: ConnectionRepository,
        cache_repo: SourceTableCacheRepository,
        run_repo: CatalogCrawlRunRepository,
    ):
        self.conn_repo = conn_repo
        self.cache_repo = cache_repo
        self.run_repo = run_repo

    async def trigger_refresh(
        self, connection_id: UUID, trigger_source: TriggerSource = "manual"
    ) -> CatalogCrawlRun:
        """Tạo `catalog_crawl_runs` row 'pending' + trigger Dagster job.

        D-035: KHÔNG await crawl. Trả ngay; user poll qua `get_run()`.
        Nếu Dagster không reachable → row vẫn được tạo (status='pending'),
        log lỗi rõ ràng; admin có thể retry.
        """
        conn = await self.conn_repo.get_by_id(connection_id)
        if not conn:
            raise NotFoundException(
                f"Connection {connection_id} không tồn tại"
            )
        if conn.db_type not in CRAWLABLE_DB_TYPES:
            raise ValidationException(
                f"Kết nối loại {conn.db_type} không có danh mục bảng để quét; "
                "chỉ quét được nguồn PostgreSQL, MySQL, Oracle, SQL Server."
            )

        # [SAFETY 2026-06-02] crawl_filter.schema_includes là TÙY CHỌN để thu
        # hẹp scope (đẩy vào SQL ở #1). KHÔNG ép buộc: trigger crawl đã có kiểm
        # soát (mở form/wizard, có TTL+dedup) và scope đã bị Oracle grant giới
        # hạn (user connect chỉ thấy schema được cấp). Sập-do-spam trị bằng #2.

        # [SAFETY #2] Chống spam → crawl song song đụng nguồn.
        latest = await self.run_repo.get_latest(connection_id)
        if latest is not None:
            # Đang có crawl chạy → trả run đó, KHÔNG launch mới (dedup).
            if latest.status in ("pending", "running"):
                logger.info(
                    "catalog_refresh_dedup_running",
                    connection_id=str(connection_id),
                    run_id=str(latest.id),
                )
                return latest
            # Cooldown CHỈ cho manual: chặn bấm Refresh dồn dập.
            if trigger_source == "manual":
                ref_time = latest.finished_at or latest.created_at
                if ref_time is not None:
                    if ref_time.tzinfo is None:
                        ref_time = ref_time.replace(tzinfo=timezone.utc)
                    age = (datetime.now(timezone.utc) - ref_time).total_seconds()
                    if age < _MANUAL_REFRESH_COOLDOWN_SECONDS:
                        raise ConflictException(
                            f"Vừa crawl {int(age)}s trước. Vui lòng chờ "
                            f"{_MANUAL_REFRESH_COOLDOWN_SECONDS}s giữa các lần "
                            "Refresh để tránh quá tải hệ thống nguồn."
                        )

        run = CatalogCrawlRun(
            connection_id=connection_id,
            status="pending",
            trigger_source=trigger_source,
        )
        run = await self.run_repo.create(run)

        # Trigger Dagster qua GraphQL — best-effort, không block API
        dagster_run_id = await _launch_dagster_job(
            connection_id=connection_id, crawl_run_id=run.id
        )
        if dagster_run_id:
            run.dagster_run_id = dagster_run_id
            await self.run_repo.session.flush()
        else:
            # Dagster unreachable → mark failed immediately (was pending-forever bug)
            run.status = "failed"
            run.error_message = (
                "Dagster scheduler không sẵn sàng. Hãy kiểm tra service "
                "dagster-daemon/dagster-webserver rồi thử lại."
            )
            run.finished_at = datetime.now(timezone.utc)
            await self.run_repo.session.flush()
            logger.warning(
                "catalog_refresh_dagster_unreachable",
                connection_id=str(connection_id),
                crawl_run_id=str(run.id),
            )

        logger.info(
            "catalog_refresh_triggered",
            connection_id=str(connection_id),
            crawl_run_id=str(run.id),
            dagster_run_id=dagster_run_id,
        )
        return run

    async def get_freshness(
        self,
        connection_id: UUID,
        *,
        ttl_seconds: int = DEFAULT_CACHE_TTL_SECONDS,
    ) -> CatalogFreshness:
        """[2026-05-28 lazy refresh] Snapshot độ tươi của catalog cache.

        Khái niệm:
        - `is_stale=True` ⇔ chưa từng crawl HOẶC `now() - last_crawled_at > ttl`.
        - `is_refreshing=True` ⇔ có 1 CatalogCrawlRun status ∈ {'pending', 'running'}
          gần đây nhất. Khi đang refresh, caller KHÔNG nên trigger thêm —
          tránh duplicate run.
        """
        # [2026-06-03] Clamp sàn 24h (FE-proof): dù FE gửi ttl nhỏ (vd 300), auto
        # crawl chỉ fire khi cache > 24h → hạn chế chạm nguồn giám sát. Refresh
        # thủ công (trigger_refresh, không qua đây) vẫn chạy bất kỳ lúc nào.
        ttl_seconds = max(ttl_seconds, DEFAULT_CACHE_TTL_SECONDS)

        last = await self.cache_repo.get_max_last_crawled_at(connection_id)
        total = await self.cache_repo.count_for_connection(connection_id)

        now = datetime.now(timezone.utc)
        age = int((now - last).total_seconds()) if last else None
        is_stale = (last is None) or (age is not None and age > ttl_seconds)

        latest_run = await self.run_repo.get_latest(connection_id)
        is_refreshing = bool(
            latest_run and latest_run.status in ("pending", "running")
        )
        refreshing_run_id = (
            latest_run.id if (latest_run and is_refreshing) else None
        )

        return CatalogFreshness(
            connection_id=connection_id,
            last_crawled_at=last,
            age_seconds=age,
            is_stale=is_stale,
            is_refreshing=is_refreshing,
            total_tables=total,
            refreshing_run_id=refreshing_run_id,
        )

    async def trigger_refresh_if_stale(
        self,
        connection_id: UUID,
        *,
        ttl_seconds: int = DEFAULT_CACHE_TTL_SECONDS,
        trigger_source: TriggerSource = "auto_lazy",
    ) -> Optional[CatalogCrawlRun]:
        """[2026-05-28 lazy refresh] Trigger refresh CHỈ khi cần.

        Skip nếu:
        - Cache còn tươi (`is_stale=False`).
        - Đã có 1 crawl run đang chạy (`is_refreshing=True`).

        Trả CatalogCrawlRun nếu trigger, None nếu skip. KHÔNG await crawl.
        Used by Layer 1 (wizard open), Layer 2 (post Test Connection).
        """
        # [2026-06-09 heavy-source guard] Connection gắn cờ
        # crawl_filter.auto_crawl_disabled → KHÔNG auto-crawl (test_success /
        # auto_lazy). Dành cho nguồn cực nặng (vd BSS: rất nhiều bảng, giờ cao
        # điểm SELECT cũng treo) — chỉ crawl THỦ CÔNG off-peak qua trigger_refresh()
        # (đường manual KHÔNG đi qua đây). Tránh test connection / mở catalog vô
        # tình bắn 1 query ALL_TAB_COLUMNS nặng vào DB nguồn.
        conn = await self.conn_repo.get_by_id(connection_id)
        if conn and conn.db_type not in CRAWLABLE_DB_TYPES:
            return None  # nothing to crawl; trigger_refresh would refuse it
        if conn and (conn.crawl_filter or {}).get("auto_crawl_disabled"):
            logger.info(
                "catalog_autocrawl_skip_heavy_source",
                connection_id=str(connection_id),
                trigger_source=trigger_source,
            )
            return None

        fresh = await self.get_freshness(connection_id, ttl_seconds=ttl_seconds)
        if not fresh.is_stale:
            return None
        if fresh.is_refreshing:
            logger.debug(
                "catalog_refresh_skip_already_running",
                connection_id=str(connection_id),
                run_id=str(fresh.refreshing_run_id),
            )
            return None
        return await self.trigger_refresh(
            connection_id, trigger_source=trigger_source
        )


async def _launch_dagster_job(
    connection_id: UUID, crawl_run_id: UUID
) -> str | None:
    """POST Dagster GraphQL launchPipelineExecution.

    Best-effort: connection error → return None, KHÔNG raise (API trả vẫn
    OK, user thấy run pending → có thể retry).
    """
    url = getattr(settings, "DAGSTER_GRAPHQL_URL", None)
    if not url:
        return None
    query = """
    mutation LaunchCatalogSync($repoLocationName: String!,
                               $repositoryName: String!,
                               $jobName: String!,
                               $runConfigData: RunConfigData!) {
      launchPipelineExecution(executionParams: {
        selector: {
          repositoryLocationName: $repoLocationName,
          repositoryName: $repositoryName,
          pipelineName: $jobName
        },
        runConfigData: $runConfigData
      }) {
        __typename
        ... on LaunchRunSuccess { run { runId } }
        ... on PythonError { message }
      }
    }
    """
    variables = {
        "repoLocationName": settings.DAGSTER_LOCATION_NAME,
        "repositoryName": settings.DAGSTER_REPOSITORY_NAME,
        "jobName": "catalog_sync_job",
        "runConfigData": {
            "ops": {
                "catalog_sync_op": {
                    "config": {
                        "connection_id": str(connection_id),
                        "crawl_run_id": str(crawl_run_id),
                    }
                }
            }
        },
    }
    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            resp = await client.post(
                url, json={"query": query, "variables": variables}
            )
            data = resp.json().get("data", {})
            payload = data.get("launchPipelineExecution") or {}
            if payload.get("__typename") == "LaunchRunSuccess":
                return payload["run"]["runId"]
            logger.warning(
                "catalog_dagster_launch_error",
                response=payload,
            )
            return None
    except Exception as e:
        logger.exception("catalog_dagster_unreachable", error=str(e))
        return None


async def run_crawl_job(
    session: AsyncSession,
    *,
    connection_id: UUID,
    crawl_run_id: UUID,
    source: Optional[AsyncIterator[tuple[list[dict], int, list[dict], list[str]]]] = None,
    notify: bool = True,
) -> dict:
    """Orchestrator cho 1 lần crawl — Dagster op gọi.

    Hoạt động:
    1. Mark run 'running' + set started_at
    2. Iterate crawler generator → upsert batch + tăng counter
    3. Delete stale rows (table không xuất hiện lần này)
    4. Mark run 'success' (hoặc 'failed' nếu exception fatal)

    ``source`` replaces the source crawl with batches of the same shape
    (tests, imports); a caller that already announced the new and changed
    tables passes ``notify=False``.

    Trả dict summary để Dagster log/output.
    """
    conn_repo = ConnectionRepository(session)
    cache_repo = SourceTableCacheRepository(session)
    run_repo = CatalogCrawlRunRepository(session)

    conn = await conn_repo.get_by_id(connection_id)
    if not conn:
        raise NotFoundException(f"Connection {connection_id} không tồn tại")

    run = await run_repo.get_by_id(crawl_run_id)
    if not run:
        raise NotFoundException(f"CrawlRun {crawl_run_id} không tồn tại")

    started = datetime.now(timezone.utc)
    run.status = "running"
    run.started_at = started
    await session.flush()

    # [2026-05-28 Layer 4] Snapshot existing (schema, table) BEFORE crawl
    # để diff sau khi xong. Tuyệt đối KHÔNG tự add bảng mới vào pipeline —
    # chỉ gửi notification để Operator quyết định.
    #
    # `snapshot_ok` separates "snapshot is empty because cache was empty"
    # (legit case — first crawl ever) from "snapshot failed to load" (bug
    # case — would otherwise mark every crawled table as new and spam the
    # operator with a notification of 1000s of false positives).
    existing_pairs: set[tuple[str, str]] = set()
    snapshot_ok = True
    cached_views = 0
    try:
        existing_pairs = set(
            await cache_repo.list_all_table_pairs(connection_id)
        )
        cached_views = await cache_repo.count_views(connection_id)
    except Exception as exc:  # noqa: BLE001
        snapshot_ok = False
        logger.warning(
            "catalog_crawl_existing_snapshot_failed",
            connection_id=str(connection_id),
            error=str(exc),
        )

    crawled_pairs: set[tuple[str, str]] = set()
    crawled_view_pairs: set[tuple[str, str]] = set()
    # [2026-06-04 Mức 1] Tích lũy diff cấp cột qua các batch — sau crawl gộp
    # thành 1 notification SCHEMA_CHANGE per connection (không spam mỗi bảng
    # 1 thông báo). Bỏ qua first-capture (legacy row chưa có baseline).
    schema_changes: list[SchemaChangeRecord] = []

    # [085 2026-06-11] Load DDL snapshot cho incremental Oracle crawl. Crawler
    # diff probe.ddl_time vs cache.last_ddl_at → bảng không đổi → skip
    # ALL_TAB_COLUMNS heavy (kẻ giết hiệu năng thật sự trên CCBS/BSS).
    # Non-Oracle ignore param này.
    existing_ddl_map: dict[tuple[str, str], datetime | None] = {}
    if conn.db_type == "oracle" and source is None:
        try:
            existing_ddl_map = await cache_repo.get_ddl_map(connection_id)
            logger.info(
                "catalog_crawl_ddl_map_loaded",
                connection_id=str(connection_id),
                size=len(existing_ddl_map),
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "catalog_crawl_ddl_map_failed",
                connection_id=str(connection_id), error=str(exc)[:200],
            )
            existing_ddl_map = {}

    # Index health is verified for the tables pipelines read; anything else
    # is checked on demand when a pipeline is saved or run. A failure here
    # falls back to verifying every table (slow but complete).
    index_scope: set[tuple[str, str]] | None = None
    if source is None and conn.db_type == "oracle" and settings.CATALOG_INDEX_HEALTH_SCOPE == "pipelines":
        try:
            index_scope = await PipelineTableRepository(session).list_batch_source_pairs(
                connection_id,
            )
            logger.info(
                "catalog_crawl_index_scope",
                connection_id=str(connection_id), pairs=len(index_scope),
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "catalog_crawl_index_scope_failed",
                connection_id=str(connection_id), error=str(exc)[:200],
            )

    # Oracle metadata scans for very large schemas can legitimately take
    # longer than PostgreSQL's idle-in-transaction timeout.  All control-plane
    # reads above are complete, so commit the running state and release the PG
    # connection before waiting on the source.  The first cache write then
    # checks out a fresh connection instead of failing with
    # ``asyncpg.InterfaceError: connection is closed`` after a long scan.
    await session.commit()

    total_crawled = 0
    total_skipped = 0
    total_touched = 0
    # Schema crawl thành công lần này (Oracle per-schema isolation). Caller
    # CHỈ xóa stale trong các schema này để tránh wipe cache schema bị skip
    # do timeout. Non-Oracle yield [] → fallback global delete_stale.
    completed_schemas: set[str] = set()
    try:
        if source is None:
            source = crawl_source(
                conn, existing_ddl_map=existing_ddl_map, index_scope=index_scope,
            )
        async for batch, skipped, touched, done_schemas in source:
            if batch:
                result = await cache_repo.upsert_batch(connection_id, batch)
                total_crawled += result.upserted
                for c in result.changes:
                    if not c.is_first_capture:
                        schema_changes.append(c)
                for r in batch:
                    crawled_pairs.add((r["schema_name"], r["table_name"]))
            if touched:
                touched_n = await cache_repo.touch_pairs_with_stats(
                    connection_id, touched,
                )
                total_touched += touched_n
                for r in touched:
                    crawled_pairs.add((r["schema_name"], r["table_name"]))
            for r in (*batch, *touched):
                if r.get("object_type") == VIEW:
                    crawled_view_pairs.add((r["schema_name"], r["table_name"]))
            if done_schemas:
                completed_schemas.update(done_schemas)
            total_skipped += skipped
            await run_repo.update_status(
                crawl_run_id,
                status="running",
                tables_crawled=total_crawled + total_touched,
                tables_skipped=total_skipped,
            )
            await session.commit()  # commit mỗi batch → progress visible

        # Cleanup stale rows (bảng bị drop ở nguồn). Oracle: chỉ trong các
        # schema crawl thành công lần này. Non-Oracle: completed_schemas rỗng
        # → cờ None → fallback global delete (hành vi cũ).
        scope = (
            sorted(completed_schemas)
            if conn.db_type == "oracle"
            else None
        )
        stale = await cache_repo.delete_stale(
            connection_id, before=started, only_schemas=scope,
            keep_views=not include_views(conn),
        )

        # [2026-05-28 Layer 4] Diff: bảng có trong crawl lần này mà KHÔNG có
        # trong snapshot trước crawl = bảng mới ở nguồn. Notify, KHÔNG auto-add.
        # Skip diff entirely if snapshot failed — avoids false-positive storm
        # where every crawled table looks "new".
        new_pairs = (
            sorted(crawled_pairs - existing_pairs) if snapshot_ok else []
        )
        # The first crawl that lists views is a baseline: thousands of
        # existing views (BSS 9,083) are not "new tables" to add to a
        # pipeline. A few views looked up by name before the connection
        # turned `include_views` on do not make it a regular crawl.
        if cached_views * 20 < len(crawled_view_pairs):
            logger.info(
                "catalog_crawl_view_baseline",
                connection_id=str(connection_id),
                views=len(crawled_view_pairs), cached_before=cached_views,
            )
            new_pairs = [p for p in new_pairs if p not in crawled_view_pairs]
        if new_pairs and notify:
            try:
                await _emit_new_tables_notification(
                    session,
                    connection=conn,
                    new_pairs=new_pairs,
                    crawl_run_id=crawl_run_id,
                    view_pairs=crawled_view_pairs,
                )
            except Exception as exc:  # noqa: BLE001 — never block crawl on notif
                logger.warning(
                    "catalog_new_tables_notify_failed",
                    connection_id=str(connection_id),
                    error=str(exc),
                )

        # [2026-06-04 Mức 1] Notify khi có thay đổi cột ở bảng đã có. Tách
        # khỏi new_pairs vì action operator khác (review pipeline mapping,
        # không phải "add to pipeline"). Fail-soft như khối ở trên.
        if schema_changes and notify:
            try:
                await _emit_schema_changed_notification(
                    session,
                    connection=conn,
                    changes=schema_changes,
                    crawl_run_id=crawl_run_id,
                )
            except Exception as exc:  # noqa: BLE001
                logger.warning(
                    "catalog_schema_change_notify_failed",
                    connection_id=str(connection_id),
                    error=str(exc),
                )

        await run_repo.update_status(
            crawl_run_id,
            status="success",
            tables_crawled=total_crawled + total_touched,
            tables_skipped=total_skipped,
            finished=True,
        )
        await session.commit()
        logger.info(
            "catalog_crawl_done",
            connection_id=str(connection_id),
            crawled=total_crawled,
            touched=total_touched,
            skipped=total_skipped,
            stale_removed=stale,
            completed_schemas=len(completed_schemas),
        )

        # [2026-06-17] Auto-mark heavy nếu vượt ngưỡng. Idempotent + 1 chiều:
        # chỉ set khi admin CHƯA có key `auto_crawl_disabled` trong crawl_filter
        # (kể cả explicit False — admin override luôn thắng). Fail-soft.
        try:
            visible = total_crawled + total_touched
            if visible >= HEAVY_TABLE_THRESHOLD:
                marked = await conn_repo.mark_heavy_if_unset(connection_id)
                if marked:
                    await session.commit()
                    logger.info(
                        "catalog_auto_marked_heavy",
                        connection_id=str(connection_id),
                        visible_tables=visible,
                        threshold=HEAVY_TABLE_THRESHOLD,
                    )
        except Exception as exc:  # noqa: BLE001 — never block crawl result
            logger.warning(
                "catalog_auto_mark_heavy_failed",
                connection_id=str(connection_id),
                error=str(exc),
            )

        return {
            "tables_crawled": total_crawled + total_touched,
            "tables_full_fetched": total_crawled,
            "tables_touched": total_touched,
            "tables_skipped": total_skipped,
            "stale_removed": stale,
            "new_tables": [f"{s}.{t}" for s, t in new_pairs],
            "schema_changed_tables": [
                f"{c.schema_name}.{c.table_name}" for c in schema_changes
            ],
        }
    except Exception as e:
        await session.rollback()
        await run_repo.update_status(
            crawl_run_id,
            status="failed",
            error_message=str(e)[:1000],
            finished=True,
        )
        await session.commit()
        logger.exception(
            "catalog_crawl_failed",
            connection_id=str(connection_id),
            error=str(e),
        )
        raise


async def _emit_new_tables_notification(
    session: AsyncSession,
    *,
    connection,
    new_pairs: list[tuple[str, str]],
    crawl_run_id: UUID,
    view_pairs: set[tuple[str, str]] = frozenset(),
) -> None:
    """[2026-05-28 Layer 4] Notify admin/de khi crawl phát hiện bảng mới.

    Decision (2026-05-28): KHÔNG tự thêm bảng vào pipeline đang chạy — an
    toàn tuyệt đối cho hệ thống production. Operator click thông báo để
    mở UI confirm-add. Dùng event_type "SCHEMA_CHANGE" (đã có matrix sẵn ở
    migration 016) + metadata.kind="new_tables_detected" để FE distinguish.
    """
    from app.modules.audit.event_catalog import CATALOG_NEW_TABLES_DETECTED
    from app.modules.audit.schemas import CreateAuditLog
    from app.modules.audit.service import AuditService
    from app.modules.notifications.emit import emit_event
    from app.modules.notifications.schemas import NotificationEvent

    sample = [f"{s}.{t}" for s, t in new_pairs[:5]]
    extra = max(0, len(new_pairs) - len(sample))
    new_views = sum(1 for p in new_pairs if p in view_pairs)
    noun = "bảng/view" if new_views else "bảng"
    title = (
        f"Phát hiện {len(new_pairs)} {noun} mới ở connection "
        f"'{connection.name}'"
        + (f" ({new_views} view)" if new_views else "")
    )
    body_lines = [", ".join(sample)]
    if extra:
        body_lines.append(f"... và {extra} bảng khác.")
    body_lines.append(
        "Bấm để mở hộp thoại thêm bảng vào pipeline. "
        "Hệ thống KHÔNG tự thêm để tránh thay đổi scope ngầm."
    )

    event = NotificationEvent(
        event_type="SCHEMA_CHANGE",
        severity="info",
        resource_type="connection",
        resource_id=str(connection.id),
        resource_name=connection.name,
        title=title,
        body=" ".join(body_lines),
        # [2026-05-28] action_url=None on purpose. FE NotificationBell intercepts
        # clicks where event_metadata.kind == "new_tables_detected" and opens
        # AddNewTablesDialog INLINE (no navigation) — operator stays on current
        # page. Falling back to a link would force a Connections-page detour
        # which is the wrong context for a "add to pipeline" action.
        action_url=None,
        event_metadata={
            "kind": "new_tables_detected",
            "connection_id": str(connection.id),
            "connection_name": connection.name,
            "crawl_run_id": str(crawl_run_id),
            # object_type lets the add-to-pipeline dialog label views.
            "new_tables": [
                {
                    "schema": s, "table": t,
                    "object_type": VIEW if (s, t) in view_pairs else "TABLE",
                }
                for s, t in new_pairs
            ],
            "count": len(new_pairs),
        },
    )
    await emit_event(session, event)

    # Audit row — TT09 trail: ai/khi nào phát hiện bảng mới ở nguồn.
    try:
        audit = AuditService(session)
        await audit.log(
            CreateAuditLog(
                event_type=CATALOG_NEW_TABLES_DETECTED.event_type,
                severity=CATALOG_NEW_TABLES_DETECTED.default_severity,
                resource_type="connection",
                resource_id=str(connection.id),
                resource_name=connection.name,
                metadata={
                    "crawl_run_id": str(crawl_run_id),
                    "new_tables": [f"{s}.{t}" for s, t in new_pairs],
                    "count": len(new_pairs),
                },
            )
        )
    except Exception as exc:  # noqa: BLE001 — audit must never block flow
        logger.warning(
            "catalog_new_tables_audit_failed",
            connection_id=str(connection.id),
            error=str(exc),
        )


async def _emit_schema_changed_notification(
    session: AsyncSession,
    *,
    connection,
    changes: list[SchemaChangeRecord],
    crawl_run_id: UUID,
) -> None:
    """[2026-06-04 Mức 1] Notify khi crawl phát hiện cột add/drop/đổi kiểu.

    Một notification GỘP per connection (không spam mỗi bảng 1 cái). FE đọc
    `event_metadata.changes` để render diff chi tiết. Reuse SCHEMA_CHANGE
    event_type (đã có subscription_matrix sẵn từ migration 016) + kind mới
    để FE distinguish với "new_tables_detected".
    """
    from app.modules.audit.event_catalog import CATALOG_SCHEMA_CHANGED
    from app.modules.audit.schemas import CreateAuditLog
    from app.modules.audit.service import AuditService
    from app.modules.notifications.emit import emit_event
    from app.modules.notifications.schemas import NotificationEvent

    # [AUDIT 2026-06-04] Cap payload: rất hiếm crawl ra > MAX_PAYLOAD_TABLES
    # bảng đổi cùng lúc (1000 bảng × 10 cột = ~1.6MB JSONB → chậm WS broadcast,
    # email format có thể vỡ). Cap về top N sorted theo độ rủi ro (removed +
    # modified trước); operator vẫn thấy tổng count đúng trong title/body.
    MAX_PAYLOAD_TABLES = 50
    truncated_count = max(0, len(changes) - MAX_PAYLOAD_TABLES)
    if truncated_count:
        changes_sorted = sorted(
            changes,
            key=lambda c: (
                len(c.diff["removed"]) * 2 + len(c.diff["modified"]),
                c.schema_name,
                c.table_name,
            ),
            reverse=True,
        )
        changes_for_payload = changes_sorted[:MAX_PAYLOAD_TABLES]
    else:
        changes_for_payload = list(changes)

    # Aggregate counts cho title/body — đếm trên TẤT CẢ changes (không
    # chỉ phần đã truncate) để operator thấy quy mô thực.
    total_added = sum(len(c.diff["added"]) for c in changes)
    total_removed = sum(len(c.diff["removed"]) for c in changes)
    total_modified = sum(len(c.diff["modified"]) for c in changes)

    # [AUDIT 2026-06-04] Breaking-add: cột mới có nullable=False mà không có
    # default sẽ phá insert downstream. Flag để escalate severity.
    has_breaking_add = any(
        any(not bool(col.get("nullable", True)) for col in c.diff["added"])
        for c in changes
    )

    title = (
        f"Phát hiện thay đổi cấu trúc cột ở {len(changes)} bảng "
        f"(connection '{connection.name}')"
    )
    summary_parts: list[str] = []
    if total_added:
        summary_parts.append(f"+{total_added} cột mới")
    if total_removed:
        summary_parts.append(f"−{total_removed} cột bị xóa")
    if total_modified:
        summary_parts.append(f"~{total_modified} cột đổi kiểu/nullable")
    summary = ", ".join(summary_parts) or "không đổi"

    sample = [f"{c.schema_name}.{c.table_name}" for c in changes[:5]]
    extra = max(0, len(changes) - len(sample))
    body_lines = [summary + ".", "Bảng: " + ", ".join(sample)]
    if extra:
        body_lines.append(f"... và {extra} bảng khác.")
    if truncated_count:
        body_lines.append(
            f"(Hiển thị chi tiết {MAX_PAYLOAD_TABLES}/{len(changes)} bảng — "
            f"phần còn lại xem trong audit log.)"
        )
    body_lines.append("Bấm để xem chi tiết diff và kiểm tra pipeline.")

    # severity:
    #   warning — removed/modified, hoặc add NOT NULL không default (breaking).
    #   info    — chỉ add nullable column (an toàn cho insert downstream).
    severity = (
        "warning"
        if (total_removed or total_modified or has_breaking_add)
        else "info"
    )

    event = NotificationEvent(
        event_type="SCHEMA_CHANGE",
        severity=severity,
        resource_type="connection",
        resource_id=str(connection.id),
        resource_name=connection.name,
        title=title,
        body=" ".join(body_lines),
        action_url=None,  # FE intercept theo kind, hiện dialog/expander
        event_metadata={
            "kind": "schema_columns_changed",
            "connection_id": str(connection.id),
            "connection_name": connection.name,
            "crawl_run_id": str(crawl_run_id),
            "count": len(changes),
            "truncated": truncated_count,
            "totals": {
                "added": total_added,
                "removed": total_removed,
                "modified": total_modified,
            },
            "has_breaking_add": has_breaking_add,
            "changes": [
                {
                    "schema": c.schema_name,
                    "table": c.table_name,
                    "added": c.diff["added"],
                    "removed": c.diff["removed"],
                    "modified": c.diff["modified"],
                }
                for c in changes_for_payload
            ],
        },
    )
    await emit_event(session, event)

    try:
        audit = AuditService(session)
        await audit.log(
            CreateAuditLog(
                event_type=CATALOG_SCHEMA_CHANGED.event_type,
                severity=CATALOG_SCHEMA_CHANGED.default_severity,
                resource_type="connection",
                resource_id=str(connection.id),
                resource_name=connection.name,
                metadata={
                    "crawl_run_id": str(crawl_run_id),
                    "count": len(changes),
                    "added": total_added,
                    "removed": total_removed,
                    "modified": total_modified,
                    "tables": [
                        f"{c.schema_name}.{c.table_name}" for c in changes
                    ],
                },
            )
        )
    except Exception as exc:  # noqa: BLE001 — audit must never block flow
        logger.warning(
            "catalog_schema_change_audit_failed",
            connection_id=str(connection.id),
            error=str(exc),
        )


async def preview_pattern(
    cache_repo: SourceTableCacheRepository,
    *,
    connection_id: UUID,
    schema: str,
    pattern: str,
    exclude: list[str],
    sample_size: int = 20,
) -> dict:
    """Lazy expand pattern (D-033) — UI preview "matches: N tables"."""
    if not pattern:
        raise ValidationException("pattern không được rỗng")
    matched = await cache_repo.match_pattern(
        connection_id,
        schema=schema,
        pattern=pattern,
        exclude=exclude,
    )
    samples = [t.table_name for t in matched[:sample_size]]
    return {
        "schema_name": schema,
        "pattern": pattern,
        "exclude": exclude,
        "matched_count": len(matched),
        "matched_samples": samples,
    }
