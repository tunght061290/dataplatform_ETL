"""Source metadata catalog repositories — Phase 3.6 (D-032, D-035).

DB queries ONLY. Business logic + crawl orchestration ở service layer.
"""
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID

from sqlalchemy import BigInteger, String, case, and_, delete, func, or_, select, tuple_, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.catalog import CatalogCrawlRun, SourceTableCache
from app.services.catalog_schema_diff import (
    SchemaDiff,
    compute_fingerprint,
    diff_columns,
    diff_is_empty,
)


def without_nul(value: Any) -> Any:
    """Drop NUL characters, which a Postgres JSONB/text value cannot hold.

    One Oracle dictionary value carrying chr(0) (a VARCHAR2 LOW_VALUE, a
    comment) failed the whole crawl of that connection, every 6 hours (db60,
    from 29/09 until 30/09).
    """
    if isinstance(value, str):
        return value.replace("\x00", "")
    if isinstance(value, list):
        return [without_nul(v) for v in value]
    if isinstance(value, dict):
        return {k: without_nul(v) for k, v in value.items()}
    return value


@dataclass
class SchemaChangeRecord:
    """1 bảng có thay đổi cấu trúc cột giữa lần crawl trước và lần này.

    Dùng bởi `run_crawl_job` để emit SCHEMA_CHANGE notification kèm chi tiết
    diff. Field `is_first_capture=True` ⇔ row chưa từng có fingerprint
    (legacy hoặc bảng vừa được tạo trong cùng crawl) — UI suppress vì chưa
    có baseline để so."""

    schema_name: str
    table_name: str
    diff: SchemaDiff
    is_first_capture: bool = False


@dataclass
class UpsertBatchResult:
    upserted: int
    changes: list[SchemaChangeRecord] = field(default_factory=list)


def _escape_like(s: str) -> str:
    """[SEC 2026-06-02] Escape ký tự đặc biệt của SQL LIKE/ILIKE (`\\`, `%`, `_`)
    để input user được match LITERAL. Dùng kèm `escape="\\"` trong .ilike().
    Trước đây search `user_` khớp cả `users` (dấu `_` thành wildcard 1 ký tự)."""
    return s.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _layout_signature(columns: list[dict[str, Any]] | None) -> tuple:
    """Physical read-layout flags are operational metadata, not schema drift.

    They intentionally stay outside the schema fingerprint/notifications, but
    a crawler must still rewrite JSONB when it learns a partition or index key.
    """
    return tuple(
        sorted(
            (
                str(column.get("name", "")),
                bool(column.get("is_indexed")),
                bool(column.get("is_partition_key")),
                column.get("index_health", "unknown"),
                str(column.get("num_distinct")),
                str(column.get("num_nulls")),
                str(column.get("low_value")),
                str(column.get("high_value")),
            )
            for column in (columns or [])
        )
    )


class SourceTableCacheRepository:
    def __init__(self, session: AsyncSession):
        self.session = session

    async def list_schemas(self, connection_id: UUID) -> list[str]:
        """Distinct schemas đã được crawl. Cho UI tree picker."""
        result = await self.session.execute(
            select(SourceTableCache.schema_name)
            .where(SourceTableCache.connection_id == connection_id)
            .distinct()
            .order_by(SourceTableCache.schema_name)
        )
        return [s for (s,) in result.all()]

    async def list_paginated(
        self,
        connection_id: UUID,
        *,
        schema: str | None = None,
        search: str | None = None,
        object_type: str | None = None,
        skip: int = 0,
        limit: int = 100,
    ) -> tuple[list[SourceTableCache], int]:
        where = [SourceTableCache.connection_id == connection_id]
        if schema:
            where.append(SourceTableCache.schema_name == schema)
        if object_type:
            where.append(SourceTableCache.object_type == object_type)
        if search:
            # ILIKE — UI server-side search, KHÔNG hit source DB (D-032).
            # [SEC 2026-06-02] escape %/_ trong input → match literal.
            esc = _escape_like(search)
            where.append(
                SourceTableCache.table_name.ilike(f"%{esc}%", escape="\\")
            )

        total_q = await self.session.execute(
            select(func.count()).select_from(SourceTableCache).where(*where)
        )
        total = int(total_q.scalar_one() or 0)

        rows_q = await self.session.execute(
            select(SourceTableCache)
            .where(*where)
            .order_by(SourceTableCache.schema_name, SourceTableCache.table_name)
            .offset(skip)
            .limit(limit)
        )
        return list(rows_q.scalars().all()), total

    async def list_by_pairs(
        self,
        connection_id: UUID,
        pairs: Sequence[tuple[str | None, str]],
    ) -> list[SourceTableCache]:
        """Fetch exact schema/table pairs without a connection-wide row cap.

        Incremental detection receives at most 500 explicit tables.  Reading
        the first N rows of a large source cache is incorrect because selected
        tables later in sort order (for example BSS.TINHCUOC) disappear
        behind that cap and are reported as not crawled.
        """
        if not pairs:
            return []

        non_null_pairs = [(schema, table) for schema, table in pairs if schema is not None]
        null_schema_tables = [table for schema, table in pairs if schema is None]
        pair_predicates = []
        if non_null_pairs:
            pair_predicates.append(
                tuple_(
                    SourceTableCache.schema_name,
                    SourceTableCache.table_name,
                ).in_(non_null_pairs)
            )
        if null_schema_tables:
            pair_predicates.append(
                and_(
                    SourceTableCache.schema_name.is_(None),
                    SourceTableCache.table_name.in_(null_schema_tables),
                )
            )

        result = await self.session.execute(
            select(SourceTableCache).where(
                SourceTableCache.connection_id == connection_id,
                or_(*pair_predicates),
            )
        )
        return list(result.scalars().all())

    async def match_pattern(
        self,
        connection_id: UUID,
        *,
        schema: str,
        pattern: str,
        exclude: Sequence[str] = (),
    ) -> list[SourceTableCache]:
        """Expand glob pattern (lazy, D-033). KHÔNG hit source DB.

        Pattern dùng SQL LIKE: `fact_*` → `fact_%`. Exclude tương tự.

        [SEC 2026-06-02] Glob semantics: CHỈ `*`/`?` là wildcard; `%`/`_`/`\\`
        literal trong pattern phải escape TRƯỚC khi đổi glob→LIKE, nếu không
        `user_` (glob literal) bị dịch thành LIKE `user_` (khớp `users`).
        """

        def _glob_to_like(p: str) -> str:
            return _escape_like(p).replace("*", "%").replace("?", "_")

        like = _glob_to_like(pattern)
        where = [
            SourceTableCache.connection_id == connection_id,
            SourceTableCache.schema_name == schema,
            SourceTableCache.table_name.ilike(like, escape="\\"),
        ]
        for ex in exclude:
            ex_like = _glob_to_like(ex)
            where.append(~SourceTableCache.table_name.ilike(ex_like, escape="\\"))

        result = await self.session.execute(
            select(SourceTableCache)
            .where(*where)
            .order_by(SourceTableCache.table_name)
        )
        return list(result.scalars().all())

    async def upsert_batch(
        self,
        connection_id: UUID,
        rows: list[dict],
    ) -> UpsertBatchResult:
        """Bulk upsert (insert ... on conflict) — Dagster crawl_job dùng.

        `rows`: list of dict {schema_name, table_name, row_count_est,
        size_bytes_est, columns}.

        [2026-06-04 Mức 1] So fingerprint cũ vs mới CHO MỖI ROW trước upsert:
        - match  → chỉ bump last_crawled_at (skip JSONB write + diff).
        - khác   → ghi đè columns + fingerprint mới; ghi nhận diff vào
          `result.changes` để service emit notification.
        - row mới (lần đầu thấy) → upsert bình thường, KHÔNG ghi vào changes
          (bảng-mới đã có notification riêng ở run_crawl_job).
        - legacy row (fingerprint NULL) → first capture, KHÔNG emit diff
          (chưa có baseline) nhưng vẫn ghi fingerprint mới.

        Trả `UpsertBatchResult(upserted=..., changes=[...])`.
        """
        if not rows:
            return UpsertBatchResult(upserted=0)

        now = datetime.now(timezone.utc)

        # [AUDIT 2026-06-04] Defensive dedup theo (schema, table) — giữ
        # occurrence cuối cùng. Crawler hiện tại KHÔNG sinh trùng nhưng
        # pg_insert ON CONFLICT DO UPDATE sẽ raise "cannot affect row a
        # second time" nếu lỡ có trùng, gây fail nguyên batch.
        deduped: dict[tuple[str, str], dict] = {}
        for r in rows:
            deduped[(r["schema_name"], r["table_name"])] = r
        rows = list(deduped.values())

        # Snapshot existing rows for the (schema, table) pairs in batch.
        keys = list(deduped.keys())
        existing_q = await self.session.execute(
            select(
                SourceTableCache.schema_name,
                SourceTableCache.table_name,
                SourceTableCache.schema_fingerprint,
                SourceTableCache.columns,
                SourceTableCache.oracle_partition_metadata_loaded,
            ).where(
                SourceTableCache.connection_id == connection_id,
                tuple_(
                    SourceTableCache.schema_name,
                    SourceTableCache.table_name,
                ).in_(keys),
            )
        )
        existing_map: dict[
            tuple[str, str], tuple[str | None, list[dict[str, Any]], bool]
        ] = {
            (s, t): (fp, cols or [], bool(part_loaded))
            for s, t, fp, cols, part_loaded in existing_q.all()
        }

        full_upsert_payload: list[dict[str, Any]] = []
        touch_only_rows: list[dict] = []
        changes: list[SchemaChangeRecord] = []

        for r in rows:
            schema_name = r["schema_name"]
            table_name = r["table_name"]
            new_cols = without_nul(r.get("columns", []) or [])
            new_fp = compute_fingerprint(new_cols)
            prev = existing_map.get((schema_name, table_name))

            # Statistics are deliberately outside the fingerprint: a nightly
            # gather must not look like schema drift. The cost is that a row
            # cached before the planner existed would stay on the touch-only
            # path forever and never learn them, so a cache that is missing
            # the key entirely still earns one full write.
            stats_missing = bool(new_cols) and (
                prev is not None
                and not any("num_distinct" in c for c in prev[1])
                and any("num_distinct" in c for c in new_cols)
            )
            if (
                prev is not None
                and prev[0] == new_fp
                and _layout_signature(prev[1]) == _layout_signature(new_cols)
                and not stats_missing
                and "partition_strategy" not in r
                and (
                    not r.get("oracle_partition_metadata_loaded")
                    or prev[2]
                )
            ):
                # Columns giống hệt → không ghi JSONB/fingerprint. NHƯNG vẫn
                # phải bump last_ddl_at + stats: nếu không, baseline DDL không
                # được set (NULL → mismatch mãi → full-fetch loop vô hạn).
                touch_only_rows.append({
                    "schema_name": schema_name,
                    "table_name": table_name,
                    "row_count_est": r.get("row_count_est"),
                    "size_bytes_est": r.get("size_bytes_est"),
                    "last_ddl_at": r.get("last_ddl_at"),
                    "object_type": r.get("object_type", "TABLE"),
                    "source_object_id": r.get("source_object_id"),
                    "source_object_status": r.get("source_object_status"),
                })
                continue

            full_upsert_payload.append({
                "connection_id": connection_id,
                "schema_name": schema_name,
                "table_name": table_name,
                "row_count_est": r.get("row_count_est"),
                "size_bytes_est": r.get("size_bytes_est"),
                "columns": new_cols,
                "schema_fingerprint": new_fp,
                "last_crawled_at": now,
                "last_ddl_at": r.get("last_ddl_at"),
                "oracle_partition_metadata_loaded": bool(
                    r.get("oracle_partition_metadata_loaded", False)
                ),
                "partition_strategy": r.get("partition_strategy"),
                "partition_count": r.get("partition_count"),
                "object_type": r.get("object_type", "TABLE"),
                "source_object_id": r.get("source_object_id"),
                "source_object_status": r.get("source_object_status"),
            })

            if prev is not None:
                old_fp, old_cols, _old_partition_loaded = prev
                d = diff_columns(old_cols, new_cols)
                if not diff_is_empty(d):
                    changes.append(SchemaChangeRecord(
                        schema_name=schema_name,
                        table_name=table_name,
                        diff=d,
                        is_first_capture=(old_fp is None),
                    ))

        if full_upsert_payload:
            stmt = pg_insert(SourceTableCache).values(full_upsert_payload)
            stmt = stmt.on_conflict_do_update(
                constraint="uq_source_table_cache",
                set_={
                    "row_count_est": stmt.excluded.row_count_est,
                    "size_bytes_est": stmt.excluded.size_bytes_est,
                    "columns": stmt.excluded.columns,
                    "schema_fingerprint": stmt.excluded.schema_fingerprint,
                    "last_crawled_at": stmt.excluded.last_crawled_at,
                    "last_ddl_at": stmt.excluded.last_ddl_at,
                    "oracle_partition_metadata_loaded": (
                        stmt.excluded.oracle_partition_metadata_loaded
                    ),
                    "partition_strategy": stmt.excluded.partition_strategy,
                    "partition_count": stmt.excluded.partition_count,
                    "object_type": stmt.excluded.object_type,
                    # The table crawl does not read OBJECT_ID/STATUS; keep what
                    # the batch drift guard recorded instead of nulling it.
                    "source_object_id": func.coalesce(
                        stmt.excluded.source_object_id,
                        SourceTableCache.source_object_id,
                    ),
                    "source_object_status": func.coalesce(
                        stmt.excluded.source_object_status,
                        SourceTableCache.source_object_status,
                    ),
                },
            )
            await self.session.execute(stmt)

        touched_n = 0
        if touch_only_rows:
            # Bump last_crawled_at + stats + last_ddl_at (tránh delete_stale xóa
            # nhầm + lập baseline DDL). Reuse VALUES-join, không ghi columns.
            touched_n = await self.touch_pairs_with_stats(
                connection_id, touch_only_rows,
            )

        await self.session.flush()
        return UpsertBatchResult(
            upserted=len(full_upsert_payload) + touched_n,
            changes=changes,
        )

    async def delete_stale(
        self, connection_id: UUID, before: datetime,
        only_schemas: Sequence[str] | None = None,
        keep_views: bool = False,
    ) -> int:
        """Xóa rows không còn ở nguồn (last_crawled_at < threshold).

        Crawler set `before = run.started_at` → rows không touch trong lần
        crawl này = bảng bị drop ở nguồn → xóa khỏi cache.

        `only_schemas` (Oracle per-schema): chỉ xóa trong các schema crawl
        thành công lần này. Schema bị skip (timeout/error) sẽ KHÔNG có entry
        đụng tới cache của nó → cache giữ nguyên thay vì bị wipe nhầm.

        `keep_views`: the crawl did not list views (connection without
        `include_views`), so a view row — e.g. one looked up by name — is not
        evidence of a drop and stays.
        """
        where_clauses = [
            SourceTableCache.connection_id == connection_id,
            SourceTableCache.last_crawled_at < before,
        ]
        if keep_views:
            where_clauses.append(SourceTableCache.object_type != "VIEW")
        if only_schemas is not None:
            if not only_schemas:
                return 0  # rỗng → không xóa gì
            where_clauses.append(SourceTableCache.schema_name.in_(only_schemas))
        result = await self.session.execute(
            delete(SourceTableCache).where(*where_clauses)
        )
        return result.rowcount or 0

    async def get_ddl_map(
        self, connection_id: UUID,
    ) -> dict[tuple[str, str], datetime | None]:
        """[2026-06-11] Load (schema, table) → last_ddl_at cho 1 connection.

        Crawler Oracle dùng để diff trước khi quyết định fetch ALL_TAB_COLUMNS
        (heavy) — bảng có ddl khớp cache → bỏ qua, chỉ touch row_count + ts.

        Single query, server-side cursor không cần thiết: 491k rows × ~50B
        ≈ 30MB trong Python dict — chấp nhận được cho process worker.
        """
        result = await self.session.execute(
            select(
                SourceTableCache.schema_name,
                SourceTableCache.table_name,
                case(
                    (SourceTableCache.partition_strategy.is_(None), None),
                    (SourceTableCache.last_crawled_at < datetime.now(timezone.utc) - timedelta(hours=24), None),
                    else_=SourceTableCache.last_ddl_at,
                ),
            ).where(SourceTableCache.connection_id == connection_id)
        )
        return {(s, t): ddl for s, t, ddl in result.all()}

    async def touch_pairs_with_stats(
        self,
        connection_id: UUID,
        rows: Sequence[dict],
    ) -> int:
        """[2026-06-11] Touch-only batch CHO bảng có DDL không đổi.

        `rows`: list of {schema_name, table_name, row_count_est, size_bytes_est,
        last_ddl_at}. Cập nhật last_crawled_at=NOW() + stats từ probe + lập
        baseline last_ddl_at; KHÔNG ghi columns JSONB (giống hệt — fingerprint
        không đổi).

        Pattern: executemany với bindparam — asyncpg prepared statement, type
        suy từ Column model (tránh VALUES text-inference → bigint mismatch).
        Một execute, N param sets — nhanh cho cả 491k bảng (CCBS).
        """
        if not rows:
            return 0
        from sqlalchemy import bindparam

        now = datetime.now(timezone.utc)
        tbl = SourceTableCache.__table__
        # Core table update (KHÔNG dùng ORM entity) → executemany với list
        # params thành plain prepared-statement, tránh ORM "bulk update by PK".
        stmt = (
            tbl.update()
            .where(
                tbl.c.connection_id == bindparam("b_cid"),
                tbl.c.schema_name == bindparam("b_schema"),
                tbl.c.table_name == bindparam("b_table"),
            )
            .values(
                last_crawled_at=bindparam("b_lca"),
                row_count_est=bindparam("b_rc"),
                size_bytes_est=bindparam("b_sb"),
                last_ddl_at=bindparam("b_ddl"),
                object_type=bindparam("b_ot"),
                source_object_id=func.coalesce(
                    bindparam("b_oid", type_=BigInteger), tbl.c.source_object_id,
                ),
                source_object_status=func.coalesce(
                    bindparam("b_ost", type_=String(16)), tbl.c.source_object_status,
                ),
            )
        )
        params = [
            {
                "b_cid": connection_id,
                "b_schema": r["schema_name"],
                "b_table": r["table_name"],
                "b_lca": now,
                "b_rc": r.get("row_count_est"),
                "b_sb": r.get("size_bytes_est"),
                "b_ddl": r.get("last_ddl_at"),
                "b_ot": r.get("object_type", "TABLE"),
                "b_oid": r.get("source_object_id"),
                "b_ost": r.get("source_object_status"),
            }
            for r in rows
        ]
        # executemany: rowcount không tin cậy với asyncpg → trả len(params)
        # (mỗi param khớp tối đa 1 row qua composite key unique).
        await self.session.execute(stmt, params)
        # Index health changes independently of TABLE DDL. Refresh only the
        # small physical-layout flags from this crawl, preserving column types.
        await self.apply_index_health(connection_id, {
            (r["schema_name"], r["table_name"]): r for r in rows if "index_health" in r
        })
        await self.session.flush()
        return len(params)

    async def apply_index_health(
        self, connection_id: UUID, refresh: dict[tuple[str, str], dict],
    ) -> None:
        """Write `{(schema, table): {index_columns, index_health,
        index_checked_at}}` into the cached columns' layout flags only."""
        now = datetime.now(timezone.utc)
        tbl = SourceTableCache.__table__
        from sqlalchemy import bindparam

        keys = list(refresh)
        for start in range(0, len(keys), 500):
            cached = (await self.session.execute(select(
                tbl.c.id, tbl.c.schema_name, tbl.c.table_name, tbl.c.columns,
            ).where(tbl.c.connection_id == connection_id,
                    tuple_(tbl.c.schema_name, tbl.c.table_name).in_(keys[start:start + 500])))).all()
            changes = []
            for ident, schema, table, columns in cached:
                info = refresh[(schema, table)]
                indexed = set(info["index_columns"])
                updated = [{**col, "is_indexed": col.get("name") in indexed,
                            "index_health": info["index_health"],
                            "index_checked_at": info["index_checked_at"]} for col in columns or []]
                if not updated:
                    continue
                try:
                    checked = datetime.fromisoformat(columns[0].get("index_checked_at", ""))
                    recent = timedelta(0) <= now - checked < timedelta(hours=12)
                except (ValueError, TypeError):
                    recent = False
                # Avoid rewriting every column JSONB on frequent crawls merely
                # to advance a timestamp. Health changes still apply immediately.
                if recent and _layout_signature(columns) == _layout_signature(updated):
                    continue
                changes.append({"index_row_id": ident, "index_columns_json": updated})
            if changes:
                await self.session.execute(tbl.update().where(tbl.c.id == bindparam("index_row_id"))
                    .values(columns=bindparam("index_columns_json")), changes)

    async def count_for_connection(self, connection_id: UUID) -> int:
        result = await self.session.execute(
            select(func.count())
            .select_from(SourceTableCache)
            .where(SourceTableCache.connection_id == connection_id)
        )
        return int(result.scalar_one() or 0)

    async def get_max_last_crawled_at(
        self, connection_id: UUID
    ) -> datetime | None:
        """[2026-05-28 lazy refresh] Trả về thời điểm crawl gần nhất của bất
        kỳ bảng nào trong cache (max last_crawled_at). NULL nếu cache rỗng.
        FE dùng để hiện "Cập nhật N phút trước" + quyết định auto-refresh.
        """
        result = await self.session.execute(
            select(func.max(SourceTableCache.last_crawled_at)).where(
                SourceTableCache.connection_id == connection_id
            )
        )
        return result.scalar_one_or_none()

    async def count_views(self, connection_id: UUID) -> int:
        result = await self.session.execute(
            select(func.count()).select_from(SourceTableCache).where(
                SourceTableCache.connection_id == connection_id,
                SourceTableCache.object_type == "VIEW",
            )
        )
        return int(result.scalar_one() or 0)

    async def list_all_table_pairs(
        self, connection_id: UUID
    ) -> list[tuple[str, str]]:
        """[2026-05-28 Layer 4] Trả về toàn bộ (schema, table) cho 1 connection.

        Dùng để snapshot trước crawl + diff với crawl_pairs sau crawl, tìm
        bảng mới ở nguồn mà chưa từng có trong cache → emit notification.
        """
        result = await self.session.execute(
            select(
                SourceTableCache.schema_name, SourceTableCache.table_name
            ).where(SourceTableCache.connection_id == connection_id)
        )
        return [(s, t) for s, t in result.all()]

    async def list_by_pairs(
        self,
        connection_id: UUID,
        pairs: Sequence[tuple[str, str]],
    ) -> list[SourceTableCache]:
        """Fetch full rows (incl. columns JSONB) for the given (schema,
        table) pairs of one connection. Used by source_om_sync after a
        crawl succeeds to push exactly what was just crawled — nothing
        older, nothing broader. Empty pairs → empty list.
        """
        if not pairs:
            return []
        # Postgres tuple IN + parameter binding gets messy across drivers;
        # since the pair count is bounded by the crawl budget (usually
        # ≤ 500 per pass) an OR-chain is both simple and index-friendly
        # given the uq_source_table_cache constraint.
        from sqlalchemy import and_, or_

        result = await self.session.execute(
            select(SourceTableCache)
            .where(
                SourceTableCache.connection_id == connection_id,
                or_(
                    *(
                        and_(
                            SourceTableCache.schema_name == s,
                            SourceTableCache.table_name == t,
                        )
                        for s, t in pairs
                    )
                ),
            )
            .order_by(
                SourceTableCache.schema_name, SourceTableCache.table_name,
            )
        )
        return list(result.scalars().all())

    async def list_table_names_in_schemas(
        self,
        connection_id: UUID,
        schemas: Sequence[str],
    ) -> list[tuple[str, str]]:
        """[2026-05-28 auto-add new tables] Trả về (schema, table) cho mọi
        bảng đã crawl thuộc các schema được liệt kê. Dùng cho
        BatchDriftService.detect_new_tables_in_schema() so sánh với
        pipeline_tables hiện có.
        """
        if not schemas:
            return []
        result = await self.session.execute(
            select(
                SourceTableCache.schema_name, SourceTableCache.table_name
            ).where(
                SourceTableCache.connection_id == connection_id,
                SourceTableCache.schema_name.in_(list(schemas)),
            )
        )
        return [(s, t) for s, t in result.all()]


class CatalogCrawlRunRepository:
    def __init__(self, session: AsyncSession):
        self.session = session

    async def create(self, run: CatalogCrawlRun) -> CatalogCrawlRun:
        self.session.add(run)
        await self.session.flush()
        await self.session.refresh(run)
        return run

    async def get_by_id(self, run_id: UUID) -> CatalogCrawlRun | None:
        result = await self.session.execute(
            select(CatalogCrawlRun).where(CatalogCrawlRun.id == run_id)
        )
        return result.scalar_one_or_none()

    async def expire_stale_pending(
        self, connection_id: UUID, *, max_age_minutes: int = 5
    ) -> int:
        """Lazy cleanup: pending > N phút mà chưa có dagster_run_id → failed.

        Tránh row 'pending mãi mãi' khi Dagster trigger không kích nổ (race
        condition, dagster-daemon restart, GraphQL response trễ). Trả về số
        row đã expire.
        """
        cutoff = datetime.now(timezone.utc) - timedelta(minutes=max_age_minutes)
        stmt = (
            update(CatalogCrawlRun)
            .where(
                CatalogCrawlRun.connection_id == connection_id,
                CatalogCrawlRun.status == "pending",
                CatalogCrawlRun.dagster_run_id.is_(None),
                CatalogCrawlRun.created_at < cutoff,
            )
            .values(
                status="failed",
                error_message=(
                    f"Run kẹt pending > {max_age_minutes} phút — "
                    "Dagster có thể không trigger được. Vui lòng thử lại."
                ),
                finished_at=datetime.now(timezone.utc),
            )
        )
        result = await self.session.execute(stmt)
        return result.rowcount or 0

    async def list_for_connection(
        self,
        connection_id: UUID,
        *,
        skip: int = 0,
        limit: int = 50,
    ) -> tuple[list[CatalogCrawlRun], int]:
        await self.expire_stale_pending(connection_id)
        total_q = await self.session.execute(
            select(func.count())
            .select_from(CatalogCrawlRun)
            .where(CatalogCrawlRun.connection_id == connection_id)
        )
        total = int(total_q.scalar_one() or 0)

        rows_q = await self.session.execute(
            select(CatalogCrawlRun)
            .where(CatalogCrawlRun.connection_id == connection_id)
            .order_by(CatalogCrawlRun.created_at.desc())
            .offset(skip)
            .limit(limit)
        )
        return list(rows_q.scalars().all()), total

    async def get_latest(self, connection_id: UUID) -> CatalogCrawlRun | None:
        await self.expire_stale_pending(connection_id)
        result = await self.session.execute(
            select(CatalogCrawlRun)
            .where(CatalogCrawlRun.connection_id == connection_id)
            .order_by(CatalogCrawlRun.created_at.desc())
            .limit(1)
        )
        return result.scalar_one_or_none()

    async def update_status(
        self,
        run_id: UUID,
        *,
        status: str,
        tables_crawled: int | None = None,
        tables_skipped: int | None = None,
        error_message: str | None = None,
        finished: bool = False,
    ) -> CatalogCrawlRun | None:
        run = await self.get_by_id(run_id)
        if run is None:
            return None
        run.status = status
        if tables_crawled is not None:
            run.tables_crawled = tables_crawled
        if tables_skipped is not None:
            run.tables_skipped = tables_skipped
        if error_message is not None:
            run.error_message = error_message
        if finished:
            run.finished_at = datetime.now(timezone.utc)
        await self.session.flush()
        await self.session.refresh(run)
        return run
