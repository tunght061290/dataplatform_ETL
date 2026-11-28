"""PipelineRun repository — DB queries ONLY (M2-D)."""
from collections.abc import Sequence
from datetime import datetime
from uuid import UUID

from sqlalchemy import func, select, tuple_
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.pipeline import Pipeline
from app.models.connection import Connection
from app.models.pipeline_run import PipelineRun


class PipelineRunRepository:
    def __init__(self, session: AsyncSession):
        self.session = session

    async def create(self, run: PipelineRun) -> PipelineRun:
        self.session.add(run)
        await self.session.flush()
        await self.session.refresh(run)
        return run

    async def update(self, run: PipelineRun) -> PipelineRun:
        await self.session.flush()
        await self.session.refresh(run)
        return run

    async def get_by_id(self, run_id: UUID) -> PipelineRun | None:
        result = await self.session.execute(
            select(PipelineRun).where(PipelineRun.id == run_id)
        )
        return result.scalar_one_or_none()

    async def get_scoped(
        self, pipeline_id: UUID, run_id: UUID
    ) -> PipelineRun | None:
        """Lấy run theo `(pipeline_id, run_id)` — block cross-pipeline access."""
        result = await self.session.execute(
            select(PipelineRun).where(
                PipelineRun.id == run_id,
                PipelineRun.pipeline_id == pipeline_id,
            )
        )
        return result.scalar_one_or_none()

    async def next_run_number(self, pipeline_id: UUID) -> int:
        """Số thứ tự run kế tiếp cho 1 pipeline (1-based, monotonic).

        [Module4 P1-4 / 2026-05-19] Lock parent Pipeline row với SELECT FOR UPDATE
        trước khi compute MAX. Trước fix: 2 trigger() đồng thời có thể đọc cùng
        MAX → cấp cùng run_number → 2 row PipelineRun cùng "Run #N". Lock pipeline
        row đảm bảo MAX query trong transaction này thấy tất cả pending insert
        từ transaction khác (vì chúng cũng phải lock cùng row trước).

        Phải nằm trong cùng transaction với insert PipelineRun (caller assertion).
        """
        # Lock pipeline row — ngắn (1 row, no scan). Postgres giải phóng lock
        # khi COMMIT/ROLLBACK transaction. Race window thu hẹp về 0.
        await self.session.execute(
            select(Pipeline.id).where(Pipeline.id == pipeline_id).with_for_update()
        )
        result = await self.session.execute(
            select(func.coalesce(func.max(PipelineRun.run_number), 0)).where(
                PipelineRun.pipeline_id == pipeline_id
            )
        )
        return int(result.scalar_one()) + 1

    async def get_inflight_for_source(
        self, connection_id: UUID
    ) -> tuple[PipelineRun, str] | None:
        """Read-only fast gate used before source metadata/preflight work."""
        result = await self.session.execute(
            select(PipelineRun, Pipeline.name)
            .join(Pipeline, Pipeline.id == PipelineRun.pipeline_id)
            .where(
                Pipeline.source_connection_id == connection_id,
                PipelineRun.status.in_(
                    ("pending", "queued", "running", "waiting_source", "canceling")
                ),
                func.coalesce(PipelineRun.run_metadata["source_claimed"].astext, "true") != "false",
            )
            .order_by(PipelineRun.created_at.desc(), PipelineRun.run_number.desc())
            .limit(1)
        )
        row = result.first()
        return (row[0], row[1]) if row is not None else None


    async def lock_source_and_get_inflight(
        self, connection_id: UUID
    ) -> tuple[PipelineRun, str] | None:
        """Serialize run launch across pipelines sharing one source DB.

        Per-job reader limits do not protect Oracle when two different
        pipelines start together. Locking the connection row until the new
        pending run is committed makes the check race-free while preserving
        concurrency across independent source connections.
        """
        await self.session.execute(
            select(Connection.id)
            .where(Connection.id == connection_id)
            .with_for_update()
        )
        return await self.get_inflight_for_source(connection_id)

    async def get_latest_map(
        self, pipeline_ids: Sequence[UUID]
    ) -> dict[UUID, PipelineRun]:
        """[D-031] Bulk fetch latest run per pipeline (DISTINCT ON).

        Trả dict {pipeline_id: latest_run}; pipeline chưa có run sẽ không
        xuất hiện trong dict. Dùng cho API list/get để enrich
        `latest_run_*` fields vào PipelineResponse → FE disable nút Run +
        hiện status pill ngay trên list."""
        if not pipeline_ids:
            return {}
        # DISTINCT ON (pipeline_id) + ORDER BY pipeline_id, run_number DESC
        # → mỗi pipeline_id chỉ trả 1 row = run mới nhất theo run_number.
        stmt = (
            select(PipelineRun)
            .where(PipelineRun.pipeline_id.in_(pipeline_ids))
            .order_by(
                PipelineRun.pipeline_id,
                PipelineRun.run_number.desc(),
            )
            .distinct(PipelineRun.pipeline_id)
        )
        result = await self.session.execute(stmt)
        return {r.pipeline_id: r for r in result.scalars().all()}

    async def get_latest_one(self, pipeline_id: UUID) -> PipelineRun | None:
        """[D-031] Latest run cho 1 pipeline — convenience wrapper."""
        m = await self.get_latest_map([pipeline_id])
        return m.get(pipeline_id)

    async def has_started_terminal_run(self, pipeline_id: UUID) -> bool:
        """True khi pipeline đã từng có run thực sự bắt đầu và kết thúc.

        Dùng để gate backfill: vừa Save pipeline xong không được phép chạy lại
        watermark vì chưa có dữ liệu/tiến độ thật để "chạy lại".
        """
        terminal = ("success", "failed", "partial_success", "canceled")
        result = await self.session.execute(
            select(func.count(PipelineRun.id)).where(
                PipelineRun.pipeline_id == pipeline_id,
                PipelineRun.started_at.is_not(None),
                PipelineRun.status.in_(terminal),
            )
        )
        return int(result.scalar_one() or 0) > 0

    async def list_in_window(
        self, pipeline_id: UUID, since
    ) -> list[PipelineRun]:
        """[Phase 3.8] Runs trong window, mới nhất trước.

        A run that failed before it started — the source view was invalid, the
        target preflight refused — has no `started_at`. It used to be filtered
        out here, so it vanished from the reliability tile: on 2026-09-23 the
        04:30 scheduled BSS run and four retries all failed at preflight,
        the data was four hours late, and the tile read "100% · 8/8". Such a
        run is still a scheduled load that did not happen; it is dated by when
        it was created instead.
        """
        when = func.coalesce(PipelineRun.started_at, PipelineRun.created_at)
        result = await self.session.execute(
            select(PipelineRun)
            .where(PipelineRun.pipeline_id == pipeline_id)
            .where(when >= since)
            .order_by(when.desc())
        )
        return list(result.scalars().all())

    async def list_by_pipeline(
        self, pipeline_id: UUID, skip: int = 0, limit: int = 20, *,
        status: str | None = None, since: datetime | None = None,
        until: datetime | None = None, oldest_first: bool = False,
    ) -> tuple[list[PipelineRun], int]:
        where = [PipelineRun.pipeline_id == pipeline_id]
        if status:
            where.append(PipelineRun.status == status)
        if since:
            where.append(PipelineRun.created_at >= since)
        if until:
            where.append(PipelineRun.created_at < until)
        count = await self.session.execute(
            select(func.count(PipelineRun.id)).where(*where)
        )
        total = int(count.scalar_one())
        result = await self.session.execute(
            select(PipelineRun)
            .where(*where)
            .order_by(PipelineRun.run_number.asc() if oldest_first else PipelineRun.run_number.desc())
            .offset(skip)
            .limit(limit)
        )
        return list(result.scalars().all()), total

    async def list_all_runs(
        self,
        *,
        limit: int = 50,
        cursor: tuple[datetime, UUID] | None = None,
        statuses: Sequence[str] | None = None,
    ) -> list[tuple[PipelineRun, str, str]]:
        """[Plan A D5] Global firehose — runs across all pipelines.

        Keyset pagination theo `(created_at DESC, id DESC)` để ổn định khi
        có new runs chèn vào lúc user đang scroll. Trả tuple
        `(PipelineRun, pipeline_name, pipeline_type)` để FE render mà không
        cần thêm round-trip fetch pipeline. Dùng index `idx_runs_created_at_id`
        (migration 020). [M14] pipeline_type cho Batch/CDC filter.

        - `limit` đã hard-cap ở service (1..200), repo không re-validate.
        - `statuses` rỗng/None → không filter (tất cả status).
        - `cursor` None → trang đầu.
        """
        stmt = (
            select(PipelineRun, Pipeline.name, Pipeline.pipeline_type)
            .join(Pipeline, Pipeline.id == PipelineRun.pipeline_id)
            .order_by(PipelineRun.created_at.desc(), PipelineRun.id.desc())
            .limit(limit)
        )
        if cursor is not None:
            cur_created, cur_id = cursor
            stmt = stmt.where(
                tuple_(PipelineRun.created_at, PipelineRun.id)
                < tuple_(cur_created, cur_id)
            )
        if statuses:
            stmt = stmt.where(PipelineRun.status.in_(list(statuses)))
        result = await self.session.execute(stmt)
        return [(row[0], row[1], row[2]) for row in result.all()]

    async def count_all_runs_by_status(
        self,
        *,
        statuses: Sequence[str] | None = None,
    ) -> dict[str, int]:
        """[ISS-30] Authoritative cross-pipeline status counters.

        Single GROUP BY query over the *full* filtered set — independent
        of the keyset cursor and `limit` used by `list_all_runs`. The
        firehose page reads this to drive its filter chips so the numbers
        don't shrink as the operator pages backwards/forwards (the old
        client-side reduce only saw whatever pages were already loaded).

        - `statuses` is applied symmetric with `list_all_runs` so the
          counters stay consistent when the operator narrows the feed.
        - Cursor is intentionally NOT applied: the chips must reflect the
          whole feed at the current filter, not the slice past the cursor.
        - No JOIN to `pipelines` — status is denormalized on `pipeline_runs`
          and we don't filter by pipeline-level columns here.
        """
        stmt = (
            select(PipelineRun.status, func.count())
            .group_by(PipelineRun.status)
        )
        if statuses:
            stmt = stmt.where(PipelineRun.status.in_(list(statuses)))
        result = await self.session.execute(stmt)
        return {row[0]: int(row[1]) for row in result.all() if row[0]}
