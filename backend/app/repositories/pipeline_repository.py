"""Pipeline repository — DB queries ONLY. KHÔNG có business logic."""
from collections.abc import Sequence
from uuid import UUID

from sqlalchemy import exists, func, or_, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.pipeline import Pipeline
from app.models.pipeline_run import PipelineRun
from app.models.pipeline_table import PipelineTable

# Latest-run states the list can be narrowed to. "running" is every state the
# FE treats as in flight; "failed" is a run that needs a look, so a canceled
# run (somebody stopped it on purpose) is not in it.
RUN_STATE_STATUSES: dict[str, tuple[str, ...]] = {
    "running": ("queued", "pending", "running", "canceling", "waiting_source"),
    "failed": ("failed", "partial_success"),
}


def pipeline_search_clause(search: str):
    """Match a pipeline by its name or by any table it loads.

    [2026-09-28] Operators look pipelines up by table ("which pipeline loads
    BI_OCDM_SYS_DWB_PROD_SBRP?"); matching only the pipeline name found
    nothing. Source (`SCHEMA.TABLE` or bare) and sink names count too.
    [2026-10-22] So does a source set's table (`TRANGTHAITB_{YYYYMM}`).
    Same clause on SS and Lake.
    """
    pattern = f"%{search.strip()}%"
    table_hit = exists().where(
        PipelineTable.pipeline_id == Pipeline.id,
        or_(
            PipelineTable.sink_table.ilike(pattern),
            PipelineTable.source_table.ilike(pattern),
            (func.coalesce(PipelineTable.source_schema, "") + "." + PipelineTable.source_table).ilike(pattern),
            PipelineTable.source_set["table"].astext.ilike(pattern),
        ),
    )
    return or_(
        Pipeline.name.ilike(pattern),
        Pipeline.sink_table.ilike(pattern),
        table_hit,
    )


def matched_table_labels(tables: Sequence[PipelineTable], search: str) -> list[str]:
    """The tables of one pipeline a search matched, as the list shows them.

    The target leads (it is what the catalog shows); a source-only hit reads
    "SOURCE → TARGET". Mirrors `matchedTables` in IngestionList.tsx.
    """
    needle = search.strip().lower()
    out: list[str] = []
    for table in tables:
        sink = table.sink_table or ""
        source = (table.source_set or {}).get("table") or (
            f"{table.source_schema}.{table.source_table}"
            if table.source_schema
            else table.source_table
        )
        if needle in sink.lower():
            out.append(sink)
        elif source and needle in source.lower():
            out.append(f"{source} → {sink}")
    return out


class PipelineRepository:
    def __init__(self, session: AsyncSession):
        self.session = session

    async def get_by_id(self, pipeline_id: UUID) -> Pipeline | None:
        result = await self.session.execute(
            select(Pipeline).where(Pipeline.id == pipeline_id)
        )
        return result.scalar_one_or_none()

    async def get_by_name(self, name: str) -> Pipeline | None:
        result = await self.session.execute(
            select(Pipeline).where(Pipeline.name == name)
        )
        return result.scalar_one_or_none()

    async def create(self, pipe: Pipeline) -> Pipeline:
        self.session.add(pipe)
        await self.session.flush()
        await self.session.refresh(pipe)
        return pipe

    async def update(self, pipe: Pipeline) -> Pipeline:
        await self.session.flush()
        await self.session.refresh(pipe)
        return pipe

    async def delete(self, pipe: Pipeline) -> None:
        await self.session.delete(pipe)
        await self.session.flush()

    async def list(
        self,
        skip: int = 0,
        limit: int = 20,
        status: str | None = None,
        search: str | None = None,
        sync_mode: str | None = None,
        source_connection_id: str | None = None,
        pipeline_type: str | None = None,
        run_state: str | None = None,
    ) -> tuple[list[Pipeline], int]:
        """List với filter: status, sync_mode, source_connection_id (exact),
        pipeline_type ('batch'|'cdc'), run_state (lượt chạy gần nhất, xem
        RUN_STATE_STATUSES) và search (ILIKE tên pipeline hoặc tên bảng nguồn/đích). Pattern khớp
        Connection list endpoint — thêm filter mới chỉ AND vào WHERE, không
        đổi shape response."""
        base = select(Pipeline)
        count_base = select(func.count(Pipeline.id))

        if run_state:
            # Same "latest" as get_latest_map: highest run_number per pipeline.
            latest = (
                select(PipelineRun.pipeline_id, PipelineRun.status)
                .order_by(PipelineRun.pipeline_id, PipelineRun.run_number.desc())
                .distinct(PipelineRun.pipeline_id)
                .subquery()
            )
            in_state = Pipeline.id.in_(
                select(latest.c.pipeline_id).where(
                    latest.c.status.in_(RUN_STATE_STATUSES[run_state])
                )
            )
            base = base.where(in_state)
            count_base = count_base.where(in_state)

        if status:
            base = base.where(Pipeline.status == status)
            count_base = count_base.where(Pipeline.status == status)

        if sync_mode:
            base = base.where(Pipeline.sync_mode == sync_mode)
            count_base = count_base.where(Pipeline.sync_mode == sync_mode)

        if pipeline_type:
            base = base.where(Pipeline.pipeline_type == pipeline_type)
            count_base = count_base.where(Pipeline.pipeline_type == pipeline_type)

        if source_connection_id:
            base = base.where(Pipeline.source_connection_id == source_connection_id)
            count_base = count_base.where(
                Pipeline.source_connection_id == source_connection_id
            )

        if search:
            clause = pipeline_search_clause(search)
            base = base.where(clause)
            count_base = count_base.where(clause)

        total = (await self.session.execute(count_base)).scalar_one()
        result = await self.session.execute(
            base.order_by(Pipeline.created_at.desc()).offset(skip).limit(limit)
        )
        return list(result.scalars().all()), total

    # [D-053 P5 / 2026-05-14] Cross-pipeline sink collision lookup.
    # Trả về [(sink_table, pipeline_id, pipeline_name), ...] cho mọi (sink_schema,
    # sink_table) đã bị 1 pipeline khác claim. JOIN pipeline_tables × pipelines —
    # vì pipeline_tables không có sink_schema riêng (schema lưu ở Pipeline.sink_schema).
    async def find_sink_collisions(
        self,
        sink_schema: str,
        names: Sequence[str],
        exclude_pipeline_id: UUID | None = None,
        *,
        lock: bool = False,
    ) -> "list[tuple[str, UUID, str]]":
        # NOTE: forward-ref string vì `list` method ở phía trên trong class
        # đã shadow builtin `list` trong class namespace → annotation eval-time
        # sẽ thấy method thay vì type. String annotation defer eval.
        if not names:
            return []
        from app.core.config import settings

        if settings.DATALAKE_DIALECT.lower() == "singlestore":
            from app.core.lakehouse_dsn import managed_lakehouse_database

            namespace = managed_lakehouse_database()
            namespace_filter = Pipeline.sink_database == namespace
        else:
            namespace = sink_schema
            namespace_filter = Pipeline.sink_schema == namespace
        if lock:
            # Serialize ownership changes until their tables are committed.
            # A plain preflight SELECT cannot protect two concurrent creates.
            await self.session.execute(
                text("SELECT pg_advisory_xact_lock(hashtextextended(:namespace, 119))"),
                {"namespace": f"pipeline-sink:{namespace}"},
            )
        stmt = (
            select(PipelineTable.sink_table, Pipeline.id, Pipeline.name)
            .join(Pipeline, Pipeline.id == PipelineTable.pipeline_id)
            .where(
                namespace_filter,
                func.upper(PipelineTable.sink_table).in_([n.upper() for n in names]),
                # Paused pipelines retain ownership so reactivation is safe.
            )
        )
        if exclude_pipeline_id is not None:
            stmt = stmt.where(Pipeline.id != exclude_pipeline_id)
        result = await self.session.execute(stmt)
        return [(sink, pid, pname) for sink, pid, pname in result.all()]
