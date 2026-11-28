"""PipelineTable + PipelineTableRun repositories — D-028 Phase 3.5.

DB queries ONLY. Business logic ở service layer.
"""
from collections.abc import Sequence
from datetime import datetime, timezone
from uuid import UUID

from sqlalchemy import delete, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.pipeline import Pipeline
from app.models.pipeline_run import PipelineRun
from app.models.pipeline_table import PipelineTable, PipelineTableRun

# Terminal statuses cho pipeline_table_runs — dùng để loại trừ khi finalize
# các sub-run còn dở (reconcile/sweeper). Khớp với FE _TERMINAL_STATUSES.
_TABLE_RUN_TERMINAL = ("success", "failed", "partial_success", "canceled")

# Columns an edit must never reconcile away. Identity, plus the per-table
# freshness the runs write back: candidates are built from an edit form that
# does not carry it, so copying every column across silently resets it.
#
# Freshness is the one signal that names *which* table is stale — a pipeline
# marked successful hides one sticky-broken table among eleven healthy ones.
# Clearing it on an unrelated edit (a schedule change) blanks that column for
# every table at once, exactly when an operator needs it. Callers that do own
# a column, like `sink_version` and `numeric_profile` in
# `PipelineService.update`, carry it over on the candidate themselves.
_PRESERVED_ON_RECONFIGURE = frozenset({
    "id",
    "pipeline_id",
    "created_at",
    "last_success_at",
    "last_success_run_id",
    # Backfill state is learned at runtime, not carried on an edit form. A
    # redeploy rebuilds these rows from config, so without this the target
    # completeness of every table would silently reset to "not applicable"
    # every time a pipeline was redeployed or its table set was touched.
    "backfill_state",
    "backfill_state_at",
    "backfill_source_position",
    "backfill_target_fingerprint",
    "backfill_waived_at",
    "backfill_waived_by",
    "backfill_waived_reason",
    # [OpenSpec 011] What a source set learned running: each month's loads and
    # finality. Losing it on a save would reload every final month again.
    "source_set_state",
})


class PipelineTableRepository:
    def __init__(self, session: AsyncSession):
        self.session = session

    async def list_by_pipeline(
        self, pipeline_id: UUID
    ) -> list[PipelineTable]:
        result = await self.session.execute(
            select(PipelineTable)
            .where(PipelineTable.pipeline_id == pipeline_id)
            .order_by(PipelineTable.ordinal)
        )
        return list(result.scalars().all())

    async def list_batch_source_pairs(
        self, connection_id: UUID
    ) -> set[tuple[str, str]]:
        """(schema, table) every batch pipeline on this source reads — the
        tables whose index health the catalog crawl keeps verified. Names are
        added as stored and upper-cased (Oracle folds unquoted names)."""
        rows = await self.session.execute(
            select(PipelineTable.source_schema, PipelineTable.source_table)
            .join(Pipeline, Pipeline.id == PipelineTable.pipeline_id)
            .where(
                Pipeline.source_connection_id == connection_id,
                Pipeline.pipeline_type != "cdc",
                PipelineTable.source_schema.is_not(None),
            )
            .distinct()
        )
        pairs: set[tuple[str, str]] = set()
        for schema, table in rows.all():
            pairs.add((schema, table))
            pairs.add((schema.upper(), table.upper()))
        return pairs

    async def list_for_pipelines(
        self, pipeline_ids: Sequence[UUID]
    ) -> dict[UUID, list[PipelineTable]]:
        """Bulk fetch tables cho nhiều pipelines (cho API list enrich).

        Trả dict {pipeline_id: [tables sorted by ordinal]}; pipeline không
        có tables → không xuất hiện trong dict.
        """
        if not pipeline_ids:
            return {}
        result = await self.session.execute(
            select(PipelineTable)
            .where(PipelineTable.pipeline_id.in_(pipeline_ids))
            .order_by(PipelineTable.pipeline_id, PipelineTable.ordinal)
        )
        out: dict[UUID, list[PipelineTable]] = {}
        for t in result.scalars().all():
            out.setdefault(t.pipeline_id, []).append(t)
        return out

    async def get_by_id(self, table_id: UUID) -> PipelineTable | None:
        result = await self.session.execute(
            select(PipelineTable).where(PipelineTable.id == table_id)
        )
        return result.scalar_one_or_none()

    async def create(self, t: PipelineTable) -> PipelineTable:
        self.session.add(t)
        await self.session.flush()
        await self.session.refresh(t)
        return t

    async def replace_for_pipeline(
        self, pipeline_id: UUID, tables: list[PipelineTable], *, preserve_identity: bool = True
    ) -> list[PipelineTable]:
        """Reconcile configuration while retaining source-object identities.

        Only configuration is reconciled. The candidates are built from an edit
        form, which carries no runtime state, so copying every column across
        would silently reset what the runs have learned —
        ``_PRESERVED_ON_RECONFIGURE`` is what an edit must leave alone.
        """
        existing = await self.list_by_pipeline(pipeline_id)
        by_source = {
            (t.source_schema or "", t.source_table, t.sink_table): t for t in existing
        } if preserve_identity else {}
        retained = set()
        result = []
        for candidate in tables:
            key = (candidate.source_schema or "", candidate.source_table, candidate.sink_table)
            current = by_source.pop(key, None)
            if current is not None:
                retained.add(current.id)
                for column in PipelineTable.__table__.columns:
                    if column.key not in _PRESERVED_ON_RECONFIGURE:
                        value = getattr(candidate, column.key)
                        if column.key not in candidate.__dict__ and column.default is not None:
                            default = column.default
                            value = default.arg(None) if default.is_callable else default.arg
                        setattr(current, column.key, value)
                result.append(current)
            else:
                candidate.pipeline_id = pipeline_id
                self.session.add(candidate)
                result.append(candidate)
        for old in existing:
            if old.id not in retained:
                await self.session.delete(old)
        await self.session.flush()
        for t in result:
            await self.session.refresh(t)
        return result


class PipelineTableRunRepository:
    def __init__(self, session: AsyncSession):
        self.session = session

    async def list_by_run(self, run_id: UUID) -> list[PipelineTableRun]:
        result = await self.session.execute(
            select(PipelineTableRun)
            .where(PipelineTableRun.run_id == run_id)
            .order_by(PipelineTableRun.ordinal)
        )
        return list(result.scalars().all())

    async def list_for_runs(
        self, run_ids: Sequence[UUID]
    ) -> dict[UUID, list[PipelineTableRun]]:
        """Bulk fetch per-table results cho nhiều runs."""
        if not run_ids:
            return {}
        result = await self.session.execute(
            select(PipelineTableRun)
            .where(PipelineTableRun.run_id.in_(run_ids))
            .order_by(PipelineTableRun.run_id, PipelineTableRun.ordinal)
        )
        out: dict[UUID, list[PipelineTableRun]] = {}
        for r in result.scalars().all():
            out.setdefault(r.run_id, []).append(r)
        return out

    async def create(self, tr: PipelineTableRun) -> PipelineTableRun:
        self.session.add(tr)
        await self.session.flush()
        await self.session.refresh(tr)
        return tr

    async def bulk_create(
        self, rows: list[PipelineTableRun]
    ) -> list[PipelineTableRun]:
        for r in rows:
            self.session.add(r)
        await self.session.flush()
        for r in rows:
            await self.session.refresh(r)
        return rows

    async def latest_status_by_table_ids(
        self, pipeline_id: UUID, table_ids: Sequence[UUID]
    ) -> dict[UUID, str]:
        """Latest per-table attempt, including failed/canceled subset runs.

        Pipeline-level latest status is insufficient: the newest run may be a
        successful retry of a different subset. Incremental cleanup must look
        at the latest attempt of the exact table or it can leave an older
        partially auto-committed tail in SingleStore.
        """
        if not table_ids:
            return {}
        result = await self.session.execute(
            select(PipelineTableRun.pipeline_table_id, PipelineTableRun.status)
            .join(PipelineRun, PipelineRun.id == PipelineTableRun.run_id)
            .where(
                PipelineRun.pipeline_id == pipeline_id,
                PipelineTableRun.pipeline_table_id.in_(table_ids),
            )
            .order_by(
                PipelineTableRun.pipeline_table_id,
                PipelineRun.run_number.desc(),
            )
            .distinct(PipelineTableRun.pipeline_table_id)
        )
        return {
            table_id: status
            for table_id, status in result.all()
            if table_id is not None
        }

    async def summary_for_run(
        self, run_id: UUID, top_failures_limit: int = 10
    ) -> dict:
        """Aggregate cho 1 run: total + count theo status + top N failures.

        Trả dict thay vì ORM list để API endpoint dùng trực tiếp. KHÔNG load
        full sub-runs vào memory — chỉ N rows failures cho UI preview.
        """
        status_q = await self.session.execute(
            select(PipelineTableRun.status, func.count())
            .where(PipelineTableRun.run_id == run_id)
            .group_by(PipelineTableRun.status)
        )
        by_status: dict[str, int] = {s: c for s, c in status_q.all()}
        total = sum(by_status.values())

        failures_q = await self.session.execute(
            select(PipelineTableRun)
            .where(
                PipelineTableRun.run_id == run_id,
                PipelineTableRun.status.in_(("failed", "canceled")),
            )
            .order_by(PipelineTableRun.ordinal)
            .limit(top_failures_limit)
        )
        return {
            "run_id": run_id,
            "total": total,
            "by_status": by_status,
            "top_failures": list(failures_q.scalars().all()),
        }

    async def finalize_nonterminal(
        self, run_id: UUID, status: str, note: str
    ) -> int:
        """[2026-06-23] Đưa mọi sub-run còn non-terminal của 1 run về `status`
        terminal (dùng khi reconcile run mồ côi / sweeper). Idempotent: bỏ qua
        sub-run đã terminal. Trả số dòng cập nhật.

        finished_at set NOW() nếu chưa có; error_message append note để
        post-mortem hiểu vì sao bị finalize ngoài luồng asset.
        """
        result = await self.session.execute(
            update(PipelineTableRun)
            .where(
                PipelineTableRun.run_id == run_id,
                PipelineTableRun.status.notin_(_TABLE_RUN_TERMINAL),
            )
            .values(
                status=status,
                finished_at=func.coalesce(
                    PipelineTableRun.finished_at, datetime.now(timezone.utc)
                ),
                error_message=func.coalesce(
                    PipelineTableRun.error_message, note
                ),
            )
        )
        return result.rowcount or 0

    async def latest_terminal_per_ordinal(
        self, pipeline_id: UUID
    ) -> list[dict]:
        """Per-table terminal result plus current SingleStore availability.

        [2026-06-23] Cho FE TablesSyncList giữ "trạng thái biết được gần
        nhất" của từng bảng khi user re-run subset (1 bảng). Trước đây FE
        suy ra từ `baselineRun = recentRuns.find()`, nhưng nếu run trước
        đó cũng là subset re-run thì 3 bảng còn lại "mất" số dòng — UI
        rớt về 'pending' gây bối rối. Endpoint này là canonical source.

        READY targets keep the last successful row count. Once a full refresh
        crosses the TRUNCATE boundary, MAINTENANCE/LOADING must not expose the
        historical count; FAILED exposes the interrupted run's count.

        Trả list[{ordinal, status, rows_written, finished_at, run_id,
        run_number, sink_table, last_success_run_number}]. Bỏ qua sub-run
        non-terminal (pending/running/queued/waiting_source/canceling).
        """
        from sqlalchemy import text

        sql = text(
            """
            WITH terminal AS (
                -- Lần thử terminal gần nhất (status + ngữ cảnh run).
                SELECT DISTINCT ON (tr.pipeline_table_id)
                    tr.pipeline_table_id, tr.status, tr.rows_written AS terminal_rows,
                    tr.finished_at, tr.run_id, r.run_number, tr.sink_table
                FROM pipeline_table_runs tr
                JOIN pipeline_runs r ON r.id = tr.run_id
                WHERE r.pipeline_id = :pid
                  AND tr.status IN
                      ('success','failed','partial_success','canceled')
                ORDER BY tr.pipeline_table_id,
                         tr.finished_at DESC NULLS LAST, r.run_number DESC
            ),
            success AS (
                -- Lần LOAD thành công gần nhất (số dòng thực có trong lake).
                SELECT DISTINCT ON (tr.pipeline_table_id)
                    tr.pipeline_table_id, tr.rows_written AS success_rows,
                    r.run_number AS success_run,
                    tr.finished_at AS success_finished_at
                FROM pipeline_table_runs tr
                JOIN pipeline_runs r ON r.id = tr.run_id
                WHERE r.pipeline_id = :pid
                  AND tr.status IN ('success','partial_success')
                ORDER BY tr.pipeline_table_id,
                         tr.finished_at DESC NULLS LAST, r.run_number DESC
            )
            SELECT pt.id AS pipeline_table_id, pt.ordinal,
                   CASE
                     WHEN rs.state IN ('maintenance','loading','verifying')
                       THEN 'running'
                     WHEN rs.state='failed' THEN 'failed'
                     ELSE COALESCE(t.status, 'pending')
                   END AS status,
                   CASE
                     WHEN rs.state IN ('maintenance','loading','verifying')
                       THEN 0
                     WHEN rs.state='failed' AND rs.truncate_started_at IS NOT NULL
                       THEN COALESCE(t.terminal_rows, 0)
                     ELSE COALESCE(s.success_rows, t.terminal_rows, 0)
                   END AS rows_written,
                   t.finished_at, t.run_id, t.run_number,
                   CASE WHEN COALESCE(pt.sink_version, 1) <= 1
                     THEN pt.sink_table
                     ELSE pt.sink_table || '_v' || pt.sink_version::text
                   END AS sink_table,
                   s.success_run AS last_success_run_number,
                   -- Table-level freshness. The stamp written by the terminal
                   -- path is best-effort, so take whichever source is newer
                   -- rather than trusting the stamp: a run that landed before
                   -- the stamping code shipped — or one whose stamp write
                   -- failed — would otherwise show a stale date forever while
                   -- its own success row sits right here. GREATEST ignores
                   -- NULLs in PostgreSQL, so either side may be absent.
                   GREATEST(pt.last_success_at, s.success_finished_at)
                     AS last_success_at,
                   -- A `_vN` candidate being built or having failed says
                   -- nothing about the serving table: atomic full load only
                   -- replaces it at promote. Reporting the candidate's state
                   -- as the table's told operators "do not use this data"
                   -- during every daily load of a table that was fine.
                   CASE
                     WHEN COALESCE(pt.sink_version, 1) > 1
                          AND rs.state IN ('maintenance', 'loading', 'verifying')
                       THEN 'refreshing'
                     WHEN COALESCE(pt.sink_version, 1) > 1
                          AND rs.state = 'failed'
                       THEN 'refresh_failed'
                     ELSE COALESCE(rs.state, 'ready')
                   END AS refresh_state,
                   rs.active_run_id, rs.state_changed_at,
                   rs.maintenance_started_at, rs.truncate_started_at,
                   rs.truncated_at, rs.error_message AS refresh_error
            FROM pipeline_tables pt
            LEFT JOIN terminal t ON t.pipeline_table_id = pt.id
            LEFT JOIN success s ON s.pipeline_table_id = pt.id
            LEFT JOIN batch_table_refresh_states rs
              ON rs.target_table = CASE
                WHEN COALESCE(pt.sink_version, 1) <= 1 THEN pt.sink_table
                ELSE pt.sink_table || '_v' || pt.sink_version::text END
            WHERE pt.pipeline_id=:pid
            ORDER BY pt.ordinal
            """
        )
        rows = await self.session.execute(sql, {"pid": pipeline_id})
        return [dict(r._mapping) for r in rows.all()]

    async def list_paginated(
        self,
        run_id: UUID,
        *,
        status: str | None = None,
        skip: int = 0,
        limit: int = 100,
    ) -> tuple[list[PipelineTableRun], int]:
        """Paginated browse cho UI virtual scroll. Hard-cap limit ở API layer."""
        where = [PipelineTableRun.run_id == run_id]
        if status:
            where.append(PipelineTableRun.status == status)

        total_q = await self.session.execute(
            select(func.count()).select_from(PipelineTableRun).where(*where)
        )
        total = int(total_q.scalar_one() or 0)

        rows_q = await self.session.execute(
            select(PipelineTableRun)
            .where(*where)
            .order_by(PipelineTableRun.ordinal)
            .offset(skip)
            .limit(limit)
        )
        return list(rows_q.scalars().all()), total
