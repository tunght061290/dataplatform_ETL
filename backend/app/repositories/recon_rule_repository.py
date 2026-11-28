"""PipelineReconciliationRule repository — migration 061.

DB-only operations. Validation, auto-SQL composition, and execute
logic live in the service layer.
"""
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.pipeline_reconciliation_rule import PipelineReconciliationRule


class ReconRuleRepository:
    def __init__(self, session: AsyncSession):
        self.session = session

    async def list_by_pipeline(
        self, pipeline_id: UUID
    ) -> list[PipelineReconciliationRule]:
        """All rules for a pipeline (including disabled) ordered by created_at
        so UI can render newest-last; service layer filters `enabled=true`
        when executing scheduled runs.
        """
        result = await self.session.execute(
            select(PipelineReconciliationRule)
            .where(PipelineReconciliationRule.pipeline_id == pipeline_id)
            .order_by(PipelineReconciliationRule.created_at)
        )
        return list(result.scalars().all())

    async def list_enabled_by_pipeline(
        self, pipeline_id: UUID
    ) -> list[PipelineReconciliationRule]:
        """Scheduler / sensor entry — skip disabled rows up-front."""
        result = await self.session.execute(
            select(PipelineReconciliationRule)
            .where(PipelineReconciliationRule.pipeline_id == pipeline_id)
            .where(PipelineReconciliationRule.enabled.is_(True))
            .order_by(PipelineReconciliationRule.created_at)
        )
        return list(result.scalars().all())

    async def get_by_id(self, rule_id: UUID) -> PipelineReconciliationRule | None:
        result = await self.session.execute(
            select(PipelineReconciliationRule).where(
                PipelineReconciliationRule.id == rule_id
            )
        )
        return result.scalar_one_or_none()

    async def get_by_pipeline_table(
        self, pipeline_id: UUID, pipeline_table_id: UUID
    ) -> PipelineReconciliationRule | None:
        """Lookup used by upsert path — UNIQUE(pipeline_id, pipeline_table_id)
        is enforced at DB level (migration 061)."""
        result = await self.session.execute(
            select(PipelineReconciliationRule)
            .where(PipelineReconciliationRule.pipeline_id == pipeline_id)
            .where(
                PipelineReconciliationRule.pipeline_table_id == pipeline_table_id
            )
        )
        return result.scalar_one_or_none()

    async def create(
        self, rule: PipelineReconciliationRule
    ) -> PipelineReconciliationRule:
        self.session.add(rule)
        await self.session.flush()
        await self.session.refresh(rule)
        return rule

    async def delete(self, rule: PipelineReconciliationRule) -> None:
        await self.session.delete(rule)
        await self.session.flush()
