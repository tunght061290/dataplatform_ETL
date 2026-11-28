"""Persistence helpers for the HRM snapshot registry."""
from collections.abc import Sequence
from uuid import UUID

from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.snapshot import SnapshotFile, SnapshotInstance


class SnapshotRepository:
    def __init__(self, session: AsyncSession):
        self.session = session

    async def get_by_key(
        self, pipeline_id: UUID, snapshot_key: str
    ) -> SnapshotInstance | None:
        result = await self.session.execute(
            select(SnapshotInstance).where(
                SnapshotInstance.pipeline_id == pipeline_id,
                SnapshotInstance.snapshot_key == snapshot_key,
            )
        )
        return result.scalar_one_or_none()

    async def create(self, snapshot: SnapshotInstance) -> SnapshotInstance:
        self.session.add(snapshot)
        await self.session.flush()
        await self.session.refresh(snapshot)
        return snapshot

    async def update(self, snapshot: SnapshotInstance) -> SnapshotInstance:
        await self.session.flush()
        await self.session.refresh(snapshot)
        return snapshot

    async def replace_files(
        self, snapshot_id: UUID, files: Sequence[SnapshotFile]
    ) -> list[SnapshotFile]:
        await self.session.execute(
            delete(SnapshotFile).where(SnapshotFile.snapshot_id == snapshot_id)
        )
        self.session.add_all(files)
        await self.session.flush()
        return list(files)

    async def merge_files(
        self, snapshot_id: UUID, files: Sequence[SnapshotFile]
    ) -> list[SnapshotFile]:
        """Upsert a retry subset without deleting the rest of the manifest."""
        existing = {
            row.file_name.casefold(): row
            for row in await self.list_files(snapshot_id)
        }
        for incoming in files:
            current = existing.get(incoming.file_name.casefold())
            if current is None:
                self.session.add(incoming)
                existing[incoming.file_name.casefold()] = incoming
                continue
            for attr in (
                "source_table",
                "size_bytes",
                "modified_at",
                "row_count",
                "column_count",
                "state",
                "error_message",
                "file_metadata",
            ):
                setattr(current, attr, getattr(incoming, attr))
        await self.session.flush()
        return await self.list_files(snapshot_id)

    async def list_files(self, snapshot_id: UUID) -> list[SnapshotFile]:
        result = await self.session.execute(
            select(SnapshotFile)
            .where(SnapshotFile.snapshot_id == snapshot_id)
            .order_by(SnapshotFile.source_table, SnapshotFile.file_name)
        )
        return list(result.scalars().all())

    async def list_files_for_snapshots(
        self, snapshot_ids: Sequence[UUID]
    ) -> dict[UUID, list[SnapshotFile]]:
        if not snapshot_ids:
            return {}
        result = await self.session.execute(
            select(SnapshotFile)
            .where(SnapshotFile.snapshot_id.in_(list(snapshot_ids)))
            .order_by(SnapshotFile.source_table, SnapshotFile.file_name)
        )
        out: dict[UUID, list[SnapshotFile]] = {}
        for row in result.scalars().all():
            out.setdefault(row.snapshot_id, []).append(row)
        return out

    async def list(
        self,
        pipeline_id: UUID,
        *,
        limit: int = 50,
        offset: int = 0,
        state: str | None = None,
    ) -> tuple[list[SnapshotInstance], int]:
        conditions = [SnapshotInstance.pipeline_id == pipeline_id]
        if state:
            conditions.append(SnapshotInstance.state == state)
        total = (
            await self.session.execute(
                select(func.count(SnapshotInstance.id)).where(*conditions)
            )
        ).scalar_one()
        result = await self.session.execute(
            select(SnapshotInstance)
            .where(*conditions)
            .order_by(
                SnapshotInstance.observed_at.desc(),
                SnapshotInstance.snapshot_key.desc(),
            )
            .offset(offset)
            .limit(limit)
        )
        return list(result.scalars().all()), total

    async def count_by_state(self, pipeline_id: UUID) -> dict[str, int]:
        result = await self.session.execute(
            select(SnapshotInstance.state, func.count(SnapshotInstance.id))
            .where(SnapshotInstance.pipeline_id == pipeline_id)
            .group_by(SnapshotInstance.state)
        )
        return {state: count for state, count in result.all()}
