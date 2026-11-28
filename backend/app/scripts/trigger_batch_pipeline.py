"""Operator CLI for an audited batch-pipeline trigger from the API container.

This intentionally goes through ``PipelineRunService`` instead of inserting a
run row or calling Dagster directly, so source locks, drift checks, preflight,
password substitution and table-run audit rows remain identical to the HTTP
API path.
"""
from __future__ import annotations

import argparse
import asyncio
from uuid import UUID

from app.core.database import AsyncSessionLocal
from app.repositories.catalog_repository import SourceTableCacheRepository
from app.repositories.connection_repository import ConnectionRepository
from app.repositories.pipeline_repository import PipelineRepository
from app.repositories.pipeline_run_repository import PipelineRunRepository
from app.repositories.pipeline_table_repository import (
    PipelineTableRepository,
    PipelineTableRunRepository,
)
from app.services.pipeline_run_service import PipelineRunService


def _args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--pipeline-id", required=True, type=UUID)
    parser.add_argument("--reason", default="operator CLI trigger")
    parser.add_argument(
        "--table-ordinal",
        action="append",
        type=int,
        dest="table_ordinals",
        help="Repeat to run an explicit subset of pipeline tables.",
    )
    return parser.parse_args()


async def _run() -> int:
    args = _args()
    async with AsyncSessionLocal() as session:
        service = PipelineRunService(
            PipelineRunRepository(session),
            PipelineRepository(session),
            ConnectionRepository(session),
            table_repo=PipelineTableRepository(session),
            table_run_repo=PipelineTableRunRepository(session),
            cache_repo=SourceTableCacheRepository(session),
        )
        try:
            run = await service.trigger(
                pipeline_id=args.pipeline_id,
                user_id=None,
                reason=args.reason,
                triggered_by="manual",
                table_ordinals=args.table_ordinals,
            )
            await session.commit()
            print(
                f"pipeline_run_id={run.id} run_number={run.run_number} "
                f"dagster_run_id={run.dagster_run_id or ''} status={run.status}"
            )
            return 0
        except Exception:
            await session.rollback()
            raise
        finally:
            await service.aclose()


if __name__ == "__main__":
    raise SystemExit(asyncio.run(_run()))
