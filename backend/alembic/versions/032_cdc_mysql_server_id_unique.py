"""Partial unique index on pipelines.cdc_config['server_id'] for MySQL CDC.

Revision ID: 032_cdc_mysql_server_id_unique
Revises: 031_cdc_alert_matrix_seed
Create Date: 2026-05-17

Background — Deploy-phase roadmap item §2.5 (see memory
`project_deploy_phase_roadmap.md`).

MySQL binlog replication assigns each replica a unique `server-id`. CDC
consumers (Debezium, SeaTunnel CDC connector, etc.) also act as replicas.
Two SeaTunnel jobs on the same MySQL source with identical `server-id`
will collide → one will fail to register. Previously the FE wizard
hard-coded `5400` as the default and let the user override — easy to
forget, easy to ship two pipelines sharing 5400.

This migration:
1. Pre-checks for existing duplicates among CDC-binlog pipelines. If
   found, FAIL LOUD — operator must rename / pick a free ID before
   re-running. (We do NOT silently rewrite a live pipeline's server_id
   because the SeaTunnel job is already running with that ID; rewriting
   the DB row would desync DB ↔ job.)
2. Adds a partial UNIQUE index on `((cdc_config->>'server_id'))` filtered
   to `pipeline_type='cdc' AND cdc_config->>'capture_method'='binlog'`.

Allocator code (server-side, see app/services/cdc_server_id_allocator.py)
issues `nextval`-style picks from the [5400, 5499] pool. The UNIQUE
constraint here is the safety net for concurrent creates: two clients
hitting the allocator endpoint simultaneously could compute the same min
unused before either has persisted; the second INSERT will violate this
index and the service retries.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op


revision: str = "032_cdc_mysql_server_id_unique"
down_revision: Union[str, None] = "031_cdc_alert_matrix_seed"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


_INDEX_NAME = "ux_pipelines_cdc_binlog_server_id"


def upgrade() -> None:
    conn = op.get_bind()

    # 1. Pre-check duplicates. If any group > 1, abort with clear msg.
    dup_rows = conn.execute(
        sa.text(
            """
            SELECT cdc_config->>'server_id' AS sid,
                   ARRAY_AGG(name ORDER BY created_at) AS pipeline_names,
                   COUNT(*) AS n
              FROM pipelines
             WHERE pipeline_type = 'cdc'
               AND cdc_config->>'capture_method' = 'binlog'
               AND cdc_config ? 'server_id'
               AND cdc_config->>'server_id' IS NOT NULL
             GROUP BY cdc_config->>'server_id'
            HAVING COUNT(*) > 1
            """
        )
    ).fetchall()

    if dup_rows:
        details = "; ".join(
            f"server_id={r.sid} used by {r.pipeline_names}" for r in dup_rows
        )
        raise RuntimeError(
            "Cannot apply migration 032: existing CDC pipelines share "
            f"MySQL server_id. Resolve before retrying. Conflicts: {details}"
        )

    # 2. Partial UNIQUE index. Expression cast to int isn't needed —
    # text equality is correct (server_id stored as JSON number, ->>
    # returns text, two pipelines storing the same number serialize
    # identically).
    op.execute(
        sa.text(
            f"""
            CREATE UNIQUE INDEX IF NOT EXISTS {_INDEX_NAME}
                ON pipelines ((cdc_config->>'server_id'))
                WHERE pipeline_type = 'cdc'
                  AND cdc_config->>'capture_method' = 'binlog'
                  AND cdc_config->>'server_id' IS NOT NULL
            """
        )
    )


def downgrade() -> None:
    op.execute(sa.text(f"DROP INDEX IF EXISTS {_INDEX_NAME}"))
