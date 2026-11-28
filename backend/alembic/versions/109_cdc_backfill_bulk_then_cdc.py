"""Stop a completed bulk-then-CDC load reporting as history never loaded.

`106_cdc_table_backfill_state` classified existing CDC tables from the
pipeline's snapshot policy: `no_snapshot`, or a snapshot mode of `never` /
`schema_only`, meant the target never received history.

That rule is wrong for one pattern this Lake carries and the SS fork does not.
`bulk_then_cdc` (Proposal 004) deliberately sets `snapshot_mode='schema_only'`
because the history is loaded by a JDBC bulk read AS OF a fixed SCN and
Debezium then streams on from that same SCN. The target does hold the history,
so the heuristic labelled a complete replica `not_started` — and the pipeline
condition then reported "N bảng chưa phải bản sao đầy đủ của nguồn" over a
pipeline that is complete. A permanently-lit false condition is exactly what
stops the real one being read.

Only rows whose bulk run actually finished are corrected: `phase='done'` and
every table in the run recorded `finished`. A bulk run that stopped short
stays `not_started`, which is the honest answer.

Revision ID: 109_cdc_backfill_bulk_then_cdc
Revises: 108_cdc_backfill_waiver
Create Date: 2026-09-22
"""
from typing import Sequence, Union

from alembic import op


revision: str = "109_cdc_backfill_bulk_then_cdc"
down_revision: Union[str, None] = "108_cdc_backfill_waiver"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


_COMPLETED_BULK = """
    p.pipeline_type = 'cdc'
    AND p.cdc_config ->> 'initial_load_strategy' = 'bulk_then_cdc'
    AND p.bulk_state ->> 'phase' = 'done'
    AND jsonb_typeof(p.bulk_state -> 'tables') = 'array'
    AND jsonb_array_length(p.bulk_state -> 'tables') > 0
    AND NOT EXISTS (
        SELECT 1
        FROM jsonb_array_elements(p.bulk_state -> 'tables') AS t(item)
        WHERE COALESCE(t.item ->> 'status', '') <> 'finished'
    )
"""


def upgrade() -> None:
    op.execute(
        f"""
        UPDATE pipeline_tables pt
        SET backfill_state = 'completed',
            backfill_state_at = COALESCE(pt.backfill_state_at, p.updated_at)
        FROM pipelines p
        WHERE p.id = pt.pipeline_id
          AND pt.backfill_state = 'not_started'
          AND {_COMPLETED_BULK}
        """
    )


def downgrade() -> None:
    op.execute(
        f"""
        UPDATE pipeline_tables pt
        SET backfill_state = 'not_started'
        FROM pipelines p
        WHERE p.id = pt.pipeline_id
          AND pt.backfill_state = 'completed'
          AND {_COMPLETED_BULK}
        """
    )
