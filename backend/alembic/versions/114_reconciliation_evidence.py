"""Record what a reconciliation actually measured, not only its verdict.

Ported from the SingleStore fork's 127_reconciliation_evidence (2026-09-26).

A content reconciliation of a CDC table is a protocol, not a number: a live
backlog read before and after, the target counted twice, the source counted
twice, the capture's position checked against the source's at the moment of
the count, and a value sample from both ends of the key range. Until now only
the verdict and the two counts were kept, so a MATCH could not be told apart
from a MATCH over 200 sampled rows of a 40-million-row table, and nobody could
say afterwards at which source position it held.

`evidence` keeps the whole protocol per table: method, sample coverage and
strategy, the counts on each side and when they were taken, the backlog on
both sides of the count, and the capture/source positions. `sample_percent`
(already present since 063) is now filled with the sample's coverage.

Revision ID: 114_reconciliation_evidence
Revises: 113_cdc_operation_worker
Create Date: 2026-09-23
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql


revision: str = "114_reconciliation_evidence"
down_revision: Union[str, None] = "113_cdc_operation_worker"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "reconciliation_log",
        sa.Column("evidence", postgresql.JSONB(), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("reconciliation_log", "evidence")
