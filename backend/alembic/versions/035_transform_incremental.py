"""Transform incremental strategies — G2 (v1.1).

Revision ID: 035_transform_incremental
Revises: 034_transform_scheduling
Create Date: 2026-05-17

Background
----------
Before v1.1: materialization='incremental' chỉ có nghĩa "INSERT INTO target"
(append). Bank fact tables 100M+ rows không thể full refresh nhưng cũng không
có cách MERGE upsert. dbt có 4 strategies (append/merge/delete+insert/
insert_overwrite); ta cần parity tối thiểu.

This migration adds 3 columns to drive strategy selection:

- `incremental_strategy`: append | merge | delete_insert | insert_overwrite
- `unique_key`: column name (single) used for MERGE/delete_insert matching
- `incremental_predicate`: optional WHERE filter for new rows (e.g. "updated_at > date_sub(now(), 1)")

Layer-aware constraints (enforced in service layer, not DB — friendlier
error messages):

| Layer  | Engine            | append | insert_overwrite | merge | delete_insert |
|--------|-------------------|--------|------------------|-------|---------------|
| silver | StarRocks→Iceberg | ✓      | ✓                | ✗ *   | ✗ *           |
| gold   | StarRocks PK      | ✓      | ✓                | ✓     | ✓             |

* StarRocks 4.0 không hỗ trợ MERGE/DELETE trên Iceberg tables. Khi StarRocks
  bổ sung, gỡ constraint ở service.

`unique_key` chỉ 1 cột v1.1; multi-column key defer v1.2. Đa số bank
analytical workload có natural PK 1 cột (customer_id, order_id, ...).
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op


revision: str = "035_transform_incremental"
down_revision: Union[str, None] = "034_transform_scheduling"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "transform_models",
        sa.Column(
            "incremental_strategy",
            sa.String(length=20),
            nullable=False,
            server_default="append",
        ),
    )
    op.add_column(
        "transform_models",
        sa.Column("unique_key", sa.String(length=255), nullable=True),
    )
    op.add_column(
        "transform_models",
        sa.Column("incremental_predicate", sa.Text(), nullable=True),
    )
    op.create_check_constraint(
        "ck_transform_models_incremental_strategy",
        "transform_models",
        "incremental_strategy IN ('append', 'merge', 'delete_insert', 'insert_overwrite')",
    )


def downgrade() -> None:
    op.drop_constraint(
        "ck_transform_models_incremental_strategy",
        "transform_models",
        type_="check",
    )
    op.drop_column("transform_models", "incremental_predicate")
    op.drop_column("transform_models", "unique_key")
    op.drop_column("transform_models", "incremental_strategy")
