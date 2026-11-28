"""Batch schema drift detection (2026-05-28)

Revision ID: 075_batch_schema_drift
Revises: 074_transform_on_schema_change
Create Date: 2026-05-28

Background
----------
Trước fix: checkbox "Auto-update sink schema" ở Step2Schema chỉ persist vào
`pipelines.mapping_rules.schema.auto_update_schema` (JSONB) nhưng KHÔNG có
ai consume — template `seatunnel_iceberg_sink.hocon.j2` hard-code
`"iceberg.table.schema-evolution-enabled": true`. Tick hay không, runtime
giống nhau.

Migration này backend hoá flag thành 1 feature thật:

1) `pipeline_tables.source_schema_snapshot` JSONB
   - Lưu snapshot columns mới nhất của source: `[{name,data_type,is_nullable}, ...]`
   - Null = chưa từng chạy / chưa snapshot → drift service sẽ capture tại
     run đầu, không so sánh (no drift).

2) `pipeline_tables.sink_version` SMALLINT default 1
   - Đếm số lần bump sink_table khi `on_breaking_change='version'`.
   - HOCON render `<sink_table>_v<n>` thay vì `<sink_table>` khi version>1.

3) `batch_schema_drifts` table (mirror cdc_schema_drifts)
   - 1 row mỗi (pipeline, source_table, change) phát hiện được.
   - status: 'detected' | 'auto_applied' | 'blocked' | 'version_bumped' | 'ignored'
   - resolution = action service đã thực hiện cho dòng này.

4) Backfill: với mọi pipeline đang chạy, set
   `mapping_rules.schema.auto_update_schema = true` nếu chưa có — preserve
   hành vi cũ (hard-coded true). Pipeline tạo mới sau migration sẽ theo
   default ở Step2Schema (false → an toàn).
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB, UUID


revision: str = "075_batch_schema_drift"
down_revision: Union[str, None] = "074_transform_on_schema_change"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # 1) pipeline_tables: snapshot + sink_version
    op.add_column(
        "pipeline_tables",
        sa.Column("source_schema_snapshot", JSONB, nullable=True),
    )
    op.add_column(
        "pipeline_tables",
        sa.Column(
            "sink_version",
            sa.SmallInteger(),
            nullable=False,
            server_default="1",
        ),
    )

    # 2) batch_schema_drifts table
    op.create_table(
        "batch_schema_drifts",
        sa.Column(
            "id",
            UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("gen_random_uuid()"),
        ),
        sa.Column(
            "pipeline_id",
            UUID(as_uuid=True),
            sa.ForeignKey("pipelines.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "pipeline_run_id",
            UUID(as_uuid=True),
            sa.ForeignKey("pipeline_runs.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column("source_schema", sa.String(length=128), nullable=True),
        sa.Column("source_table", sa.String(length=128), nullable=False),
        sa.Column("sink_table", sa.String(length=128), nullable=False),
        sa.Column("change_type", sa.String(length=32), nullable=False),
        sa.Column("column_name", sa.String(length=128), nullable=True),
        sa.Column("from_type", sa.String(length=64), nullable=True),
        sa.Column("to_type", sa.String(length=64), nullable=True),
        sa.Column("severity", sa.String(length=16), nullable=False),
        sa.Column("resolution", sa.String(length=32), nullable=False),
        sa.Column("status", sa.String(length=16), nullable=False, server_default="detected"),
        sa.Column(
            "detected_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        sa.Column("message", sa.Text(), nullable=True),
        sa.CheckConstraint(
            "change_type IN ('add_column','drop_column','type_change','nullable_change')",
            name="batch_schema_drifts_change_type_check",
        ),
        sa.CheckConstraint(
            "severity IN ('additive','breaking')",
            name="batch_schema_drifts_severity_check",
        ),
        sa.CheckConstraint(
            "resolution IN ('warn','auto_applied','blocked','version_bumped','ignored')",
            name="batch_schema_drifts_resolution_check",
        ),
    )
    op.create_index(
        "ix_batch_schema_drifts_pipeline",
        "batch_schema_drifts",
        ["pipeline_id", "detected_at"],
    )

    # 3) Backfill mapping_rules.schema.auto_update_schema = true cho pipelines
    #    đã tồn tại — preserve hành vi cũ (template hard-code true) để upgrade
    #    không thay đổi behavior cho pipelines đang chạy.
    #
    # SQL: cập nhật JSONB inline. Dùng jsonb_set thay vì decode/encode để
    # tránh race với app concurrent writers (nếu có). Chỉ inject khi:
    #   - mapping_rules.schema chưa tồn tại, HOẶC
    #   - mapping_rules.schema.auto_update_schema không tồn tại.
    # Nếu admin đã set explicit false (ít khả năng — UI default false trước
    # migration), giữ nguyên.
    op.execute(
        """
        UPDATE pipelines
        SET mapping_rules = jsonb_set(
            COALESCE(mapping_rules, '{}'::jsonb),
            '{schema}',
            COALESCE(mapping_rules->'schema', '{}'::jsonb)
              || jsonb_build_object('auto_update_schema', true),
            true
        )
        WHERE
            mapping_rules IS NULL
            OR NOT (mapping_rules ? 'schema')
            OR NOT ((mapping_rules->'schema') ? 'auto_update_schema');
        """
    )


def downgrade() -> None:
    op.drop_index("ix_batch_schema_drifts_pipeline", table_name="batch_schema_drifts")
    op.drop_table("batch_schema_drifts")
    op.drop_column("pipeline_tables", "sink_version")
    op.drop_column("pipeline_tables", "source_schema_snapshot")
