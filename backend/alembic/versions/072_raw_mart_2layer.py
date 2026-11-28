"""Drop silver, rename medallion → 2-layer raw/mart (2026-05-27)

Revision ID: 072_raw_mart_2layer
Revises: 071_dispatch_log_permanent_status
Create Date: 2026-05-27

Background
----------
Per user decision 2026-05-27 (CDC Path C + drop silver):
- Medallion 3-layer (bronze/silver/gold) → 2-layer (raw/mart).
- `silver` removed entirely. `bronze` renamed `raw`. `gold` renamed `mart`.
- CDC plan: `raw.<source>_<schema>_<table>` (merged current state) +
  `raw.cdc_<source>_<schema>_<table>` (event log, hidden from UI).
- Transform engine writes only to `mart` (StarRocks Internal).
- Rule #14 in CLAUDE.md superseded — silver no longer needed for DQ
  (extension via action_on_fail), CDC MERGE (raw direct), or NHNN audit
  (Iceberg time travel + raw.cdc_*).

Dev verification 2026-05-27: transform_models=0 rows, Iceberg silver
namespace=0 tables, MinIO lakehouse-staging bucket does not exist.
Migration is essentially structural — no data preservation needed.
"""
from typing import Sequence, Union

from alembic import op


revision: str = "072_raw_mart_2layer"
down_revision: Union[str, None] = "071_dispatch_log_permanent_status"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # transform_models.layer — was CHECK IN ('silver','gold'); now only 'mart'.
    # Existing rows (any silver/gold) migrate to 'mart' before tightening.
    op.execute(
        "UPDATE transform_models SET layer = 'mart' "
        "WHERE layer IN ('silver', 'gold')"
    )
    op.execute(
        "UPDATE transform_models SET target_database = 'default_catalog', "
        "target_schema = 'mart' WHERE layer = 'mart'"
    )
    op.drop_constraint(
        "transform_models_layer_check",
        "transform_models",
        type_="check",
    )
    op.create_check_constraint(
        "transform_models_layer_check",
        "transform_models",
        "layer = 'mart'",
    )

    # pipelines.sink_database — default 'bronze' → 'raw'.
    op.execute(
        "UPDATE pipelines SET sink_database = 'raw' "
        "WHERE sink_database = 'bronze'"
    )
    op.alter_column(
        "pipelines",
        "sink_database",
        server_default="raw",
    )


def downgrade() -> None:
    # Restore CHECK to legacy enum + default to bronze.
    # Note: silver values cannot be reconstructed from mart — downgrade
    # leaves all rows as 'gold' (closest semantic match).
    op.drop_constraint(
        "transform_models_layer_check",
        "transform_models",
        type_="check",
    )
    op.execute(
        "UPDATE transform_models SET layer = 'gold' "
        "WHERE layer = 'mart'"
    )
    op.create_check_constraint(
        "transform_models_layer_check",
        "transform_models",
        "layer IN ('silver', 'gold')",
    )

    op.alter_column(
        "pipelines",
        "sink_database",
        server_default="bronze",
    )
