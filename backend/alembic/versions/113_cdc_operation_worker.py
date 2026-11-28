"""Run CDC table-set and slot operations on a worker, fenced by a lease token.

Ported from the SingleStore fork's 126_cdc_operation_worker (2026-09-26).

Adding a table and rebalancing slots both used to run inside the HTTP request
that asked for them. The request could time out while the backend carried on,
a closed dialog lost track of the work, and a crashed API process left the
operation at whatever stage it had reached with nothing to pick it up again.

This moves execution to the arq worker and gives the operation row what that
needs:

- `lease_token` — the executor that won the claim. Every progress write is a
  conditional UPDATE on this token, so an executor whose lease lapsed and was
  taken over can no longer record progress over its successor's.
- `attempts` — how many times the operation was claimed; also names the arq
  job, so a sweeper re-enqueue after a crash is not deduplicated away.
- `action` — `forward` or `rollback`. A failed operation is either continued
  or undone; both are long-running and both go through the same worker.
- `payload_hash` — the idempotency key used to identify a request by name
  only. The same key with a different table list returned the first
  operation as if it were the answer to the second request.
- `events` — the stage transitions with timestamps, so the UI can show what
  happened rather than only where it stopped.

It also scrubs the inline database password that the first add-table
operation copied into `recovery.capture_config` (see `_scrub_recorded_secrets`).

Rebalance joins the same table as `kind='rebalance'`. Its state used to live
in `cdc_config['_rebalance']`, rebuilt from scratch on every apply, with no
way to resume the stages it had persisted.

Revision ID: 113_cdc_operation_worker
Revises: 112_snapshot_ssh_registry
Create Date: 2026-09-23
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql


revision: str = "113_cdc_operation_worker"
down_revision: Union[str, None] = "112_snapshot_ssh_registry"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "cdc_table_operations",
        sa.Column("lease_token", postgresql.UUID(as_uuid=True), nullable=True),
    )
    op.add_column(
        "cdc_table_operations",
        sa.Column("attempts", sa.Integer(), nullable=False, server_default="0"),
    )
    op.add_column(
        "cdc_table_operations",
        sa.Column(
            "action", sa.String(16), nullable=False, server_default="forward"
        ),
    )
    op.add_column(
        "cdc_table_operations",
        sa.Column("payload_hash", sa.String(64), nullable=True),
    )
    op.add_column(
        "cdc_table_operations",
        sa.Column(
            "events", postgresql.JSONB(), nullable=False, server_default="[]"
        ),
    )
    # The sweeper looks for running operations whose executor stopped
    # renewing; without this it scans every operation ever recorded.
    op.create_index(
        "idx_cdc_table_ops_running_lease",
        "cdc_table_operations",
        ["lease_expires_at"],
        postgresql_where=sa.text("status = 'running'"),
    )
    _scrub_recorded_secrets()


def _is_inline_secret(key: str, value: object) -> bool:
    lowered = key.lower()
    text = str(value)
    if lowered.endswith("jaas.config"):
        return "password=" in text and "${" not in text
    if "password" in lowered or "secret" in lowered:
        return "${" not in text
    return False


def _scrub_recorded_secrets() -> None:
    """Remove inline credentials copied into the recovery baseline.

    The add-table operation recorded the connector config verbatim as its
    restore point, and the live connectors carry `database.password` inline.
    That put the Oracle password in plain text in this table (one row on the
    SS deployment at the time of writing). The executor now stores the
    baseline redacted and reads the secret back from the live connector when
    it writes; this removes what was already stored.
    """
    import json

    bind = op.get_bind()
    rows = bind.execute(
        sa.text(
            "SELECT id, recovery FROM cdc_table_operations "
            "WHERE recovery ? 'capture_config'"
        )
    ).fetchall()
    for row_id, recovery in rows:
        recovery = dict(recovery or {})
        capture = dict(recovery.get("capture_config") or {})
        changed = False
        for key, value in list(capture.items()):
            if _is_inline_secret(key, value):
                capture[key] = "__redacted__"
                changed = True
        if changed:
            recovery["capture_config"] = capture
            bind.execute(
                sa.text(
                    "UPDATE cdc_table_operations SET recovery = CAST(:r AS jsonb) "
                    "WHERE id = :id"
                ),
                {"r": json.dumps(recovery), "id": row_id},
            )


def downgrade() -> None:
    op.drop_index(
        "idx_cdc_table_ops_running_lease", table_name="cdc_table_operations"
    )
    op.drop_column("cdc_table_operations", "events")
    op.drop_column("cdc_table_operations", "payload_hash")
    op.drop_column("cdc_table_operations", "action")
    op.drop_column("cdc_table_operations", "attempts")
    op.drop_column("cdc_table_operations", "lease_token")
