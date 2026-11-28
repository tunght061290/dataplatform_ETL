"""Approval requests — Wave A maker-checker queue.

Revision ID: 064_approval_requests
Revises: 063_recon_rule_mode_checksum
Create Date: 2026-05-25

Background
----------
A1 Glossary approval rides OM 1.12's built-in glossary workflow (Flowable
BPMN). OM does NOT ship equivalent built-in workflows for:
  - Table description edits
  - Owner re-assignment
  - Tag / Classification attach (sensitive subset only — Tier*/PII.*/Sensitive.*)

To keep Wave A pre-tag deliverable we model these as native PG entries in
`approval_requests`. Approve = ApprovalService applies the payload to OM
via REST. Reject = discard with audit. The same table is the foundation
for Wave B/C/D post-tag (masking edits / grant role / delete connection /
pipeline edits) — change_type is intentionally open-ended (string, not
enum) so new categories don't require migrations.

Shape
-----
- id            uuid pk
- entity_type   string (e.g. 'table_description', 'asset_owner',
                'classification_tag', 'masking_policy' for Wave B)
- entity_id     string — OM FQN or PG row id, opaque to this table
- entity_label  string — human-readable name for the pending-list UI
                (avoids n×OM lookups when rendering 100 pending rows)
- change_type   string — what kind of mutation
                ('description_edit', 'owner_change', 'tag_attach',
                 'masking_update', etc.)
- payload       jsonb  — the proposed change body (e.g. {"description":"..."})
                Approve handler reads this verbatim → forwards to OM/PG.
- proposer_id   uuid   — FK semantics, not enforced (user could be deleted)
- proposer_email string — denormalised for 4-eyes self-check without joining
- status        string CHECK ('pending','approved','rejected')
- reviewer_id   uuid nullable — populated on resolve
- reviewer_email string nullable
- comment       text nullable — reviewer note
- self_approved bool default false — true when proposer_email == reviewer_email
- override_reason text nullable — required when self_approved=true (soft mode)
- created_at, resolved_at, expires_at — TTL planned for v1.1 (auto-reject
  pending > 30 days). Index for sweep.

CHECKs guarantee the resolve-time fields move in lockstep with status so
the pending-list query can rely on (status='pending' AND reviewer_id IS NULL)
without OR-clauses. self_approved+override_reason consistency also locked
at DB so soft-mode bypass attempts can't slip through.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql


revision: str = "064_approval_requests"
down_revision: Union[str, None] = "063_recon_rule_mode_checksum"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "approval_requests",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True,
                  server_default=sa.text("gen_random_uuid()")),
        sa.Column("entity_type", sa.String(64), nullable=False),
        sa.Column("entity_id", sa.String(512), nullable=False),
        sa.Column("entity_label", sa.String(512), nullable=True),
        sa.Column("change_type", sa.String(64), nullable=False),
        sa.Column("payload", postgresql.JSONB, nullable=False,
                  server_default=sa.text("'{}'::jsonb")),
        sa.Column("proposer_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("proposer_email", sa.String(255), nullable=False),
        sa.Column("status", sa.String(16), nullable=False,
                  server_default="pending"),
        sa.Column("reviewer_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("reviewer_email", sa.String(255), nullable=True),
        sa.Column("comment", sa.Text, nullable=True),
        sa.Column("self_approved", sa.Boolean, nullable=False,
                  server_default=sa.false()),
        sa.Column("override_reason", sa.Text, nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False,
                  server_default=sa.text("now()")),
        sa.Column("resolved_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_check_constraint(
        "ck_approval_status",
        "approval_requests",
        "status IN ('pending','approved','rejected','expired')",
    )
    # Resolve-time fields must move together with status.
    op.create_check_constraint(
        "ck_approval_resolve_consistency",
        "approval_requests",
        "(status = 'pending' AND reviewer_id IS NULL AND resolved_at IS NULL) "
        "OR (status IN ('approved','rejected','expired') AND resolved_at IS NOT NULL)",
    )
    # Soft-mode self-approve requires justification (mirror server check
    # so a hand-crafted INSERT can't bypass).
    op.create_check_constraint(
        "ck_approval_self_override_reason",
        "approval_requests",
        "(self_approved = false) OR "
        "(self_approved = true AND override_reason IS NOT NULL "
        " AND char_length(override_reason) >= 30)",
    )
    op.create_index(
        "ix_approval_pending",
        "approval_requests",
        ["status", "created_at"],
        postgresql_where=sa.text("status = 'pending'"),
    )
    op.create_index(
        "ix_approval_proposer",
        "approval_requests",
        ["proposer_id"],
    )
    op.create_index(
        "ix_approval_entity",
        "approval_requests",
        ["entity_type", "entity_id"],
    )


def downgrade() -> None:
    op.drop_index("ix_approval_entity", table_name="approval_requests")
    op.drop_index("ix_approval_proposer", table_name="approval_requests")
    op.drop_index("ix_approval_pending", table_name="approval_requests")
    op.drop_constraint(
        "ck_approval_self_override_reason",
        "approval_requests",
        type_="check",
    )
    op.drop_constraint(
        "ck_approval_resolve_consistency",
        "approval_requests",
        type_="check",
    )
    op.drop_constraint("ck_approval_status", "approval_requests", type_="check")
    op.drop_table("approval_requests")
