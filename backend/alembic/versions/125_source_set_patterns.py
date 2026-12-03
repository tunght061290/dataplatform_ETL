"""Source sets in today's keys: member patterns instead of a schema prefix.

Source sets were written for one customer's province copies: members were
every schema ``<schema_prefix><CODE>``, periods months only, and two keys
served that customer's cut-over (``expected_empty``, ``trial_of``). Since
2026-12-03 a set names its members with ``{member}`` anywhere in the schema
or table name, periods may be years or days, and a snapshot may be taken on
every run. This rewrites the stored configurations so the API and the UI see
one shape:

- ``schema_prefix: "CCS_"`` → ``schema: "CCS_{member}"``
- ``period_offset_months`` → ``period_offset``
- ``expected_empty`` and ``trial_of`` are dropped
- a snapshot keeps being taken once a month (``snapshot_every: "month"``)

The application also reads the old keys (``config.legacy_keys``), so a
configuration this migration did not see still loads the same way.
"""
from __future__ import annotations

import json

import sqlalchemy as sa
from alembic import op

revision = "125_source_set_patterns"
down_revision = "124_snapshot_any_window"
branch_labels = None
depends_on = None


def _upgrade(cfg: dict) -> dict:
    out = dict(cfg)
    if "period_offset_months" in out and "snapshot_every" not in out:
        out["snapshot_every"] = "month"
    prefix = out.pop("schema_prefix", None)
    if prefix and not out.get("schema"):
        out["schema"] = f"{str(prefix).strip()}{{member}}"
    if "period_offset_months" in out:
        months = out.pop("period_offset_months")
        out.setdefault("period_offset", months)
    out.pop("expected_empty", None)
    out.pop("trial_of", None)
    return out


def _downgrade(cfg: dict) -> dict:
    out = dict(cfg)
    schema = str(out.get("schema") or "")
    if schema.endswith("{member}") and "{member}" not in schema[:-len("{member}")]:
        out.pop("schema")
        out["schema_prefix"] = schema[: -len("{member}")]
    elif schema and "{member}" not in schema:
        # A single schema was a one-item fixed list.
        out.pop("schema")
        out["schemas"] = [schema]
    if "period_offset" in out:
        out["period_offset_months"] = out.pop("period_offset")
    out.pop("snapshot_every", None)
    out.setdefault("window", "18:00-02:00")
    return out


def _rewrite(change) -> None:
    bind = op.get_bind()
    rows = bind.execute(sa.text(
        "SELECT id, source_set FROM pipeline_tables WHERE jsonb_typeof(source_set) = 'object'"
    )).fetchall()
    for row_id, cfg in rows:
        if isinstance(cfg, str):
            cfg = json.loads(cfg)
        new = change(cfg)
        if new != cfg:
            bind.execute(
                sa.text("UPDATE pipeline_tables SET source_set = CAST(:cfg AS jsonb) WHERE id = :id"),
                {"cfg": json.dumps(new), "id": row_id},
            )


def upgrade() -> None:
    _rewrite(_upgrade)


def downgrade() -> None:
    # A pattern with {member} in the table name, a daily or yearly period
    # or a snapshot taken every run has no older form; such a set is kept as
    # it is (and would not load on the older code).
    _rewrite(_downgrade)
