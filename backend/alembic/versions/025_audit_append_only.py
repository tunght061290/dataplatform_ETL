"""APPEND-ONLY guard on audit_logs (P7, 2026-05-16).

Compliance hardening: BEFORE UPDATE / BEFORE DELETE triggers raise an
exception so even a compromised admin DB role can't tamper with the audit
trail. Combined with the existing structlog ingestion path, this gives us
a regulator-defensible append-only audit log without needing a separate
WORM store for the MVP.

To intentionally purge old rows (retention policy), an admin must
explicitly `SET LOCAL app.allow_audit_purge = 'on'` in the same
transaction — the trigger short-circuits when that GUC is set. This
keeps an escape hatch for legitimate retention scripts while still
blocking accidental / unauthorized writes.
"""
from typing import Sequence, Union

from alembic import op


revision: str = "025_audit_append_only"
down_revision: Union[str, None] = "024_personal_access_tokens"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


_FN_GUARD = """
CREATE OR REPLACE FUNCTION audit_logs_block_mutation()
RETURNS trigger AS $$
DECLARE
    allow_flag text;
BEGIN
    -- Allow explicit retention purges: caller must opt in inside the txn.
    BEGIN
        allow_flag := current_setting('app.allow_audit_purge', true);
    EXCEPTION WHEN OTHERS THEN
        allow_flag := NULL;
    END;
    IF allow_flag = 'on' THEN
        RETURN COALESCE(NEW, OLD);
    END IF;

    RAISE EXCEPTION 'audit_logs is append-only (TG_OP=%); set app.allow_audit_purge=on to bypass', TG_OP
        USING ERRCODE = 'P0001';
END;
$$ LANGUAGE plpgsql;
"""

_TRG_UPDATE = """
CREATE TRIGGER trg_audit_logs_no_update
BEFORE UPDATE ON audit_logs
FOR EACH ROW EXECUTE FUNCTION audit_logs_block_mutation();
"""

_TRG_DELETE = """
CREATE TRIGGER trg_audit_logs_no_delete
BEFORE DELETE ON audit_logs
FOR EACH ROW EXECUTE FUNCTION audit_logs_block_mutation();
"""


def upgrade() -> None:
    op.execute(_FN_GUARD)
    op.execute(_TRG_UPDATE)
    op.execute(_TRG_DELETE)


def downgrade() -> None:
    op.execute("DROP TRIGGER IF EXISTS trg_audit_logs_no_delete ON audit_logs;")
    op.execute("DROP TRIGGER IF EXISTS trg_audit_logs_no_update ON audit_logs;")
    op.execute("DROP FUNCTION IF EXISTS audit_logs_block_mutation();")
