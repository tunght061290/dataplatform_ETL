"""Connection slug — technical key tách khỏi display name (C1-C6).

Revision ID: 042_connection_slug
Revises: 041_search_trgm_indices
Create Date: 2026-05-18

Background — Architecture correctness
-------------------------------------
Trước batch này, `connections.name` đóng đôi vai trò:
1. Display name cho user (cho phép VN diacritics: "Kế toán PROD").
2. Technical key cho sink table naming (wizard ghép `{schema}_{table}`,
   nhưng `name` không tham gia → 2 pipeline từ 2 connection cùng source
   table sẽ collision).

Sau migration:
- `connections.name` = display only (vẫn UNIQUE, vẫn user-editable).
- `connections.slug` = technical key (VARCHAR(30), lowercase ASCII,
  IMMUTABLE khi đã có pipeline phụ thuộc — enforced by trigger).
- Wizard build sink_table = `{conn.slug}_{slugify(source_schema)}_{source_table}`
  rồi truncate-with-hash về 63 chars → deterministic + collision-safe.

Existing pipelines giữ nguyên tên sink_table — migration KHÔNG đụng
`pipeline_tables.sink_table`. Chỉ pipeline tạo MỚI dùng formula mới.

Rollback
--------
Đảo ngược toàn bộ: drop trigger, function, index, constraints, column.
"""
import re
import unicodedata
from typing import Sequence, Union

from alembic import op
from sqlalchemy import text


revision: str = "042_connection_slug"
down_revision: Union[str, None] = "041_search_trgm_indices"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


# ─── Slugify helper (copy of app.utils.naming.slugify) ──────────────────
# Alembic chạy KHÔNG có app context — không import từ app.utils để tránh
# circular + để migration self-contained (run được kể cả khi app code đổi).
_VN_MAP = str.maketrans({"đ": "d", "Đ": "d"})
_SLUG_BAD = re.compile(r"[^a-z0-9]+")


def _slugify(text_in: str, max_length: int = 30) -> str:
    if not text_in:
        return "c_unnamed"
    s = text_in.strip().lower().translate(_VN_MAP)
    s = unicodedata.normalize("NFKD", s)
    s = "".join(c for c in s if not unicodedata.combining(c))
    s = _SLUG_BAD.sub("_", s).strip("_")
    s = re.sub(r"_+", "_", s)
    if not s:
        return "c_unnamed"
    if not s[0].isalpha():
        s = "c_" + s
    out = s[:max_length].rstrip("_")
    return out or "c_unnamed"


def upgrade() -> None:
    bind = op.get_bind()

    # 1. ADD COLUMN nullable trước (để backfill).
    op.execute("ALTER TABLE connections ADD COLUMN slug VARCHAR(30)")

    # 2. Backfill: derive slug từ name, dedup bằng `_2`, `_3`, ...
    rows = bind.execute(
        text("SELECT id, name FROM connections ORDER BY created_at")
    ).fetchall()
    used: set[str] = set()
    for row in rows:
        base = _slugify(row.name)
        candidate = base
        i = 2
        while candidate in used:
            # Dedup: thêm `_N` sao cho vẫn ≤ 30 char.
            suffix = f"_{i}"
            keep = 30 - len(suffix)
            candidate = (base[:keep].rstrip("_")) + suffix
            i += 1
        used.add(candidate)
        bind.execute(
            text("UPDATE connections SET slug = :s WHERE id = :id"),
            {"s": candidate, "id": row.id},
        )

    # 3. NOT NULL + UNIQUE + CHECK + INDEX
    op.execute("ALTER TABLE connections ALTER COLUMN slug SET NOT NULL")
    op.execute(
        "ALTER TABLE connections ADD CONSTRAINT connections_slug_unique UNIQUE (slug)"
    )
    op.execute(
        "ALTER TABLE connections ADD CONSTRAINT connections_slug_format "
        "CHECK (slug ~ '^[a-z][a-z0-9_]{1,29}$')"
    )
    op.execute("CREATE INDEX ix_connections_slug ON connections(slug)")

    # 4. Trigger: chặn UPDATE slug khi đã có pipeline phụ thuộc.
    op.execute(
        """
        CREATE OR REPLACE FUNCTION block_connection_slug_change()
        RETURNS trigger AS $$
        DECLARE
            dep_count INTEGER;
        BEGIN
            IF OLD.slug IS DISTINCT FROM NEW.slug THEN
                SELECT COUNT(*) INTO dep_count
                FROM pipelines
                WHERE source_connection_id = NEW.id;
                IF dep_count > 0 THEN
                    RAISE EXCEPTION
                        'Cannot change slug of connection % — % pipeline(s) depend on it',
                        NEW.id, dep_count
                        USING ERRCODE = '23514';
                END IF;
            END IF;
            RETURN NEW;
        END;
        $$ LANGUAGE plpgsql;
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_connections_slug_immutable
        BEFORE UPDATE OF slug ON connections
        FOR EACH ROW EXECUTE FUNCTION block_connection_slug_change();
        """
    )


def downgrade() -> None:
    op.execute("DROP TRIGGER IF EXISTS trg_connections_slug_immutable ON connections")
    op.execute("DROP FUNCTION IF EXISTS block_connection_slug_change()")
    op.execute("DROP INDEX IF EXISTS ix_connections_slug")
    op.execute(
        "ALTER TABLE connections DROP CONSTRAINT IF EXISTS connections_slug_format"
    )
    op.execute(
        "ALTER TABLE connections DROP CONSTRAINT IF EXISTS connections_slug_unique"
    )
    op.execute("ALTER TABLE connections DROP COLUMN IF EXISTS slug")
