"""Drop the unused ABAC organisation tree and user attributes.

Migrations 068/069 added `organizations` plus five user columns (org_id,
manager_id, department, clearance_level, employee_type) for persona scoping.
The persona/permissions module that read them was removed; nothing checks
them and no screen sets them, so they are dropped (2026-12-02).

The reverse of each earlier migration is reused so the two stay exact
mirrors: upgrade runs 069.downgrade then 068.downgrade, downgrade runs
068.upgrade then 069.upgrade (which also reseeds the HO root).
"""
from __future__ import annotations

import importlib.util
import pathlib
from types import ModuleType

revision = "122_drop_abac_organizations"
down_revision = "121_pipeline_table_read_split"
branch_labels = None
depends_on = None


def _migration(name: str) -> ModuleType:
    path = pathlib.Path(__file__).with_name(f"{name}.py")
    spec = importlib.util.spec_from_file_location(f"_alembic_{name}", path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def upgrade() -> None:
    _migration("069_users_org_columns").downgrade()
    _migration("068_organizations").downgrade()


def downgrade() -> None:
    _migration("068_organizations").upgrade()
    _migration("069_users_org_columns").upgrade()
