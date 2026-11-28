"""Server-owned role/navigation matrix.

This matrix deliberately controls application modules (menu + route entry),
not row/column data authorization.  Resource permissions and endpoint role
checks remain the security boundary.  Keeping the two concepts separate
prevents a cosmetic menu toggle from silently granting access to data.
"""
from __future__ import annotations

import re
from copy import deepcopy
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.custom_role import CustomRole
from app.models.user import User
from app.modules.settings.models import SystemSetting
from app.schemas.user import BUILTIN_ROLES as VALID_ROLES


ROLE_LABELS: dict[str, str] = {
    "admin": "Administrator",
    "de": "Data Engineer",
    "da": "Data Analyst",
    "business": "Business User",
    "viewer": "Viewer",
    "system_owner": "System Owner",
    "business_steward": "Business Steward",
    "data_steward": "Data Steward",
    "data_owner": "Data Owner",
}

# ``compatible_roles`` is the safe ceiling imposed by existing backend API
# authorization.  An admin may hide a module from a role, but cannot expose a
# module whose API would reject that role.  To give a DA pipeline capability,
# assign the user the DE role as well; roles are intentionally composable.
MODULES: tuple[dict[str, Any], ...] = (
    {
        "key": "dashboard",
        "label_vi": "Tổng quan",
        "label_en": "Dashboard",
        "route": "/",
        "required": True,
        "compatible_roles": sorted(VALID_ROLES),
    },
    {
        "key": "connections",
        "label_vi": "Kết nối",
        "label_en": "Connections",
        "route": "/connections",
        "compatible_roles": ["admin", "de"],
    },
    {
        "key": "pipelines",
        "label_vi": "Pipelines",
        "label_en": "Pipelines",
        "route": "/pipelines",
        "compatible_roles": ["admin", "de"],
    },
    {
        "key": "workspace",
        "label_vi": "SQL Workspace",
        "label_en": "SQL Workspace",
        "route": "/workspace",
        "compatible_roles": sorted(VALID_ROLES),
    },
    {
        "key": "monitoring",
        "label_vi": "Giám sát",
        "label_en": "Monitoring",
        "route": "/monitoring",
        "compatible_roles": ["admin", "de"],
    },
    {
        "key": "settings",
        "label_vi": "Cài đặt cá nhân",
        "label_en": "Personal Settings",
        "route": "/settings",
        "required": True,
        "compatible_roles": sorted(VALID_ROLES),
    },
)

MODULE_KEYS = frozenset(m["key"] for m in MODULES)
COMPATIBLE_MODULES: dict[str, frozenset[str]] = {
    role: frozenset(
        module["key"] for module in MODULES if role in module["compatible_roles"]
    )
    for role in VALID_ROLES
}

_COMMON = ["dashboard", "workspace", "settings"]
DEFAULT_MATRIX: dict[str, list[str]] = {
    "admin": [m["key"] for m in MODULES],
    "de": [
        "dashboard", "connections", "pipelines", "workspace", "monitoring", "settings",
    ],
    "da": list(_COMMON),
    "business": list(_COMMON),
    "viewer": ["dashboard", "settings"],
    "system_owner": list(_COMMON),
    "business_steward": list(_COMMON),
    "data_steward": list(_COMMON),
    "data_owner": list(_COMMON),
}


def _normalise_matrix(value: Any) -> dict[str, list[str]]:
    """Merge a persisted matrix with defaults and enforce safe ceilings."""
    raw = value if isinstance(value, dict) else {}
    out: dict[str, list[str]] = {}
    for role in sorted(VALID_ROLES):
        configured = raw.get(role, DEFAULT_MATRIX.get(role, []))
        if not isinstance(configured, list):
            configured = DEFAULT_MATRIX.get(role, [])
        allowed = COMPATIBLE_MODULES.get(role, frozenset())
        out[role] = [
            key for key in dict.fromkeys(configured)
            if isinstance(key, str) and key in allowed
        ]
        for required_key in ("dashboard", "settings"):
            if required_key not in out[role]:
                out[role].append(required_key)
    # Admin navigation is a lockout safeguard and is not configurable.
    out["admin"] = [m["key"] for m in MODULES]
    return out


async def load_matrix(db: AsyncSession) -> dict[str, list[str]]:
    row = (
        await db.execute(
            select(SystemSetting).where(
                SystemSetting.section == "access",
                SystemSetting.key == "role_module_matrix",
            )
        )
    ).scalar_one_or_none()
    return _normalise_matrix(row.value if row is not None else None)


async def save_matrix(
    db: AsyncSession,
    matrix: dict[str, list[str]],
    *,
    updated_by,
) -> dict[str, list[str]]:
    normalised = _normalise_matrix(matrix)
    row = (
        await db.execute(
            select(SystemSetting).where(
                SystemSetting.section == "access",
                SystemSetting.key == "role_module_matrix",
            )
        )
    ).scalar_one_or_none()
    if row is None:
        row = SystemSetting(
            section="access",
            key="role_module_matrix",
            value=normalised,
            is_secret=False,
            description="Visible application modules by composable system role",
            updated_by=updated_by,
        )
        db.add(row)
    else:
        row.value = normalised
        row.updated_by = updated_by
    await db.flush()
    return normalised


async def modules_for_user(db: AsyncSession, user: User) -> list[str]:
    matrix = await load_matrix(db)
    custom = await load_custom_roles(db)
    visible: set[str] = set()
    for role in user.roles or []:
        if role in custom:
            # A custom role carries its own module list rather than a matrix
            # row, so narrowing it never depends on the builtin it inherits.
            visible.update(custom[role]["modules"])
        else:
            visible.update(matrix.get(role, []))
    # Preserve stable sidebar order, independent of role assignment order.
    return [m["key"] for m in MODULES if m["key"] in visible]


def defaults_copy() -> dict[str, list[str]]:
    return deepcopy(DEFAULT_MATRIX)


# --------------------------------------------------------------------------
# Custom roles
# --------------------------------------------------------------------------

KEY_PATTERN = re.compile(r"^[a-z][a-z0-9_]{1,31}$")

# Inheriting `admin` would hand out a full bypass of every capability check,
# so a custom role may never name it. Granting admin stays with the
# SUPER_ADMIN_USERNAMES gate (D-Module10-B).
INHERITABLE_ROLES: frozenset[str] = VALID_ROLES - {"admin"}

class CustomRoleError(ValueError):
    """Rejected custom role definition — surfaced as 400/409 by the API."""


async def resolve_effective_roles(
    db: AsyncSession, roles: list[str] | None
) -> list[str]:
    """Assigned roles plus the builtin each custom role inherits.

    Endpoint guards compare against builtin names, so without this a custom
    role would be refused everywhere no matter which modules it shows.

    Read straight from the database rather than a process cache: the API runs
    several uvicorn workers, so a role created by one of them would be
    invisible to the others until a restart, refusing requests at random.
    Accounts holding only builtin roles never reach the query.
    """
    assigned = list(roles or [])
    unknown = [r for r in assigned if r not in VALID_ROLES]
    if not unknown:
        return assigned

    rows = (
        await db.execute(
            select(CustomRole.base_role).where(CustomRole.key.in_(unknown))
        )
    ).scalars().all()
    resolved = list(assigned)
    for base in rows:
        if base not in resolved:
            resolved.append(base)
    return resolved


async def known_role_keys(db: AsyncSession) -> set[str]:
    """Role keys that may be assigned to an account."""
    custom = (await db.execute(select(CustomRole.key))).scalars().all()
    return set(VALID_ROLES) | set(custom)


def _serialise(row: CustomRole) -> dict[str, Any]:
    return {
        "key": row.key,
        "label": row.label,
        "description": row.description,
        "base_role": row.base_role,
        "modules": list(row.modules or []),
    }


async def load_custom_roles(db: AsyncSession) -> dict[str, dict[str, Any]]:
    rows = (
        await db.execute(select(CustomRole).order_by(CustomRole.key))
    ).scalars().all()
    return {row.key: _serialise(row) for row in rows}


def _validate(
    *,
    key: str,
    label: str,
    base_role: str,
    modules: list[str],
    existing_keys: set[str],
    is_update: bool,
) -> list[str]:
    if not is_update:
        if not KEY_PATTERN.match(key):
            raise CustomRoleError(
                "Mã vai trò chỉ gồm chữ thường, số và gạch dưới, bắt đầu bằng "
                "chữ cái, dài 2-32 ký tự."
            )
        if key in VALID_ROLES:
            raise CustomRoleError(
                f"Mã '{key}' trùng vai trò dựng sẵn. Chọn mã khác."
            )
        if key in existing_keys:
            raise CustomRoleError(f"Mã vai trò '{key}' đã tồn tại.")
    if not label.strip():
        raise CustomRoleError("Tên hiển thị không được để trống.")
    if base_role not in INHERITABLE_ROLES:
        raise CustomRoleError(
            f"Vai trò nền không hợp lệ: {base_role}. "
            f"Cho phép: {', '.join(sorted(INHERITABLE_ROLES))}."
        )

    allowed = COMPATIBLE_MODULES.get(base_role, frozenset())
    cleaned = [m for m in dict.fromkeys(modules) if m in MODULE_KEYS]
    incompatible = sorted(set(cleaned) - allowed)
    if incompatible:
        raise CustomRoleError(
            f"Vai trò nền '{base_role}' không có API tương thích với: "
            f"{', '.join(incompatible)}."
        )
    for required_key in ("dashboard", "settings"):
        if required_key not in cleaned:
            cleaned.append(required_key)
    return cleaned


async def create_custom_role(
    db: AsyncSession,
    *,
    key: str,
    label: str,
    description: str | None,
    base_role: str,
    modules: list[str],
    created_by,
) -> dict[str, Any]:
    existing = await load_custom_roles(db)
    cleaned = _validate(
        key=key,
        label=label,
        base_role=base_role,
        modules=modules,
        existing_keys=set(existing),
        is_update=False,
    )
    row = CustomRole(
        key=key,
        label=label.strip(),
        description=(description or "").strip() or None,
        base_role=base_role,
        modules=cleaned,
        created_by=created_by,
    )
    db.add(row)
    await db.flush()
    return _serialise(row)


async def update_custom_role(
    db: AsyncSession,
    key: str,
    *,
    label: str,
    description: str | None,
    base_role: str,
    modules: list[str],
) -> dict[str, Any]:
    row = (
        await db.execute(select(CustomRole).where(CustomRole.key == key))
    ).scalar_one_or_none()
    if row is None:
        raise CustomRoleError(f"Không tìm thấy vai trò '{key}'.")
    cleaned = _validate(
        key=key,
        label=label,
        base_role=base_role,
        modules=modules,
        existing_keys=set(),
        is_update=True,
    )
    row.label = label.strip()
    row.description = (description or "").strip() or None
    row.base_role = base_role
    row.modules = cleaned
    await db.flush()
    return _serialise(row)


async def delete_custom_role(db: AsyncSession, key: str) -> None:
    row = (
        await db.execute(select(CustomRole).where(CustomRole.key == key))
    ).scalar_one_or_none()
    if row is None:
        raise CustomRoleError(f"Không tìm thấy vai trò '{key}'.")

    holders = (
        await db.execute(
            select(User.username)
            .where(User.roles.any(key))
            .order_by(User.username)
            .limit(10)
        )
    ).scalars().all()
    if holders:
        raise CustomRoleError(
            f"Vai trò '{key}' đang gán cho {len(holders)} tài khoản "
            f"({', '.join(holders)}). Gỡ gán trước khi xoá."
        )

    await db.delete(row)
    await db.flush()
