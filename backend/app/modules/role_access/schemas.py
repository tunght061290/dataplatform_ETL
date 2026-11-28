from __future__ import annotations

from pydantic import BaseModel, Field, field_validator

from app.schemas.user import BUILTIN_ROLES as VALID_ROLES

from .service import COMPATIBLE_MODULES, MODULE_KEYS


class RoleDefinitionOut(BaseModel):
    key: str
    label: str
    is_builtin: bool = True
    base_role: str | None = None


class CustomRoleOut(BaseModel):
    key: str
    label: str
    description: str | None = None
    base_role: str
    modules: list[str]


class CustomRoleCreate(BaseModel):
    key: str = Field(..., min_length=2, max_length=32)
    label: str = Field(..., min_length=1, max_length=100)
    description: str | None = Field(None, max_length=500)
    base_role: str
    modules: list[str] = Field(default_factory=list)


class CustomRoleUpdate(BaseModel):
    label: str = Field(..., min_length=1, max_length=100)
    description: str | None = Field(None, max_length=500)
    base_role: str
    modules: list[str] = Field(default_factory=list)


class ModuleDefinitionOut(BaseModel):
    key: str
    label_vi: str
    label_en: str
    route: str
    compatible_roles: list[str]
    required: bool = False


class RoleAccessOut(BaseModel):
    roles: list[RoleDefinitionOut]
    modules: list[ModuleDefinitionOut]
    matrix: dict[str, list[str]]
    defaults: dict[str, list[str]]
    custom_roles: list[CustomRoleOut] = Field(default_factory=list)
    inheritable_roles: list[RoleDefinitionOut] = Field(default_factory=list)


class MyModuleAccessOut(BaseModel):
    modules: list[str]


class RoleAccessUpdate(BaseModel):
    matrix: dict[str, list[str]] = Field(default_factory=dict)

    @field_validator("matrix")
    @classmethod
    def validate_matrix(cls, value: dict[str, list[str]]) -> dict[str, list[str]]:
        unknown_roles = sorted(set(value) - VALID_ROLES)
        if unknown_roles:
            raise ValueError(f"Role không hợp lệ: {', '.join(unknown_roles)}")
        for role, modules in value.items():
            unknown_modules = sorted(set(modules) - MODULE_KEYS)
            if unknown_modules:
                raise ValueError(
                    f"Module không hợp lệ cho {role}: {', '.join(unknown_modules)}"
                )
            incompatible = sorted(set(modules) - COMPATIBLE_MODULES[role])
            if incompatible:
                raise ValueError(
                    f"Role {role} không có API tương thích với: "
                    f"{', '.join(incompatible)}"
                )
        return value
