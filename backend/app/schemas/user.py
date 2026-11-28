"""User Pydantic schemas — 3 dạng riêng (Create/Update/Response).

QUY TẮC: Response KHÔNG BAO GIỜ có hashed_password.
"""
import re
from datetime import datetime
from typing import Annotated, Optional
from uuid import UUID

from email_validator import EmailNotValidError, validate_email
from pydantic import AfterValidator, BaseModel, ConfigDict, Field, field_validator

# [RBAC 2026-06-02] Allowlist role hợp lệ. BE trước đây nhận role tuỳ ý (POST/PUT
# tạo được user role "totally_fake_role" → require_roles không bao giờ khớp →
# user mồ côi quyền). Khớp FE ROLE_VALUES + LDAP_DEFAULT_ROLES=['viewer'].
# [2026-07-20] Bổ sung 4 role governance (metadata workflow — states.py
# GOVERNANCE_ROLES). FE UserFormDialog ROLE_VALUES đã offer sẵn nhưng BE chặn
# → không tạo được steward → dropdown gán chủ thể rỗng, workflow kẹt ở onboarding.
BUILTIN_ROLES = frozenset({
    "admin", "de", "da", "business", "viewer",
    "system_owner", "business_steward", "data_steward", "data_owner",
})


_ROLE_KEY = re.compile(r"^[a-z][a-z0-9_]{1,31}$")


def _validate_roles(roles: Optional[list[str]]) -> Optional[list[str]]:
    """Shape only.

    Whether a key actually exists is a database question — admin-defined roles
    live in `custom_roles` — so the endpoint checks membership against the
    database. Doing it here would need a cache, which several uvicorn workers
    cannot keep in step.
    """
    if roles is None:
        return roles
    malformed = [r for r in roles if not _ROLE_KEY.match(r)]
    if malformed:
        raise ValueError(f"Mã vai trò không hợp lệ: {', '.join(malformed)}.")
    return roles


def _validate_email_allow_internal(v: str) -> str:
    """[2026-06-02] Như EmailStr nhưng CHẤP NHẬN domain nội bộ (.local/.corp/
    .internal). email-validator chặn 'special-use/reserved' → admin seed
    `admin@dataplatform.local` không sửa được profile. Vẫn validate shape +
    normalize cho email thường."""
    try:
        return validate_email(v, check_deliverability=False).normalized
    except EmailNotValidError as e:
        msg = str(e).lower()
        if ("special-use" in msg or "reserved" in msg) and re.match(
            r"^[^@\s]+@[^@\s]+\.[^@\s]+$", v
        ):
            return v
        raise ValueError(str(e)) from e


InternalEmailStr = Annotated[str, AfterValidator(_validate_email_allow_internal)]


class UserCreate(BaseModel):
    username: str = Field(..., min_length=3, max_length=32)
    email: InternalEmailStr
    full_name: str = Field(..., min_length=1, max_length=100)
    password: str = Field(..., min_length=8, max_length=128)
    roles: list[str] = Field(default_factory=lambda: ["da"], min_length=1)
    note: Optional[str] = Field(None, max_length=200)

    _check_roles = field_validator("roles")(_validate_roles)


class UserUpdate(BaseModel):
    email: Optional[InternalEmailStr] = None
    full_name: Optional[str] = Field(None, min_length=1, max_length=100)
    roles: Optional[list[str]] = Field(None, min_length=1)
    is_active: Optional[bool] = None
    note: Optional[str] = Field(None, max_length=200)
    # ABAC attributes (migration 069). They drive persona scope and clearance
    # checks but could not be set anywhere. `org_id: null` clears the unit
    # (applied only when the key is sent — see UserService.update).
    org_id: Optional[UUID] = None
    clearance_level: Optional[int] = Field(None, ge=1, le=5)

    _check_roles = field_validator("roles")(_validate_roles)


class UserResponse(BaseModel):
    """Response model — KHÔNG có hashed_password."""

    model_config = ConfigDict(from_attributes=True)

    id: UUID
    username: str
    email: str
    full_name: str
    roles: list[str]
    # Assigned roles plus inherited builtins. The UI must gate on this, not on
    # `roles`, or a custom role loses every screen its base role can reach.
    effective_roles: list[str] = Field(default_factory=list)
    is_active: bool
    note: Optional[str] = None
    auth_source: str = "local"
    org_id: Optional[UUID] = None
    clearance_level: int = 1
    last_login_at: Optional[datetime] = None
    created_at: datetime
    updated_at: datetime


class UserListResponse(BaseModel):
    items: list[UserResponse]
    total: int
    page: int
    pages: int
    # ISS-42: server-wide count so FE doesn't disable Delete/Disable buttons
    # based on the current paginated slice. None when the caller can't compute.
    active_admin_count: Optional[int] = None


class PasswordChangeRequest(BaseModel):
    current_password: str = Field(..., min_length=1)
    new_password: str = Field(..., min_length=8, max_length=128)


class AdminPasswordSetRequest(BaseModel):
    """Admin reset password cho user khác — KHÔNG cần current_password.
    Dùng cho local account (auth_source='local'). LDAP account sẽ bị reject."""

    new_password: str = Field(..., min_length=8, max_length=128)
