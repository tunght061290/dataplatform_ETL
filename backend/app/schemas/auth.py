"""Auth Pydantic schemas — Login + Token response."""
from pydantic import BaseModel, Field

from app.schemas.user import UserResponse


class LoginRequest(BaseModel):
    username: str = Field(..., min_length=1, max_length=32)
    # [M1-C1 audit round 3] NHNN TT09 baseline ≥8 ký tự.
    password: str = Field(..., min_length=8, max_length=128)


class RefreshRequest(BaseModel):
    # Optional so cookie-based browser clients sending `{}` (or empty body)
    # don't trip 422 validation before the route reads the httpOnly refresh
    # cookie. A 422 left the UI on "Không kết nối được máy chủ" instead of /login.
    refresh_token: str | None = Field(default=None, min_length=1)


class TokenResponse(BaseModel):
    access_token: str
    refresh_token: str
    token_type: str = "bearer"
    expires_in: int  # seconds
    user: UserResponse
