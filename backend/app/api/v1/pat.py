"""Personal Access Token API — CRUD for user API keys."""
import hashlib
import secrets
from datetime import datetime, timezone
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy import delete, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.permissions import get_current_user
from app.models.pat import PersonalAccessToken
from app.models.user import User

router = APIRouter(prefix="/users/me/tokens", tags=["pat"])

TOKEN_PREFIX = "dp_pat_"
MAX_TOKENS_PER_USER = 10


class TokenCreate(BaseModel):
    name: str = Field(..., min_length=1, max_length=100)
    expires_in_days: int | None = Field(None, ge=1, le=365)


class TokenOut(BaseModel):
    id: UUID
    name: str
    prefix: str
    expires_at: datetime | None
    last_used_at: datetime | None
    created_at: datetime

    model_config = {"from_attributes": True}


class TokenCreatedOut(TokenOut):
    token: str


@router.get("", response_model=list[TokenOut])
async def list_tokens(
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    stmt = (
        select(PersonalAccessToken)
        .where(PersonalAccessToken.user_id == user.id)
        .order_by(PersonalAccessToken.created_at.desc())
    )
    rows = (await db.execute(stmt)).scalars().all()
    return rows


@router.post("", response_model=TokenCreatedOut, status_code=201)
async def create_token(
    body: TokenCreate,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    count_stmt = select(PersonalAccessToken).where(
        PersonalAccessToken.user_id == user.id
    )
    existing = (await db.execute(count_stmt)).scalars().all()
    if len(existing) >= MAX_TOKENS_PER_USER:
        raise HTTPException(400, f"Tối đa {MAX_TOKENS_PER_USER} token / user")

    raw_token = TOKEN_PREFIX + secrets.token_urlsafe(32)
    token_hash = hashlib.sha256(raw_token.encode()).hexdigest()
    prefix = raw_token[:12]

    expires_at = None
    if body.expires_in_days:
        from datetime import timedelta
        expires_at = datetime.now(timezone.utc) + timedelta(days=body.expires_in_days)

    pat = PersonalAccessToken(
        user_id=user.id,
        name=body.name,
        token_hash=token_hash,
        prefix=prefix,
        expires_at=expires_at,
    )
    db.add(pat)
    await db.flush()

    return TokenCreatedOut(
        id=pat.id,
        name=pat.name,
        prefix=pat.prefix,
        expires_at=pat.expires_at,
        last_used_at=None,
        created_at=pat.created_at,
        token=raw_token,
    )


@router.delete("/{token_id}")
async def delete_token(
    token_id: UUID,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    stmt = delete(PersonalAccessToken).where(
        PersonalAccessToken.id == token_id,
        PersonalAccessToken.user_id == user.id,
    )
    result = await db.execute(stmt)
    if result.rowcount == 0:
        raise HTTPException(404, "Token không tồn tại")
    return {"status": "ok"}
