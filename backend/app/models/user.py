"""User ORM model — theo docs/02_DATABASE_SCHEMA.md + fixes/02 mapping."""
import uuid
from datetime import datetime
from typing import Optional

from sqlalchemy import Boolean, DateTime, ForeignKey, Integer, String, func
from sqlalchemy.dialects.postgresql import ARRAY, INET, UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.core.database import Base


class User(Base):
    __tablename__ = "users"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
    )
    username: Mapped[str] = mapped_column(
        String(32), unique=True, nullable=False, index=True
    )
    email: Mapped[str] = mapped_column(
        String(255), unique=True, nullable=False, index=True
    )
    full_name: Mapped[str] = mapped_column(String(100), nullable=False)
    hashed_password: Mapped[str] = mapped_column(String(255), nullable=False)

    roles: Mapped[list[str]] = mapped_column(
        ARRAY(String(50)),
        nullable=False,
        default=lambda: ["da"],
        server_default="{da}",
    )


    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    note: Mapped[Optional[str]] = mapped_column(String(200), nullable=True)

    last_login_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    last_login_ip: Mapped[Optional[str]] = mapped_column(INET, nullable=True)

    # Sprint G3 — SSO/LDAP
    auth_source: Mapped[str] = mapped_column(
        String(16), nullable=False, default="local", server_default="local"
    )
    ldap_dn: Mapped[Optional[str]] = mapped_column(String(512), nullable=True)

    # ABAC Wave 1 — Proposal 001 v2 (migration 069)
    org_id: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("organizations.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    manager_id: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("users.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    department: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    clearance_level: Mapped[int] = mapped_column(
        Integer, nullable=False, default=1, server_default="1"
    )
    employee_type: Mapped[str] = mapped_column(
        String(16), nullable=False, default="FTE", server_default="FTE"
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )
