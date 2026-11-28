"""Organization ORM model — ABAC Wave 1 (Proposal 001 v2).

4-level org tree (HO → REGION → BRANCH → DEPT). Self-ref parent_id; no LTREE
(recursive CTE in repository layer covers ancestor/descendant queries for
<10K nodes — see D-ABAC-v1.1).
"""
from __future__ import annotations

import uuid
from datetime import datetime
from typing import Optional

from sqlalchemy import CheckConstraint, DateTime, ForeignKey, String, func
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.core.database import Base


class Organization(Base):
    __tablename__ = "organizations"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
    )
    code: Mapped[str] = mapped_column(
        String(32), unique=True, nullable=False, index=True
    )
    name: Mapped[str] = mapped_column(String(200), nullable=False)
    type: Mapped[str] = mapped_column(String(16), nullable=False)

    parent_id: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("organizations.id", ondelete="RESTRICT"),
        nullable=True,
        index=True,
    )
    manager_user_id: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True),
        # [2026-05-28] use_alter + name → break FK cycle với users.org_id
        # cho `Base.metadata.drop_all` (test fixture teardown). Production
        # migrations đã có constraint name riêng nên không bị ảnh hưởng.
        ForeignKey(
            "users.id",
            ondelete="SET NULL",
            use_alter=True,
            name="fk_organizations_manager_user_id",
        ),
        nullable=True,
        index=True,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )

    __table_args__ = (
        CheckConstraint(
            "type IN ('HO','REGION','BRANCH','DEPT')",
            name="ck_organizations_type",
        ),
        CheckConstraint(
            "(type = 'HO' AND parent_id IS NULL) "
            "OR (type <> 'HO' AND parent_id IS NOT NULL)",
            name="ck_organizations_root_consistency",
        ),
    )
