"""Organization Pydantic schemas — Wave 1."""
from __future__ import annotations

import uuid
from datetime import datetime
from typing import Literal, Optional

from pydantic import BaseModel, ConfigDict, Field

OrgType = Literal["HO", "REGION", "BRANCH", "DEPT"]


class OrgBase(BaseModel):
    code: str = Field(..., min_length=1, max_length=32)
    name: str = Field(..., min_length=1, max_length=200)
    type: OrgType


class OrgCreate(OrgBase):
    parent_id: Optional[uuid.UUID] = None
    manager_user_id: Optional[uuid.UUID] = None


class OrgUpdate(BaseModel):
    name: Optional[str] = Field(default=None, min_length=1, max_length=200)
    manager_user_id: Optional[uuid.UUID] = None


class OrgMove(BaseModel):
    new_parent_id: uuid.UUID


class OrgResponse(OrgBase):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    parent_id: Optional[uuid.UUID] = None
    manager_user_id: Optional[uuid.UUID] = None
    created_at: datetime
    updated_at: datetime


class OrgTreeNode(OrgResponse):
    """Recursive nested tree for `GET /organizations` list endpoint."""

    children: list["OrgTreeNode"] = Field(default_factory=list)


OrgTreeNode.model_rebuild()
