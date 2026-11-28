"""Schemas for /search/global response."""
from pydantic import BaseModel


class ColumnMatchHit(BaseModel):
    """Wave 1 W1 (2026-05-28) — column-level search snippet."""
    column: str
    snippet: str


class AssetHit(BaseModel):
    fqn: str
    name: str
    type: str  # "table" | "column"
    layer: str | None = None  # raw/mart (post-072 2-layer)
    # 2026-05-18 Search Audit: ES highlight fragments. Shape =
    #   {"name": ["foo<mark>bar</mark>baz"], "description": [...]}
    # FE renders these as `<mark>` markup; falls back to plain `name` if empty.
    highlight: dict[str, list[str]] | None = None
    # Wave 1 W1 (2026-05-28): structured column-description matches —
    # populated when SEARCH_INDEX_COLUMN_DESC=True AND the hit has
    # `columns.description` highlight fragments. Empty otherwise.
    column_matches: list[ColumnMatchHit] = []


class PipelineHit(BaseModel):
    id: str
    name: str
    sink_table: str | None = None
    status: str | None = None
    # Tables of this pipeline the query matched, when it matched a table
    # rather than the pipeline name ("SRC.TABLE → TARGET" or just TARGET).
    matched_tables: list[str] = []


class ConnectionHit(BaseModel):
    id: str
    name: str
    db_type: str


class TransformModelHit(BaseModel):
    """T1.9 (2026-05-16): transform model search hit."""

    id: str
    name: str
    sink_namespace: str | None = None
    sink_table: str | None = None


class SavedQueryHit(BaseModel):
    """T1.9 (2026-05-16): saved SQL workspace query."""

    id: str
    name: str
    description: str | None = None


class ColumnHit(BaseModel):
    """T1.9 (2026-05-17): column search hit from OM column_search_index."""

    name: str
    table_fqn: str
    data_type: str | None = None
    description: str | None = None
    highlight: dict[str, list[str]] | None = None


class UserHit(BaseModel):
    """T1.9 (2026-05-17): platform user search hit from PG."""

    id: str
    username: str
    email: str
    full_name: str | None = None
    role: str | None = None


class GlobalSearchResponse(BaseModel):
    assets: list[AssetHit]
    pipelines: list[PipelineHit]
    connections: list[ConnectionHit]
    # T1.9 extension — Universal Search Cmd+K
    transforms: list[TransformModelHit] = []
    saved_queries: list[SavedQueryHit] = []
    # T1.9 extension (2026-05-17) — columns + users
    columns: list[ColumnHit] = []
    users: list[UserHit] = []
