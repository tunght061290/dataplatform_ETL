"""Schemas for /search/global response."""
from pydantic import BaseModel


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


class SavedQueryHit(BaseModel):
    """T1.9 (2026-05-16): saved SQL workspace query."""

    id: str
    name: str
    description: str | None = None


class GlobalSearchResponse(BaseModel):
    pipelines: list[PipelineHit]
    connections: list[ConnectionHit]
    saved_queries: list[SavedQueryHit] = []
