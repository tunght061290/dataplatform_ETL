"""T1.2 + T2.8 smoke tests — Arq worker indexing path.

Targets:
1. `index_query_log` / `index_access_log` fail-soft when ctx['es'] is None
   (worker boots without an ES cluster — queue must still drain).
2. Both tasks call `es.index(...)` with deterministic doc_id when ES is up.
3. Doc-id derivation is stable across calls for the same payload.
"""
from __future__ import annotations

import pytest

from app.queue.tasks.audit_logs import (
    _derive_doc_id,
    index_access_log,
    index_query_log,
)


def test_doc_id_is_deterministic():
    p = {"user_id": "u1", "query_id": "q1", "ts": "2026-05-17T00:00:00"}
    assert _derive_doc_id(p) == _derive_doc_id(p)
    p2 = dict(p, user_id="u2")
    assert _derive_doc_id(p) != _derive_doc_id(p2)


@pytest.mark.asyncio
async def test_index_query_log_stub_when_es_absent():
    out = await index_query_log({"es": None, "job_try": 1}, {"user_id": "u", "query_id": "q", "ts": "t"})
    assert out["stub"] is True
    assert "doc_id" in out


@pytest.mark.asyncio
async def test_index_access_log_stub_when_es_absent():
    out = await index_access_log({"es": None, "job_try": 1}, {"user_id": "u", "query_id": "q", "ts": "t"})
    assert out["stub"] is True


class _FakeES:
    """Minimal AsyncElasticsearch stub recording the index() calls."""

    def __init__(self) -> None:
        self.calls: list[dict] = []

    async def index(self, *, index: str, id: str, document: dict) -> dict:  # noqa: A002
        self.calls.append({"index": index, "id": id, "document": document})
        return {"result": "created", "_id": id}


@pytest.mark.asyncio
async def test_index_query_log_writes_to_es_when_client_present():
    fake = _FakeES()
    payload = {"user_id": "u1", "query_id": "q1", "ts": "2026-05-17T00:00:00", "sql_text": "SELECT 1"}
    out = await index_query_log({"es": fake, "job_try": 1}, payload)
    assert out.get("indexed") is True
    assert len(fake.calls) == 1
    assert fake.calls[0]["index"] == "query-history"
    assert fake.calls[0]["document"]["sql_text"] == "SELECT 1"


@pytest.mark.asyncio
async def test_index_access_log_writes_to_es_when_client_present():
    fake = _FakeES()
    out = await index_access_log(
        {"es": fake, "job_try": 1},
        {"user_id": "u1", "query_id": "q1", "ts": "2026-05-17T00:00:00",
         "tables_accessed": ["public.users"], "operation": "SELECT"},
    )
    assert out.get("indexed") is True
    assert fake.calls[0]["index"] == "access-history"
    assert fake.calls[0]["document"]["tables_accessed"] == ["public.users"]
