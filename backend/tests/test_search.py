"""Global search (Ctrl+K palette) — /search/global.

PostgreSQL only: pipelines, connections and saved queries. Each category is
fail-soft, and the response keeps the shape of the earlier federated search
(assets, transforms, columns, users empty) so the palette's contract holds.
"""
from unittest.mock import AsyncMock

import pytest
from httpx import AsyncClient
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.user import User
from app.modules.search.schemas import GlobalSearchResponse
from app.modules.search.service import GlobalSearchService


async def _get_admin_token(client: AsyncClient) -> str:
    res = await client.post(
        "/api/v1/auth/login",
        json={"username": "admin", "password": "Admin@123456"},
    )
    assert res.status_code == 200, res.text
    return res.json()["access_token"]


@pytest.mark.asyncio
async def test_empty_query_returns_every_category_empty(db_session: AsyncSession):
    out = await GlobalSearchService(db=db_session).search("   ")
    assert out == GlobalSearchResponse(
        assets=[], pipelines=[], connections=[], transforms=[],
        saved_queries=[], columns=[], users=[],
    )


@pytest.mark.asyncio
async def test_a_failing_category_returns_empty_not_an_error(db_session: AsyncSession, monkeypatch):
    svc = GlobalSearchService(db=db_session)
    monkeypatch.setattr(svc, "_search_pipelines", AsyncMock(side_effect=RuntimeError("boom")))
    monkeypatch.setattr(svc, "_search_connections", AsyncMock(return_value=[]))
    monkeypatch.setattr(svc, "_search_saved_queries", AsyncMock(return_value=[]))
    out = await svc.search("orders")
    assert out.pipelines == [] and out.assets == [] and out.transforms == []


@pytest.mark.asyncio
async def test_search_endpoint_answers_with_the_palette_shape(
    client: AsyncClient, admin_user: User,
):
    token = await _get_admin_token(client)
    res = await client.get(
        "/api/v1/search/global", params={"q": "zz_no_such_object"},
        headers={"Authorization": f"Bearer {token}"},
    )
    assert res.status_code == 200, res.text
    body = res.json()
    assert set(body) >= {"assets", "pipelines", "connections", "transforms", "saved_queries"}
    assert body["assets"] == [] and body["transforms"] == []


@pytest.mark.asyncio
async def test_one_character_query_is_not_searched(client: AsyncClient, admin_user: User):
    token = await _get_admin_token(client)
    res = await client.get(
        "/api/v1/search/global", params={"q": "a"},
        headers={"Authorization": f"Bearer {token}"},
    )
    assert res.status_code == 200
    assert res.json()["pipelines"] == []


@pytest.mark.asyncio
async def test_connection_found_by_host_database_and_type(db_session: AsyncSession):
    from app.models.connection import Connection

    db_session.add(Connection(
        name="Kho billing", slug="kho_billing", db_type="oracle", host="10.9.8.7",
        port=1521, database_name="BILLPDB", username="r", roles=["source"],
    ))
    await db_session.commit()
    svc = GlobalSearchService(db=db_session)
    for q in ("10.9.8", "billpdb", "oracle", "kho_bill"):
        out = await svc.search(q)
        assert [c.name for c in out.connections] == ["Kho billing"], q
