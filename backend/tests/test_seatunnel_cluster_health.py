"""Test SeaTunnel Zeta cluster member-count health-check (2026-06-24).

Cluster .96+.94 (2-node). Health-check đếm member để cảnh báo khi 1 node rời
cluster (mất nửa compute âm thầm). Test phần parse member-list + degraded logic.
"""
import pytest

from app.modules.monitoring.health_collector import _seatunnel_cluster_members


class _FakeResp:
    def __init__(self, status_code, payload):
        self.status_code = status_code
        self._payload = payload

    def json(self):
        return self._payload


class _FakeClient:
    """Stub httpx client: trả response cấu hình sẵn cho .get()."""
    def __init__(self, resp=None, raise_exc=None):
        self._resp = resp
        self._raise = raise_exc

    async def get(self, url):
        if self._raise:
            raise self._raise
        return self._resp


# Shape thật từ GET /hazelcast/rest/cluster (đã verify live .96).
_CLUSTER_2 = {
    "members": [
        {"address": "[10.0.0.21]:5801", "localMember": True},
        {"address": "[10.0.0.22]:5801", "localMember": False},
    ],
    "connectionCount": 1,
}


@pytest.mark.asyncio
async def test_cluster_members_parses_two_node():
    client = _FakeClient(_FakeResp(200, _CLUSTER_2))
    count, addrs = await _seatunnel_cluster_members(client, "http://10.0.0.21:5801")
    assert count == 2
    assert addrs == ["10.0.0.21:5801", "10.0.0.22:5801"]


@pytest.mark.asyncio
async def test_cluster_members_single_node_degraded():
    """1 node rời → count=1 < expected=2 ⇒ caller đánh degraded."""
    single = {"members": [{"address": "[10.0.0.21]:5801", "localMember": True}]}
    client = _FakeClient(_FakeResp(200, single))
    count, addrs = await _seatunnel_cluster_members(client, "http://x:5801")
    assert count == 1
    assert addrs == ["10.0.0.21:5801"]
    # Degraded logic (giống _seatunnel_liveness): members < expected
    assert (count < 2) is True


@pytest.mark.asyncio
async def test_cluster_members_endpoint_missing_degrades_soft():
    """404 / shape lạ → (None, []) — KHÔNG làm seatunnel thành down."""
    for resp in (_FakeResp(404, {}), _FakeResp(200, {"nope": 1}), _FakeResp(200, [])):
        count, addrs = await _seatunnel_cluster_members(_FakeClient(resp), "http://x")
        assert count is None
        assert addrs == []


@pytest.mark.asyncio
async def test_cluster_members_exception_soft_fail():
    client = _FakeClient(raise_exc=RuntimeError("conn reset"))
    count, addrs = await _seatunnel_cluster_members(client, "http://x")
    assert count is None and addrs == []
