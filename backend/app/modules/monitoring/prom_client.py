"""Async wrapper PromQL HTTP API."""
from __future__ import annotations

from datetime import datetime
from typing import Any

import httpx
import structlog

from app.core.config import settings

logger = structlog.get_logger(__name__)


class PromError(Exception):
    """PromQL query/transport error."""


class PromClient:
    def __init__(self, host: str | None = None, timeout: float = 30.0):
        self.host = (host or settings.PROMETHEUS_HOST).rstrip("/")
        self.timeout = timeout
        self._client: httpx.AsyncClient | None = None

    async def _get_client(self) -> httpx.AsyncClient:
        if not self.host:
            raise PromError("Prometheus not configured (PROMETHEUS_HOST is empty)")
        if self._client is None:
            self._client = httpx.AsyncClient(
                base_url=f"{self.host}/api/v1",
                timeout=self.timeout,
            )
        return self._client

    async def close(self) -> None:
        if self._client:
            await self._client.aclose()
            self._client = None

    async def query(self, promql: str) -> list[dict[str, Any]]:
        """Instant query."""
        client = await self._get_client()
        try:
            resp = await client.get("/query", params={"query": promql})
        except httpx.HTTPError as exc:
            raise PromError(f"Prometheus unreachable: {exc}") from exc
        if resp.status_code >= 400:
            raise PromError(
                f"PromQL HTTP {resp.status_code}: {resp.text[:200]}"
            )
        data = resp.json()
        if data.get("status") != "success":
            raise PromError(data.get("error", "PromQL error"))
        return [
            {
                "labels": r["metric"],
                "value": float(r["value"][1]),
                "timestamp": float(r["value"][0]),
            }
            for r in data["data"]["result"]
            if r.get("value")
        ]

    async def query_range(
        self,
        promql: str,
        start: datetime,
        end: datetime,
        step_seconds: int = 60,
    ) -> list[dict[str, Any]]:
        client = await self._get_client()
        try:
            resp = await client.get(
                "/query_range",
                params={
                    "query": promql,
                    "start": start.timestamp(),
                    "end": end.timestamp(),
                    "step": f"{step_seconds}s",
                },
            )
        except httpx.HTTPError as exc:
            raise PromError(f"Prometheus unreachable: {exc}") from exc
        if resp.status_code >= 400:
            raise PromError(
                f"PromQL HTTP {resp.status_code}: {resp.text[:200]}"
            )
        data = resp.json()
        if data.get("status") != "success":
            raise PromError(data.get("error", "PromQL error"))
        return [
            {
                "labels": r["metric"],
                "values": [(float(v[0]), float(v[1])) for v in r["values"]],
            }
            for r in data["data"]["result"]
        ]

    async def get_targets(self) -> list[dict[str, Any]]:
        client = await self._get_client()
        try:
            resp = await client.get("/targets")
        except httpx.HTTPError as exc:
            raise PromError(f"Prometheus unreachable: {exc}") from exc
        if resp.status_code >= 400:
            raise PromError(f"PromQL HTTP {resp.status_code}")
        data = resp.json()
        return data.get("data", {}).get("activeTargets", [])


_prom: PromClient | None = None


def get_prom_client() -> PromClient:
    global _prom
    if _prom is None:
        _prom = PromClient()
    return _prom


async def close_prom_client() -> None:
    global _prom
    if _prom is not None:
        await _prom.close()
        _prom = None
