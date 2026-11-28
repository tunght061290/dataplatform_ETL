"""Health snapshot cache — bridge giữa arq cron (writer) và API (reader).

Mục đích: tách collector ra khỏi request path. API `/system/health` chỉ
đọc Redis snapshot, không bao giờ tự collect (trừ cold-start fallback).

Key Redis: `health:snapshot:v1` (JSON, TTL ~ 2.5× chu kỳ cron để tránh
gap ngắn báo stale giả).

Schema cache:
    {
      "metrics": {...trả về từ collect_health_metrics()...},
      "collected_at": "2026-06-09T03:14:15.123Z",
      "collected_at_ts": 1733711655.123,
      "collection_ms": 234,
      "source": "cron" | "api_cold_start"
    }
"""
from __future__ import annotations

import json
import time
from datetime import datetime, timezone

import redis.asyncio as aioredis
import structlog

from app.core.config import settings

log = structlog.get_logger()

SNAPSHOT_KEY = "health:snapshot:v1"
# Cron mỗi 60s → TTL 150s. Sau >60s không có snapshot mới → API đánh dấu
# is_stale=true để FE cảnh báo. Sau >150s → cache hết, API tự collect.
SNAPSHOT_TTL_SEC = 150
STALE_AFTER_SEC = 75  # 1.25× chu kỳ cron — chấp nhận 1 cron miss


async def write_snapshot(metrics: dict, collection_ms: int, source: str = "cron") -> None:
    """Ghi snapshot vào Redis. Best-effort — failure không block cron."""
    now = time.time()
    payload = {
        "metrics": metrics,
        "collected_at": datetime.fromtimestamp(now, tz=timezone.utc).isoformat(),
        "collected_at_ts": now,
        "collection_ms": collection_ms,
        "source": source,
    }
    r: aioredis.Redis | None = None
    try:
        r = aioredis.from_url(str(settings.REDIS_URL), decode_responses=True)
        await r.set(SNAPSHOT_KEY, json.dumps(payload), ex=SNAPSHOT_TTL_SEC)
    except Exception:
        log.warning("health_snapshot.write_failed", exc_info=True)
    finally:
        if r:
            await r.aclose()


async def read_snapshot() -> dict | None:
    """Đọc snapshot từ Redis. Trả None nếu chưa có / Redis lỗi."""
    r: aioredis.Redis | None = None
    try:
        r = aioredis.from_url(str(settings.REDIS_URL), decode_responses=True)
        raw = await r.get(SNAPSHOT_KEY)
        if not raw:
            return None
        return json.loads(raw)
    except Exception:
        log.warning("health_snapshot.read_failed", exc_info=True)
        return None
    finally:
        if r:
            await r.aclose()


def build_response(snapshot: dict | None) -> dict:
    """Build response cho API endpoint.

    Trộn `metrics` với 3 field meta:
    - collected_at, collection_ms: nguyên từ snapshot (null nếu chưa có).
    - age_seconds: tuổi snapshot tính tại request time.
    - is_stale: True khi age > STALE_AFTER_SEC (snapshot lỡ ít nhất 1 chu kỳ).
    """
    if not snapshot:
        return {
            "metrics": _empty_metrics(),
            "collected_at": None,
            "collection_ms": None,
            "age_seconds": None,
            "is_stale": True,
            "source": None,
        }
    age = max(0.0, time.time() - snapshot.get("collected_at_ts", 0.0))
    return {
        "metrics": snapshot.get("metrics", _empty_metrics()),
        "collected_at": snapshot.get("collected_at"),
        "collection_ms": snapshot.get("collection_ms"),
        "age_seconds": round(age, 1),
        "is_stale": age > STALE_AFTER_SEC,
        "source": snapshot.get("source"),
    }


def _empty_metrics() -> dict:
    """Khung metrics rỗng để FE không vỡ shape khi chưa có snapshot nào."""
    return {
        "pg_connections": None,
        "pg_db_size_bytes": None,
        "pg_detail": None,
        "redis_memory_bytes": None,
        "redis_detail": None,
        "minio_buckets": None,
        "starrocks": None,
        "openmetadata": None,
        "dagster": None,
        "host": None,
        "cdc": None,
        "kafka": None,
        "seatunnel": None,
        "iceberg_maintenance": None,
        "nodes": None,
        "minio_capacity": None,
        "host_services": None,
    }
