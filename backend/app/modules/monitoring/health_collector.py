"""Standalone health metric collector — chạy ở BACKGROUND (arq cron).

Collects PG, Redis, MinIO, StarRocks, OpenMetadata, Dagster, and Host metrics.
Each group isolated: failure in one never blocks others.

[2026-06-09] Lightweight redesign:
- PG queries dùng `MonitoringSessionLocal` (pool 2+1 riêng) — không tranh
  connection với request path của user.
- MinIO chuyển sang Prometheus exposition endpoint (`/minio/v2/metrics/...`).
  Fallback `list_objects` chỉ khi Prometheus auth disable. Background-only.
- Collector KHÔNG còn được gọi trực tiếp từ HTTP request — endpoint
  `/system/health` đọc snapshot từ Redis cache (xem `health_snapshot.py`).
"""
from __future__ import annotations

import asyncio
import re
import time

import structlog
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.starrocks_dsn import parse_starrocks_dsn

log = structlog.get_logger()


async def collect_health_metrics(db: AsyncSession | None = None) -> dict:
    """Collect all infrastructure metrics.

    Parameters
    ----------
    db : AsyncSession | None
        If provided (cold-start fallback từ API), reuse for PG queries.
        If None (background cron path), open short-lived session từ
        `MonitoringSessionLocal` — pool RIÊNG, không đụng pool app-api.
    """
    metrics: dict = {}

    await _collect_pg(metrics, db)
    await _collect_pg_detail(metrics, db)
    await _collect_redis(metrics)
    await _collect_runtime(metrics)

    results = await asyncio.gather(
        _minio_metrics(),
        _starrocks_status(),
        _dagster_health(),
        _host_metrics(),
        _seatunnel_liveness(),
        _collect_nodes(),
        _minio_capacity(),
        return_exceptions=True,
    )

    metrics["minio_buckets"] = results[0] if not isinstance(results[0], BaseException) else None
    metrics["starrocks"] = results[1] if not isinstance(results[1], BaseException) else None
    metrics["dagster"] = (
        results[2] if not isinstance(results[2], BaseException)
        else {"status": "down", "daemons": []}
    )
    metrics["host"] = results[3] if not isinstance(results[3], BaseException) else None
    # SeaTunnel: None when not configured → the UI hides the card; an
    # exception counts as down.
    metrics["seatunnel"] = (
        results[4] if not isinstance(results[4], BaseException)
        else {"status": "down", "running_jobs": None}
    )
    metrics["nodes"] = results[5] if not isinstance(results[5], BaseException) else None
    metrics["minio_capacity"] = results[6] if not isinstance(results[6], BaseException) else None
    # Not part of the batch platform; kept as keys so API clients see a stable shape.
    metrics["openmetadata"] = None
    metrics["kafka"] = None
    metrics["cdc"] = None
    metrics["iceberg_maintenance"] = None

    # Cần chạy SAU gather (đọc metrics["nodes"]/dagster/om/seatunnel đã có).
    await _collect_host_services(metrics)

    return metrics


async def _collect_runtime(metrics: dict) -> None:
    """Liveness + cgroup memory of the platform's own processes.

    Lives here rather than in the cron so the API's cold-start path returns
    the same shape — the UI must not have to care which path filled the cache.
    """
    import redis.asyncio as aioredis

    from app.modules.monitoring.runtime_health import read_heartbeats, runtime_to_dict

    try:
        client = aioredis.from_url(str(settings.REDIS_URL), decode_responses=True)
        try:
            metrics["runtime"] = runtime_to_dict(await read_heartbeats(client))
        finally:
            await client.aclose()
    except Exception:  # noqa: BLE001
        log.debug("runtime_metrics.failed", exc_info=True)
        metrics["runtime"] = None


# ── Service inventory per host — "tool nào trên máy nào + trạng thái" ─────

# Which platform services run on which monitored host, keyed by the
# node_exporter `instance` label: MONITORING_HOST_SERVICES in .env, a JSON
# object such as {"etl-app":["postgresql","redis","fastapi","worker","dagster"],
# "seatunnel-1":["seatunnel","node_exporter"]}. Empty = the nodes card shows
# hosts without a service list.
_SERVICE_LABELS = {
    "postgresql": "PostgreSQL", "redis": "Redis", "fastapi": "FastAPI (API)",
    "worker": "Worker (arq)", "dagster": "Dagster", "prometheus": "Prometheus",
    "node_exporter": "node_exporter", "elasticsearch": "Elasticsearch",
    "seatunnel": "SeaTunnel",
}


def _host_service_map() -> dict[str, list[str]]:
    import json

    raw = (getattr(settings, "MONITORING_HOST_SERVICES", "") or "").strip()
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
    except ValueError:
        log.warning("monitoring_host_services.invalid_json")
        return {}
    if not isinstance(parsed, dict):
        return {}
    return {
        str(host): [k for k in keys if k in _SERVICE_LABELS]
        for host, keys in parsed.items()
        if isinstance(keys, list)
    }


async def _collect_host_services(metrics: dict) -> None:
    """Xây inventory: mỗi host chạy tool gì + trạng thái từng tool.

    Status lấy từ health ĐÃ collect (PG/Redis/Dagster/OM/SeaTunnel) + node_exporter
    (từ metrics["nodes"]) + Prometheus up{} (fastapi/prometheus) + ES ping. Worker
    = up (cron này CHẠY trong worker). KHÔNG probe nặng thêm.
    """
    host_map = _host_service_map()
    if not host_map:
        metrics["host_services"] = None
        return
    try:
        status: dict[str, str] = {
            "postgresql": "up" if metrics.get("pg_connections") is not None else "down",
            "redis": "up" if metrics.get("redis_memory_bytes") is not None else "down",
            "worker": "up",  # cron chạy trong worker → worker sống
        }
        dag = metrics.get("dagster")
        status["dagster"] = "up" if isinstance(dag, dict) and dag.get("status") == "up" else "down"
        st = metrics.get("seatunnel")
        status["seatunnel"] = (
            "unknown" if st is None
            else ("up" if isinstance(st, dict) and st.get("status") == "up" else "down")
        )

        # node_exporter up per host (từ nodes)
        node_up = {
            n["instance"]: bool(n.get("up"))
            for n in (metrics.get("nodes") or {}).get("nodes", [])
        }

        # Prometheus up{} → fastapi-app + prometheus
        prom_up: dict[str, bool] = {}
        try:
            from app.modules.monitoring.prom_client import PromClient

            p = PromClient(timeout=4)
            try:
                for row in await p.query("up"):
                    job = (row.get("labels") or {}).get("job")
                    if job:
                        prom_up[job] = (row.get("value") or 0) >= 1
            finally:
                await p.close()
        except Exception:
            pass
        status["fastapi"] = (
            "up" if prom_up.get("fastapi-app")
            else ("down" if "fastapi-app" in prom_up else "unknown")
        )
        # Prometheus sống nếu query trả về bất kỳ kết quả nào
        status["prometheus"] = "up" if prom_up else "unknown"

        # Elasticsearch ping (light)
        status["elasticsearch"] = await _es_ping()

        result: dict[str, list] = {}
        for host, keys in host_map.items():
            if host not in node_up:
                continue  # host chưa giám sát (chưa có node_exporter)
            svcs = []
            for k in keys:
                s = ("up" if node_up.get(host) else "down") if k == "node_exporter" else status.get(k, "unknown")
                svcs.append({"key": k, "name": _SERVICE_LABELS[k], "status": s})
            result[host] = svcs
        metrics["host_services"] = result or None
    except Exception:
        log.debug("host_services.failed", exc_info=True)
        metrics["host_services"] = None


async def _es_ping() -> str:
    import httpx

    url = getattr(settings, "ES_URL", None)
    if not url:
        return "unknown"
    try:
        async with httpx.AsyncClient(timeout=3) as client:
            r = await client.get(f"{url.rstrip('/')}/_cluster/health")
        return "up" if r.status_code == 200 else "down"
    except Exception:
        return "down"


# ── Individual collectors ────────────────────────────────────────────────


async def _collect_pg(metrics: dict, db: AsyncSession | None) -> None:
    try:
        if db is not None:
            row = (await db.execute(text("SELECT count(*) FROM pg_stat_activity"))).scalar()
            metrics["pg_connections"] = float(row or 0)
            row = (await db.execute(text("SELECT pg_database_size(current_database())"))).scalar()
            metrics["pg_db_size_bytes"] = float(row or 0)
        else:
            # [2026-06-09] Background path — dùng pool riêng (MonitoringSessionLocal).
            from app.core.database import MonitoringSessionLocal

            async with MonitoringSessionLocal() as session:
                row = (await session.execute(text("SELECT count(*) FROM pg_stat_activity"))).scalar()
                metrics["pg_connections"] = float(row or 0)
                row = (await session.execute(text("SELECT pg_database_size(current_database())"))).scalar()
                metrics["pg_db_size_bytes"] = float(row or 0)
    except Exception:
        log.exception("health_collector.pg_failed")
        metrics["pg_connections"] = None
        metrics["pg_db_size_bytes"] = None


_PG_DETAIL_SQL = text(
    """
    SELECT
      (SELECT sum(blks_hit)  FROM pg_stat_database WHERE datname = current_database()) AS blks_hit,
      (SELECT sum(blks_read) FROM pg_stat_database WHERE datname = current_database()) AS blks_read,
      (SELECT sum(deadlocks) FROM pg_stat_database WHERE datname = current_database()) AS deadlocks,
      (SELECT sum(xact_commit)   FROM pg_stat_database WHERE datname = current_database()) AS commits,
      (SELECT sum(xact_rollback) FROM pg_stat_database WHERE datname = current_database()) AS rollbacks,
      (SELECT count(*) FROM pg_stat_replication) AS repl_clients,
      (SELECT count(*) FROM pg_locks WHERE NOT granted) AS locks_waiting,
      (SELECT count(*) FROM pg_stat_activity WHERE state = 'idle in transaction') AS idle_in_txn,
      (SELECT coalesce(extract(epoch FROM max(now() - query_start)), 0)
         FROM pg_stat_activity
        WHERE state = 'active' AND backend_type = 'client backend') AS longest_active_sec,
      current_setting('max_connections')::int AS max_connections
    """
)


async def _collect_pg_detail(metrics: dict, db: AsyncSession | None) -> None:
    """PG chiều sâu — cache hit, locks, deadlocks, replication, idle-txn.

    Tất cả đọc từ pg_stat_* views (đã indexed, µs). Best-effort: lỗi →
    metrics["pg_detail"]=None, KHÔNG ảnh hưởng pg_connections cơ bản.
    """
    async def _run(session: AsyncSession) -> dict:
        r = (await session.execute(_PG_DETAIL_SQL)).mappings().first()
        hit = float(r["blks_hit"] or 0)
        read = float(r["blks_read"] or 0)
        cache_hit_ratio = hit / (hit + read) if (hit + read) > 0 else None
        commits = float(r["commits"] or 0)
        rollbacks = float(r["rollbacks"] or 0)
        rollback_ratio = (
            rollbacks / (commits + rollbacks) if (commits + rollbacks) > 0 else None
        )
        return {
            "cache_hit_ratio": cache_hit_ratio,
            "deadlocks": int(r["deadlocks"] or 0),
            "rollback_ratio": rollback_ratio,
            "replication_clients": int(r["repl_clients"] or 0),
            "locks_waiting": int(r["locks_waiting"] or 0),
            "idle_in_transaction": int(r["idle_in_txn"] or 0),
            "longest_active_sec": round(float(r["longest_active_sec"] or 0), 1),
            # Server limit, so the gauge scale is real instead of a fixed 300.
            "max_connections": int(r["max_connections"] or 0) or None,
        }

    try:
        if db is not None:
            metrics["pg_detail"] = await _run(db)
        else:
            from app.core.database import MonitoringSessionLocal

            async with MonitoringSessionLocal() as session:
                metrics["pg_detail"] = await _run(session)
    except Exception:
        log.debug("health_collector.pg_detail_failed", exc_info=True)
        metrics["pg_detail"] = None


async def _collect_redis(metrics: dict) -> None:
    import redis.asyncio as aioredis

    try:
        r = aioredis.from_url(str(settings.REDIS_URL))
        # 1 INFO lấy đủ memory + stats + clients (đã làm cho memory; mở rộng).
        info = await r.info()
        metrics["redis_memory_bytes"] = float(info.get("used_memory", 0))

        hits = float(info.get("keyspace_hits", 0))
        misses = float(info.get("keyspace_misses", 0))
        hit_rate = hits / (hits + misses) if (hits + misses) > 0 else None
        # maxmemory=0 nghĩa là KHÔNG giới hạn → None (FE dùng để set max gauge đúng).
        maxmem = int(info.get("maxmemory", 0)) or None
        metrics["redis_detail"] = {
            "hit_rate": hit_rate,
            "evicted_keys": int(info.get("evicted_keys", 0)),
            "connected_clients": int(info.get("connected_clients", 0)),
            "ops_per_sec": int(info.get("instantaneous_ops_per_sec", 0)),
            "mem_fragmentation_ratio": float(info.get("mem_fragmentation_ratio", 0)) or None,
            "uptime_days": round(float(info.get("uptime_in_seconds", 0)) / 86400, 1),
            "maxmemory_bytes": maxmem,
        }
        await r.aclose()
    except Exception:
        metrics["redis_memory_bytes"] = None
        metrics["redis_detail"] = None


# ── Kafka / SeaTunnel liveness — light probe, KHÔNG đụng nguồn ────────────


async def _seatunnel_liveness() -> dict | None:
    """SeaTunnel Zeta cluster reachability + số job đang chạy.

    GET /hazelcast/rest/maps/running-jobs (rẻ, trả mảng job). Chỉ probe khi
    có cấu hình CDC-via-Kafka HOẶC có pipeline CDC (suy ra từ việc app dùng
    SeaTunnel). Để đơn giản + an toàn: luôn probe nếu SEATUNNEL_API_URL set,
    nhưng timeout chặt 4s và degrade êm.
    """
    import httpx

    base = (settings.SEATUNNEL_API_URL or "").rstrip("/")
    if not base:
        return None

    url = f"{base}/hazelcast/rest/maps/running-jobs"
    try:
        async with httpx.AsyncClient(timeout=4) as client:
            resp = await client.get(url)
            # [2026-06-24] Cluster member-count: Zeta .96+.94 là 2-node; nếu 1
            # node rời cluster (crash/network) thì submit vào .96 vẫn "up" nhưng
            # mất nửa compute (CDC+batch chạy chậm/đói slot) — KHÔNG ai biết.
            # /hazelcast/rest/cluster trả member-list → đếm + cảnh báo degraded.
            members, member_addrs = await _seatunnel_cluster_members(client, base)
        # [2026-06-09] BẤT KỲ HTTP response nào = REST server sống = cluster up.
        # Path running-jobs có thể đổi giữa 2.3.x; 404/400 vẫn nghĩa là Zeta
        # REST đang phục vụ. Chỉ connect-error/timeout (except bên dưới) mới
        # coi là down → tránh false-down khi endpoint path khác.
        running_jobs = None
        if resp.status_code == 200:
            try:
                data = resp.json()
                if isinstance(data, list):
                    running_jobs = len(data)
            except ValueError:
                running_jobs = None
        expected = settings.SEATUNNEL_CLUSTER_EXPECTED_MEMBERS
        degraded = members is not None and members < expected
        if degraded:
            log.warning(
                "seatunnel_cluster_degraded",
                members=members,
                expected=expected,
                member_addrs=member_addrs,
            )
        return {
            "status": "up",
            "running_jobs": running_jobs,
            "cluster_members": members,
            "cluster_members_expected": expected,
            "cluster_member_addrs": member_addrs,
            "cluster_degraded": degraded,
        }
    except Exception:
        log.debug("seatunnel_liveness.down", exc_info=True)
        return {"status": "down", "running_jobs": None}


async def _seatunnel_cluster_members(client, base: str) -> tuple[int | None, list[str]]:
    """Đếm member của Zeta cluster qua /hazelcast/rest/cluster.

    Trả (count, [addr,...]). (None, []) nếu endpoint không có/không parse được
    — degrade êm, KHÔNG làm seatunnel thành 'down' (REST vẫn sống). Best-effort.
    """
    try:
        r = await client.get(f"{base}/hazelcast/rest/cluster")
        if r.status_code != 200:
            return None, []
        data = r.json()
        members = data.get("members") if isinstance(data, dict) else None
        if not isinstance(members, list):
            return None, []
        # address dạng "[10.0.0.21]:5801" → "10.0.0.21:5801" (bỏ ngoặc,
        # KHÔNG dùng strip vì `]` nằm GIỮA chuỗi).
        addrs = [
            str(m.get("address", "")).replace("[", "").replace("]", "")
            for m in members
            if isinstance(m, dict)
        ]
        return len(members), addrs
    except Exception:
        log.debug("seatunnel_cluster_members.unavailable", exc_info=True)
        return None, []


# ── MinIO: prefer Prometheus endpoint, fallback to list_objects ──────────

_PROM_LINE_RE = re.compile(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{[^}]*\})?\s+([0-9eE+\-.NaNinf]+)')
_PROM_LABEL_RE = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"')


def _parse_prom_text(body: str) -> list[tuple[str, dict[str, str], float]]:
    """Parse Prometheus text exposition → [(metric, labels, value), ...]."""
    out: list[tuple[str, dict[str, str], float]] = []
    for raw in body.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        m = _PROM_LINE_RE.match(line)
        if not m:
            continue
        name, label_block, value_str = m.group(1), m.group(2), m.group(3)
        try:
            value = float(value_str)
        except ValueError:
            continue
        labels: dict[str, str] = {}
        if label_block:
            for lm in _PROM_LABEL_RE.finditer(label_block):
                labels[lm.group(1)] = lm.group(2)
        out.append((name, labels, value))
    return out


async def _minio_metrics() -> list[dict] | None:
    """MinIO bucket info cho health card — LIGHTWEIGHT, không scan object.

    [2026-06-09 audit] BỎ list_objects_v2 fallback. Lý do: trên MinIO external
    DÙNG CHUNG (.127), enumerate 1000 object/bucket × N bucket mỗi 60s tốn
    ~630ms VÀ cho size SAI (capped → chỉ tính 1000 object đầu, vd iceberg báo
    354KB thay vì thực tế). Vi phạm nguyên tắc "giám sát không gây tải nền tảng".

    Hai đường, đều O(1)/rẻ:
    - Path 1: scrape Prometheus endpoint MinIO (`/minio/v2/metrics/bucket`) —
      size + object count CHÍNH XÁC, O(1) (cần MINIO_PROMETHEUS_AUTH_TYPE=public).
    - Path 2 (fallback): chỉ `list_buckets()` (1 call ~10ms) → tên bucket +
      reachability. size/object = None (KHÔNG scan). Size chính xác xem trang
      Storage Analytics (đọc Iceberg snapshot metadata, O(1) per-table).
    """
    import httpx

    endpoint = (settings.S3_ENDPOINT or "").rstrip("/")
    if not endpoint:
        return None

    # ── Path 1: MinIO Prometheus exposition (size chính xác, O(1)) ─────
    try:
        async with httpx.AsyncClient(timeout=5) as client:
            resp = await client.get(f"{endpoint}/minio/v2/metrics/bucket")
        if resp.status_code == 200 and resp.text:
            metrics = _parse_prom_text(resp.text)
            sizes: dict[str, float] = {}
            counts: dict[str, float] = {}
            for name, labels, value in metrics:
                bucket = labels.get("bucket")
                if not bucket:
                    continue
                if name == "minio_bucket_usage_total_bytes":
                    sizes[bucket] = value
                elif name == "minio_bucket_usage_object_total":
                    counts[bucket] = value
            if sizes or counts:
                buckets = sorted(set(sizes) | set(counts))
                return [
                    {
                        "name": b,
                        "size_bytes": int(sizes.get(b, 0)),
                        "object_count": int(counts.get(b, 0)),
                        "capped": False,
                        "source": "prometheus",
                    }
                    for b in buckets
                ]
            return []
    except Exception:
        log.debug("minio.prom_scrape_failed_fallback_list_buckets")

    # ── Path 2: list_buckets ONLY (reachability + tên, KHÔNG scan object) ─
    def _fetch() -> list[dict]:
        s3 = _get_s3_client()
        return [
            {
                "name": b["Name"],
                "size_bytes": None,
                "object_count": None,
                "capped": False,
                "source": "list_buckets",
            }
            for b in s3.list_buckets()["Buckets"]
        ]

    return await asyncio.get_event_loop().run_in_executor(None, _fetch)


async def _minio_capacity() -> dict | None:
    """Dung lượng MinIO toàn cụm + per-node — KHÔNG quét object, O(1).

    [2026-06-10] Đọc MinIO Prometheus metrics (`/minio/v2/metrics/cluster` +
    `/minio/v2/metrics/node`) qua bearer token (settings.S3_METRICS_BEARER_TOKEN).
    Mục đích: biết cụm còn bao nhiêu để xin cấp thêm.

    GOTCHA endpoint qua HAProxy LB (.127): `cluster` trả số liệu TOÀN CỤM tin cậy
    (usable/raw total+free, drives/nodes online/offline). `node` chỉ trả node mà
    LB route tới (1 node/lần) → per-node KHÔNG đủ. Vì vậy: chỉ hiển thị per-node
    khi gom đủ TẤT CẢ node (len(nodes) == nodes_online); thiếu → bỏ, dùng cluster.

    403/không token → None → FE ẩn card. KHÔNG dùng S3 service account để quét.
    """
    import httpx

    endpoint = (settings.S3_ENDPOINT or "").rstrip("/")
    if not endpoint:
        return None

    headers = {}
    token = getattr(settings, "S3_METRICS_BEARER_TOKEN", "")
    if token:
        headers["Authorization"] = f"Bearer {token}"

    async def _scrape(path: str) -> list[tuple[str, dict, float]]:
        async with httpx.AsyncClient(timeout=5) as client:
            r = await client.get(endpoint + path, headers=headers)
        if r.status_code != 200 or not r.text:
            return []
        return _parse_prom_text(r.text)

    try:
        # [2026-06-10 audit] CHỈ fetch cluster — qua HAProxy LB endpoint `node`
        # luôn bị guard bỏ (chỉ thấy 1 node), fetch nó (~55KB) là lãng phí. Khi
        # nào scrape trực tiếp backend mới bật lại node_metrics.
        node_metrics: list = []
        cluster_metrics = await _scrape("/minio/v2/metrics/cluster")
    except Exception:
        log.debug("minio_capacity.scrape_failed", exc_info=True)
        return None

    # ── Per-server: gộp các drive theo nhãn `server` ───────────────────
    # MinIO: minio_node_drive_{total,used,free}_bytes{server,drive}
    per_server: dict[str, dict[str, float]] = {}
    for name, labels, value in node_metrics:
        server = labels.get("server") or labels.get("instance")
        if not server:
            continue
        s = per_server.setdefault(server, {"total": 0.0, "used": 0.0, "free": 0.0, "drives": 0})
        if name.endswith("drive_total_bytes"):
            s["total"] += value
            s["drives"] += 1
        elif name.endswith("drive_used_bytes"):
            s["used"] += value
        elif name.endswith("drive_free_bytes"):
            s["free"] += value

    nodes = []
    for server in sorted(per_server):
        s = per_server[server]
        total = s["total"]
        # used có thể thiếu ở vài version → suy ra từ total-free
        used = s["used"] if s["used"] > 0 else max(0.0, total - s["free"])
        free = s["free"] if s["free"] > 0 else max(0.0, total - used)
        used_pct = round(used / total * 100, 1) if total > 0 else None
        nodes.append({
            "server": server,
            "drives": int(s["drives"]) or None,
            "total_bytes": int(total),
            "used_bytes": int(used),
            "free_bytes": int(free),
            "used_pct": used_pct,
        })

    # ── Cluster tổng (usable sau erasure-code + raw) + online/offline ──
    cluster: dict = {}
    for name, _labels, value in cluster_metrics:
        if name.endswith("capacity_usable_total_bytes"):
            cluster["usable_total_bytes"] = int(value)
        elif name.endswith("capacity_usable_free_bytes"):
            cluster["usable_free_bytes"] = int(value)
        elif name.endswith("capacity_raw_total_bytes"):
            cluster["raw_total_bytes"] = int(value)
        elif name.endswith("capacity_raw_free_bytes"):
            cluster["raw_free_bytes"] = int(value)
        elif name.endswith("drive_online_total"):
            cluster["drives_online"] = int(value)
        elif name.endswith("drive_offline_total"):
            cluster["drives_offline"] = int(value)
        elif name.endswith("nodes_online_total"):
            cluster["nodes_online"] = int(value)
        elif name.endswith("nodes_offline_total"):
            cluster["nodes_offline"] = int(value)
    if "usable_total_bytes" in cluster and "usable_free_bytes" in cluster:
        ut = cluster["usable_total_bytes"]
        cluster["usable_used_pct"] = (
            round((ut - cluster["usable_free_bytes"]) / ut * 100, 1) if ut > 0 else None
        )
    if "raw_total_bytes" in cluster and "raw_free_bytes" in cluster:
        rt = cluster["raw_total_bytes"]
        cluster["raw_used_pct"] = (
            round((rt - cluster["raw_free_bytes"]) / rt * 100, 1) if rt > 0 else None
        )

    # Per-node chỉ tin cậy khi gom ĐỦ tất cả node. Qua LB ta chỉ thấy 1 node/lần
    # → len(nodes) < nodes_online → bỏ per-node, chỉ dùng cluster (vẫn đủ để
    # quyết định xin cấp thêm). Khi nào scrape trực tiếp từng backend mới đủ node.
    nodes_online = cluster.get("nodes_online")
    if nodes_online and len(nodes) < nodes_online:
        nodes = []

    if not nodes and not cluster:
        return None
    return {"nodes": nodes, "cluster": cluster or None}


_s3_client = None


def _get_s3_client():
    """boto3 S3 client cached module-level. Tạo client tốn ~107ms (load service
    models) → tái dùng giữa các cron cycle. boto3 client thread-safe."""
    global _s3_client
    if _s3_client is None:
        import boto3

        _s3_client = boto3.client(
            "s3",
            endpoint_url=settings.S3_ENDPOINT,
            aws_access_key_id=settings.S3_ACCESS_KEY,
            aws_secret_access_key=settings.S3_SECRET_KEY,
            region_name="us-east-1",
        )
    return _s3_client


def _parse_pct(raw: object) -> float | None:
    """'12.34 %' / '12.34' / 12.34 → 12.34. None nếu không parse được."""
    if raw is None:
        return None
    try:
        return round(float(str(raw).replace("%", "").strip()), 2)
    except (ValueError, TypeError):
        return None


def _parse_int(raw: object) -> int | None:
    try:
        return int(str(raw).strip())
    except (ValueError, TypeError):
        return None


_SIZE_UNITS = {"B": 1, "KB": 1024, "MB": 1024**2, "GB": 1024**3, "TB": 1024**4, "PB": 1024**5}
_SIZE_RE = re.compile(r"([\d.]+)\s*([KMGTP]?B)", re.IGNORECASE)


def _parse_size_to_bytes(s: str) -> float | None:
    """'2.2TB' / '10.1GB' / '512MB' → bytes. None nếu không parse được."""
    if not s:
        return None
    m = _SIZE_RE.match(s.strip())
    if not m:
        return None
    try:
        return float(m.group(1)) * _SIZE_UNITS.get(m.group(2).upper(), 1)
    except (ValueError, TypeError):
        return None


_DATACACHE_DISK_RE = re.compile(r"DiskUsage:\s*([\d.]+\s*[KMGTP]?B)\s*/\s*([\d.]+\s*[KMGTP]?B)", re.IGNORECASE)
_DATACACHE_MEM_RE = re.compile(r"MemUsage:\s*([\d.]+\s*[KMGTP]?B)\s*/\s*([\d.]+\s*[KMGTP]?B)", re.IGNORECASE)
_DATACACHE_STATUS_RE = re.compile(r"Status:\s*(\w+)", re.IGNORECASE)


def _parse_datacache(raw: object) -> dict | None:
    """Parse cột DataCacheMetrics của StarRocks BE/CN.

    Format: 'Status: Normal, DiskUsage: 2.2TB/2.2TB, MemUsage: 10.1GB/10.1GB'.
    DataCache = cache local (NVMe + RAM) dữ liệu lakehouse trên node compute —
    "backend trên Lake lưu đĩa". Trả % dùng đĩa/RAM cache + trạng thái.
    """
    if not raw:
        return None
    text_raw = str(raw)
    disk = _DATACACHE_DISK_RE.search(text_raw)
    mem = _DATACACHE_MEM_RE.search(text_raw)
    status = _DATACACHE_STATUS_RE.search(text_raw)
    if not disk and not mem:
        return None

    out: dict = {"status": status.group(1) if status else None}
    if disk:
        used = _parse_size_to_bytes(disk.group(1))
        total = _parse_size_to_bytes(disk.group(2))
        out["disk_used_bytes"] = int(used) if used is not None else None
        out["disk_total_bytes"] = int(total) if total is not None else None
        out["disk_used_pct"] = (
            round(used / total * 100, 1) if used is not None and total else None
        )
    if mem:
        mused = _parse_size_to_bytes(mem.group(1))
        mtotal = _parse_size_to_bytes(mem.group(2))
        out["mem_used_pct"] = (
            round(mused / mtotal * 100, 1) if mused is not None and mtotal else None
        )
    return out


async def _starrocks_status() -> dict | None:
    import aiomysql

    if not settings.STARROCKS_URL:
        return None
    cfg = parse_starrocks_dsn(settings.STARROCKS_URL)
    conn = await aiomysql.connect(
        **cfg.aiomysql_kwargs(connect_timeout=10),
        db=cfg.database or "information_schema",
    )
    try:
        async with conn.cursor() as cur:
            await cur.execute("SHOW FRONTENDS")
            fe_rows = await cur.fetchall()
            fe_cols = [d[0] for d in cur.description]
            frontends = [
                {
                    "name": dict(zip(fe_cols, r)).get("Name", ""),
                    "host": dict(zip(fe_cols, r)).get("IP", dict(zip(fe_cols, r)).get("Host", "")),
                    "alive": str(dict(zip(fe_cols, r)).get("Alive", "")).lower() == "true",
                }
                for r in fe_rows
            ]
            await cur.execute("SHOW BACKENDS")
            be_rows = await cur.fetchall()
            be_cols = [d[0] for d in cur.description]
            backends = [_starrocks_node(dict(zip(be_cols, r)), is_be=True) for r in be_rows]
            # [2026-06-02] StarRocks 4.0 compute-storage-separated (shared-data)
            # dùng COMPUTE NODES thay vì BACKENDS → SHOW BACKENDS trả rỗng nhưng
            # cụm vẫn alive. Query thêm CN để health không báo DOWN giả.
            compute_nodes = []
            try:
                await cur.execute("SHOW COMPUTE NODES")
                cn_rows = await cur.fetchall()
                cn_cols = [d[0] for d in cur.description]
                compute_nodes = [
                    _starrocks_node(dict(zip(cn_cols, r)), is_be=False) for r in cn_rows
                ]
            except Exception:
                # Cụm shared-nothing (chỉ BE) có thể không hỗ trợ lệnh này — bỏ qua.
                compute_nodes = []
    finally:
        conn.close()
    return {"frontends": frontends, "backends": backends, "compute_nodes": compute_nodes}


def _starrocks_node(d: dict, *, is_be: bool) -> dict:
    """Map 1 BE/CN row → node dict gồm resource metrics.

    BE (shared-nothing/local) có disk (UsedPct/MaxDiskUsedPct); CN (shared-data)
    không có local storage → disk None. Cả hai có mem/cpu/queries/tablets.
    """
    node = {
        "name": str(d.get("BackendId") or d.get("ComputeNodeId") or ""),
        "host": d.get("IP", d.get("Host", "")),
        "alive": str(d.get("Alive", "")).lower() == "true",
        "mem_used_pct": _parse_pct(d.get("MemUsedPct")),
        "cpu_used_pct": _parse_pct(d.get("CpuUsedPct")),
        "running_queries": _parse_int(d.get("NumRunningQueries")),
        "tablet_num": _parse_int(d.get("TabletNum")),
        # DataCache = cache local lakehouse data (NVMe) — "backend trên Lake lưu đĩa".
        "datacache": _parse_datacache(d.get("DataCacheMetrics")),
    }
    if is_be:
        # MaxDiskUsedPct = đĩa cao nhất trong các data dir của BE → tín hiệu
        # cảnh báo full disk sớm hơn UsedPct trung bình. Dùng `is not None`
        # (KHÔNG `or`) vì 0.0% là giá trị hợp lệ (BE idle), không phải "thiếu".
        max_disk = _parse_pct(d.get("MaxDiskUsedPct"))
        node["disk_used_pct"] = max_disk if max_disk is not None else _parse_pct(d.get("UsedPct"))
    else:
        node["disk_used_pct"] = None
    return node




async def _dagster_health() -> dict | None:
    import httpx

    dagster_url = getattr(settings, "DAGSTER_GRAPHQL_URL", None)
    if not dagster_url:
        return None
    query = (
        "{ instance { daemonHealth { allDaemonStatuses "
        "{ daemonType healthy } } } }"
    )
    async with httpx.AsyncClient(timeout=5) as client:
        resp = await client.post(str(dagster_url), json={"query": query})
        resp.raise_for_status()
        data = resp.json()["data"]["instance"]["daemonHealth"]["allDaemonStatuses"]
        return {
            "status": "up",
            "daemons": [{"type": d["daemonType"], "healthy": d["healthy"]} for d in data],
        }


async def _host_metrics() -> dict:
    def _read() -> dict:
        mem_total = mem_available = 0
        with open("/proc/meminfo") as f:
            for line in f:
                if line.startswith("MemTotal:"):
                    mem_total = int(line.split()[1]) * 1024
                elif line.startswith("MemAvailable:"):
                    mem_available = int(line.split()[1]) * 1024
        with open("/proc/loadavg") as f:
            parts = f.read().split()
        return {
            "memory_total_bytes": mem_total,
            "memory_used_bytes": mem_total - mem_available,
            "load_1m": float(parts[0]),
            "load_5m": float(parts[1]),
            "load_15m": float(parts[2]),
        }

    return await asyncio.get_event_loop().run_in_executor(None, _read)


# ── Multi-host — node_exporter qua Prometheus ────────────────────────────

# PromQL per-instance. node_exporter phải được Prometheus scrape (job 'node').
# Nếu chưa deploy exporter → query trả rỗng → metrics["nodes"]=None → FE ẩn card.
_FS_FILTER = '{fstype!~"tmpfs|overlay|squashfs|ramfs|devtmpfs|fuse.*"}'
_NODE_QUERIES = {
    "up": 'up{job="node"}',
    "cpu_pct": '100 - (avg by(instance)(rate(node_cpu_seconds_total{mode="idle"}[5m])) * 100)',
    "mem_pct": '(1 - (node_memory_MemAvailable_bytes / node_memory_MemTotal_bytes)) * 100',
    "disk_pct": f'max by(instance)((node_filesystem_size_bytes{_FS_FILTER} - node_filesystem_avail_bytes{_FS_FILTER}) / node_filesystem_size_bytes{_FS_FILTER} * 100)',
    "load1": 'node_load1',
}

# Đĩa per-filesystem (mountpoint) — phục vụ KẾ HOẠCH DUNG LƯỢNG: biết phân vùng
# nào sắp đầy + còn BAO NHIÊU GB để xin cấp thêm. node_exporter có sẵn 2 metric
# này (zero tải). Bỏ filesystem nhỏ (< 1GB) cho gọn.
_FS_QUERIES = {
    "size": f'node_filesystem_size_bytes{_FS_FILTER}',
    "avail": f'node_filesystem_avail_bytes{_FS_FILTER}',
}
_FS_MIN_BYTES = 1024 ** 3  # bỏ phân vùng < 1GB (boot, efi…)


async def _collect_nodes() -> dict | None:
    """CPU/mem/disk/load + chi tiết từng phân vùng đĩa per host (node_exporter).

    Multi-host: mỗi node_exporter = 1 instance trong Prometheus. Card chỉ hiện
    khi đã deploy node_exporter + Prometheus scrape job 'node'. Phần `filesystems`
    cho biết % dùng + GB còn lại của TỪNG mountpoint (vd phân vùng dữ liệu PG) →
    phục vụ xin cấp thêm dung lượng, tương tự MinIO.
    """
    from app.modules.monitoring.prom_client import PromClient

    prom = PromClient(timeout=5.0)
    by_instance: dict[str, dict] = {}
    # fs[instance][mountpoint] = {"size": x, "avail": y}
    fs: dict[str, dict[str, dict[str, float]]] = {}
    try:
        for field, promql in _NODE_QUERIES.items():
            try:
                rows = await prom.query(promql)
            except Exception:
                rows = []
            for row in rows:
                inst = (row.get("labels") or {}).get("instance")
                if not inst:
                    continue
                val = row.get("value")
                node = by_instance.setdefault(inst, {"instance": inst})
                node[field] = float(val) if val is not None else None

        for field, promql in _FS_QUERIES.items():
            try:
                rows = await prom.query(promql)
            except Exception:
                rows = []
            for row in rows:
                labels = row.get("labels") or {}
                inst = labels.get("instance")
                mount = labels.get("mountpoint")
                if not inst or not mount:
                    continue
                fs.setdefault(inst, {}).setdefault(mount, {})[field] = float(row.get("value") or 0)
    except Exception:
        log.debug("collect_nodes.failed", exc_info=True)
        return None
    finally:
        await prom.close()

    if not by_instance:
        return None

    nodes = []
    for inst, n in sorted(by_instance.items()):
        filesystems = []
        for mount, sz in (fs.get(inst) or {}).items():
            total = sz.get("size", 0)
            avail = sz.get("avail", 0)
            if total < _FS_MIN_BYTES:
                continue
            used = max(0.0, total - avail)
            filesystems.append({
                "mountpoint": mount,
                "total_bytes": int(total),
                "used_bytes": int(used),
                "free_bytes": int(avail),
                "used_pct": round(used / total * 100, 1) if total > 0 else None,
            })
        # Sắp xếp phân vùng đầy nhất lên đầu (ưu tiên cảnh báo).
        filesystems.sort(key=lambda f: f["used_pct"] or 0, reverse=True)
        nodes.append({
            "instance": inst,
            "up": bool(n.get("up", 0)),
            "cpu_pct": round(n["cpu_pct"], 1) if n.get("cpu_pct") is not None else None,
            "mem_pct": round(n["mem_pct"], 1) if n.get("mem_pct") is not None else None,
            "disk_pct": round(n["disk_pct"], 1) if n.get("disk_pct") is not None else None,
            "load1": round(n["load1"], 2) if n.get("load1") is not None else None,
            "filesystems": filesystems,
        })
    return {"nodes": nodes}
