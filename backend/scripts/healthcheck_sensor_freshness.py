#!/usr/bin/env python3
"""Docker healthcheck — detect a STALLED Dagster daemon sensor loop.

[2026-05-29] Companion to healthcheck_dagster_gql.py. That script catches a
DEAD code_server (workspace won't load). This one catches a different silent
failure: the code_server is healthy (workspace LOADS) but the daemon's sensor
loop has stopped ticking (stale gRPC channel / hung sensor thread). In that
state every other probe stays green and autoheal never fires — a multi-hour
silent outage (observed 8.7h on 2026-05-29) until a human restarts the daemon.

By failing the daemon's docker healthcheck when sensors are stale, autoheal
restarts the daemon and ticks resume within minutes. This converts the
sensor_watchdog's DETECTION into automatic RECOVERY.

Logic (mirrors sensor_watchdog's query):
  * For each active sensor (instigators.status='DECLARED_IN_CODE') get the
    latest tick (max job_ticks.timestamp).
  * UNHEALTHY (exit 1) iff some sensor that HAS ticked before is now stale by
    more than STALE_SEC. Never-ticked sensors are ignored (fresh deploy /
    just-restarted — they get covered by the compose start_period).
  * FAIL-SAFE: any error (can't reach PG, psycopg2 missing, bad schema) →
    exit 0. A healthcheck must never restart the daemon because of its OWN
    transient failure (that would be a restart loop).

STALE_SEC is generous (900s) — much larger than the time for sensors to
resume ticking after a restart, and larger than the watchdog's 300s alert
threshold (so a human is paged before the heavier auto-restart kicks in).
The daemon's compose `start_period` must comfortably exceed the time for all
sensors to tick once after boot, or boot would trip this check.
"""
import os
import sys

STALE_SEC = int(os.environ.get("SENSOR_STALE_HEALTHCHECK_SEC", "900"))
_SELF_SENSOR = "sensor_watchdog"

_SQL = """
    SELECT
        (i.instigator_body::jsonb->'origin'->>'job_name') AS sensor_name,
        EXTRACT(EPOCH FROM (NOW() - max(t.timestamp)))::int AS stale_sec
    FROM instigators i
    LEFT JOIN job_ticks t ON t.selector_id = i.selector_id
    WHERE i.instigator_type = 'SENSOR'
      AND i.status = 'DECLARED_IN_CODE'
    GROUP BY sensor_name
"""


def _dsn() -> str:
    raw = os.environ.get("DAGSTER_PG_URL", "").strip()
    if raw:
        # psycopg2 wants a plain postgresql:// DSN (strip any +driver).
        return raw.replace("postgresql+asyncpg://", "postgresql://", 1).replace(
            "postgres+asyncpg://", "postgresql://", 1
        )
    return "postgresql://root:root_password@postgres:5432/dagster_storage"


def main() -> int:
    try:
        import psycopg2  # type: ignore
    except Exception as exc:  # noqa: BLE001 — fail-safe
        print(f"healthy (skip: psycopg2 unavailable: {exc})", file=sys.stderr)
        return 0

    try:
        conn = psycopg2.connect(_dsn(), connect_timeout=3)
    except Exception as exc:  # noqa: BLE001 — fail-safe
        print(f"healthy (skip: PG unreachable: {exc})", file=sys.stderr)
        return 0

    try:
        with conn.cursor() as cur:
            cur.execute(_SQL)
            rows = cur.fetchall()
    except Exception as exc:  # noqa: BLE001 — fail-safe
        print(f"healthy (skip: query failed: {exc})", file=sys.stderr)
        return 0
    finally:
        try:
            conn.close()
        except Exception:  # noqa: BLE001
            pass

    stale = []
    for sensor_name, stale_sec in rows:
        if not sensor_name or sensor_name == _SELF_SENSOR:
            continue
        # stale_sec is NULL when the sensor has never ticked → ignore.
        if stale_sec is None:
            continue
        if int(stale_sec) > STALE_SEC:
            stale.append((sensor_name, int(stale_sec)))

    if stale:
        detail = ", ".join(f"{n}={s}s" for n, s in stale)
        print(
            f"unhealthy: {len(stale)} sensor(s) stale > {STALE_SEC}s "
            f"(daemon sensor loop stalled): {detail}",
            file=sys.stderr,
        )
        return 1

    print(f"healthy: all sensors ticked within {STALE_SEC}s", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
