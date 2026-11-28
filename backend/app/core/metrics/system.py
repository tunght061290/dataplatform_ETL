"""System health metrics — collected by system_health Dagster job."""
from prometheus_client import Gauge, Histogram

pg_connections_active = Gauge(
    "dataplatform_pg_connections_active",
    "Active PostgreSQL connections",
    labelnames=["database"],
)

pg_database_size_bytes = Gauge(
    "dataplatform_pg_database_size_bytes",
    "PostgreSQL database size in bytes",
    labelnames=["database"],
)

redis_memory_used_bytes = Gauge(
    "dataplatform_redis_memory_used_bytes",
    "Redis memory usage in bytes",
)

starrocks_query_latency_seconds = Histogram(
    "dataplatform_starrocks_query_latency_seconds",
    "StarRocks query latency in seconds",
    labelnames=["query_type"],  # transform | dq | preview | interactive
    buckets=(0.1, 0.5, 1, 2, 5, 10, 30, 60),
)

# [2026-05-22] Early-warning gauge for stuck pipeline runs.
# Bucketed by age so ops can wire two alerts (5min for soft warn, 30min
# for page) instead of one binary "is anything stuck?". CDC runs are
# excluded by the collector (they stay 'running' by design).
# Why a gauge (not counter): we want the *current count*, not cumulative
# — alerts fire on "stuck right now", not "has ever been stuck".
pipeline_runs_stuck = Gauge(
    "dataplatform_pipeline_runs_stuck",
    "Pipeline runs currently stuck at status='running' beyond the bucket age (batch only)",
    labelnames=["age_bucket"],  # gt_5min | gt_30min | gt_60min
)
