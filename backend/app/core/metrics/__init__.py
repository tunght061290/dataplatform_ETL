"""Custom Prometheus metrics — exposed via FastAPI `/metrics` endpoint.

Metric groups: pipeline, system, ingestion.
Import từng module để register collectors vào default registry.
"""
from app.core.metrics import pipeline, system, ingestion  # noqa: F401

# Re-export common metric handles
from app.core.metrics.pipeline import (  # noqa: F401
    pipeline_runs_total,
    pipeline_run_duration_seconds,
    pipeline_rows_processed_total,
    pipeline_runs_active,
    pipeline_partial_success_total,
    pipeline_retry_failed_tables_total,
    pipeline_postmortem_duration_seconds,
)
from app.core.metrics.system import (  # noqa: F401
    pg_connections_active,
    pg_database_size_bytes,
    pipeline_runs_stuck,
    redis_memory_used_bytes,
    starrocks_query_latency_seconds,
)
from app.core.metrics.ingestion import (  # noqa: F401
    seatunnel_jobs_total,
    seatunnel_bytes_processed_total,
)
