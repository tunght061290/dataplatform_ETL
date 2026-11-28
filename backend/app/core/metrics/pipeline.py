"""Pipeline run metrics — instrumented from orchestration/_pipeline_run_db.py."""
from prometheus_client import Counter, Gauge, Histogram

pipeline_runs_total = Counter(
    "dataplatform_pipeline_runs_total",
    "Total pipeline runs",
    labelnames=["pipeline_id", "status"],
)

pipeline_run_duration_seconds = Histogram(
    "dataplatform_pipeline_run_duration_seconds",
    "Pipeline run duration in seconds",
    labelnames=["pipeline_id"],
    buckets=(1, 5, 15, 60, 300, 900, 1800, 3600, 7200),
)

pipeline_rows_processed_total = Counter(
    "dataplatform_pipeline_rows_processed_total",
    "Rows processed by pipeline",
    labelnames=["pipeline_id", "direction"],  # read | written
)

pipeline_runs_active = Gauge(
    "dataplatform_pipeline_runs_active",
    "Currently running pipelines",
)

# [Proposal 002 / 2026-05-28] partial-success + retry observability.
pipeline_partial_success_total = Counter(
    "dataplatform_pipeline_partial_success_total",
    "Batch pipeline runs that ended with mixed table outcomes",
    labelnames=["pipeline_id"],
)

pipeline_retry_failed_tables_total = Counter(
    "dataplatform_pipeline_retry_failed_tables_total",
    "Retry-failed-tables endpoint invocations",
    labelnames=["pipeline_id"],
)

# Histogram bucketed for 40-table runs at ~100ms/table Iceberg probe.
# P95 target = 10s per ADR; buckets clustered around that.
pipeline_postmortem_duration_seconds = Histogram(
    "dataplatform_pipeline_postmortem_duration_seconds",
    "Post-mortem evaluation duration (Iceberg snapshot probes)",
    buckets=(0.1, 0.5, 1, 2, 5, 10, 30, 60),
)
