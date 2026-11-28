"""Ingestion metrics — SeaTunnel jobs."""
from prometheus_client import Counter

seatunnel_jobs_total = Counter(
    "dataplatform_seatunnel_jobs_total",
    "SeaTunnel jobs",
    labelnames=["status"],
)

seatunnel_bytes_processed_total = Counter(
    "dataplatform_seatunnel_bytes_processed_total",
    "Bytes processed by SeaTunnel",
)
