"""Shared monitoring alert-type contracts."""

DATABASE_ALERT_TYPES = frozenset(
    {"job_failed", "job_duration", "sla_breach", "no_data", "dq_drop"}
)
