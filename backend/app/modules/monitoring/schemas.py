"""Pydantic schemas — Sprint E1 Monitoring."""
from __future__ import annotations

from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


AlertType = Literal[
    "job_failed",
    "job_duration",
    "sla_breach",
    "row_anomaly",
    "no_data",
    "system_resource",
    "dq_drop",
    "custom_promql",
]

Severity = Literal["info", "warning", "error", "critical"]

ComparisonOp = Literal[">", "<", ">=", "<=", "==", "!="]

Channel = Literal["in_app", "email", "telegram"]

CurrentState = Literal["ok", "pending", "firing", "resolved"]


class AlertRuleCreate(BaseModel):
    name: str = Field(..., min_length=3, max_length=255)
    display_name: str | None = None
    description: str | None = None
    alert_type: AlertType
    promql_query: str = Field(..., min_length=1)
    comparison_op: ComparisonOp
    threshold: float
    duration_seconds: int = Field(60, ge=0, le=86400)
    evaluation_interval: int = Field(60, ge=15, le=3600)
    scope: dict[str, Any] = Field(default_factory=dict)
    severity: Severity = "warning"
    channels: list[Channel] = Field(default_factory=lambda: ["in_app"])
    enabled: bool = True


class AlertRuleUpdate(BaseModel):
    display_name: str | None = None
    description: str | None = None
    # Editable like on create: applying a preset in the edit form changes the
    # type, and it was silently dropped because the field did not exist here.
    alert_type: AlertType | None = None
    promql_query: str | None = Field(None, min_length=1)
    comparison_op: ComparisonOp | None = None
    threshold: float | None = None
    # Same bounds as AlertRuleCreate — an edit could store values create rejects.
    duration_seconds: int | None = Field(None, ge=0, le=86400)
    evaluation_interval: int | None = Field(None, ge=15, le=3600)
    severity: Severity | None = None
    channels: list[Channel] | None = None
    enabled: bool | None = None


class AlertRuleOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    name: str
    display_name: str | None
    description: str | None
    alert_type: str
    promql_query: str
    comparison_op: str
    threshold: float
    duration_seconds: int
    evaluation_interval: int
    scope: dict[str, Any]
    severity: str
    channels: list[str]
    enabled: bool
    current_state: str
    last_evaluated_at: datetime | None
    last_triggered_at: datetime | None
    created_at: datetime


class AlertIncidentOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    rule_id: UUID
    triggered_at: datetime
    resolved_at: datetime | None
    trigger_value: float | None
    trigger_labels: dict[str, Any] | None
    severity_snapshot: str
    message: str | None
    notification_sent: bool
    acknowledged_by: UUID | None
    acknowledged_at: datetime | None


class MetricRangeRequest(BaseModel):
    promql: str
    start_minutes_ago: int = Field(60, ge=1, le=10080)
    step_seconds: int = Field(60, ge=15, le=3600)


class MetricPoint(BaseModel):
    timestamp: float
    value: float


class MetricSeries(BaseModel):
    labels: dict[str, str]
    points: list[MetricPoint]


class PromTargetOut(BaseModel):
    labels: dict[str, str]
    scrape_url: str
    health: str
    last_scrape: str
    last_error: str


class OverviewKpis(BaseModel):
    active_pipelines: float | None
    pipelines_success_24h: float | None
    pipelines_failed_24h: float | None
    rows_synced_24h: float | None


# Dashboard home (P0-1 / P1-8 — 2026-05-19): calendar-day variant,
# split active by pipeline_type. Separate from OverviewKpis to avoid
# breaking MonitoringOverviewPage which legitimately uses 24h rolling.
class OverviewToday(BaseModel):
    active_batch: int
    active_cdc: int
    pipelines_success_today: int
    pipelines_failed_today: int


# P1-2 — 2026-05-19: top-N most recent runs across all pipelines,
# joined with pipeline.name. Driven by Dashboard "Recent pipelines"
# + "Needs attention" (status='failed') cards.
class DashboardRecentRun(BaseModel):
    run_id: UUID  # [M2-C2 audit round 3] Unique key for FE React list
    pipeline_id: UUID
    pipeline_name: str
    status: str
    # 2026-05-20: nullable — runs failing pre-launch (e.g. CDC validation
    # reject) transition pending→failed without started_at ever being set.
    # FE useFmtRelative already renders null as "—".
    started_at: datetime | None = None


# Dashboard "Bảng đang lỗi": table-level failures carrying the pipeline they
# came from, so the operator can act without opening each pipeline in turn.
class DashboardFailingTable(BaseModel):
    run_id: UUID
    pipeline_id: UUID
    pipeline_name: str
    source_schema: str | None = None
    source_table: str
    sink_table: str
    ordinal: int
    error_message: str | None = None
    rows_written: int | None = None
    failed_at: datetime | None = None
