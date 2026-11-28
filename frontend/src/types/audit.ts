// Types for Sprint G1 audit module.

export type AuditCategory =
  | 'auth'
  | 'data'
  | 'query'
  | 'admin'
  | 'system'
  | 'security';

export type AuditSeverity = 'info' | 'warning' | 'error' | 'critical';
export type AuditStatus = 'success' | 'failure' | 'denied';

export interface AuditLogOut {
  id: string;
  user_id: string | null;
  username: string | null;
  user_roles: string[] | null;
  client_ip: string | null;
  user_agent: string | null;
  session_id: string | null;
  event_type: string;
  event_category: AuditCategory;
  severity: AuditSeverity;
  status: AuditStatus;
  resource_type: string | null;
  resource_id: string | null;
  resource_name: string | null;
  action: string | null;
  http_method: string | null;
  http_path: string | null;
  http_status: number | null;
  duration_ms: number | null;
  message: string | null;
  error_code: string | null;
  metadata: Record<string, unknown> | null;
  changes: Record<string, unknown> | null;
  created_at: string;
}

export interface AuditLogListResponse {
  total: number;
  page: number;
  size: number;
  data: AuditLogOut[];
}

export interface AuditStatsBucket {
  key: string;
  count: number;
}

export interface AuditTimelinePoint {
  bucket: string | null;
  count: number;
}

export interface AuditStatsOut {
  total: number;
  by_category: AuditStatsBucket[];
  by_severity: AuditStatsBucket[];
  by_status: AuditStatsBucket[];
  by_event_type: AuditStatsBucket[];
  timeline: AuditTimelinePoint[];
}

export interface AuditEventDef {
  event_type: string;
  category: AuditCategory;
  default_severity: AuditSeverity;
  label_vi: string;
}

export interface ComplianceReportRow {
  label: string;
  value: unknown;
  detail: string | null;
}

export interface ComplianceReportOut {
  report_type: string;
  period_from: string;
  period_to: string;
  rows: ComplianceReportRow[];
  generated_at: string;
}
