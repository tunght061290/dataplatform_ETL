// Types — Sprint F2 Notifications

export type EventType =
  | 'ALERT_FIRING'
  | 'ALERT_RESOLVED'
  | 'PIPELINE_FAILED'
  | 'PIPELINE_SUCCESS'
  | 'DQ_FAILED'
  | 'TRANSFORM_FAILED'
  | 'SCHEMA_CHANGE';

export type Severity = 'info' | 'warning' | 'error' | 'critical';
export type Channel = 'in_app' | 'email' | 'telegram';
export type Scope = 'own' | 'all' | 'none';

export interface NotificationOut {
  id: string;
  event_type: EventType | string;
  severity: Severity;
  resource_type: string | null;
  resource_id: string | null;
  resource_name: string | null;
  title: string;
  body: string | null;
  action_url: string | null;
  event_metadata: Record<string, unknown>;
  channels_requested: Channel[];
  channels_dispatched: Channel[];
  channels_failed: Channel[];
  read_at: string | null;
  dismissed_at: string | null;
  created_at: string;
}

export interface InboxResponse {
  total: number;
  unread: number;
  page: number;
  size: number;
  data: NotificationOut[];
}

export interface WatchEntry {
  resource_type: string;
  resource_id: string;
  resource_name?: string | null;
}

export interface Subscription {
  telegram_chat_id: string | null;
  telegram_verified: boolean;
  watch_list: WatchEntry[];
  mute_list: WatchEntry[];
  paused: boolean;
  paused_until: string | null;
}

export interface SubscriptionUpdate {
  telegram_chat_id?: string | null;
  paused?: boolean | null;
  paused_until?: string | null;
}

export interface VerifyTelegramResult {
  verified: boolean;
  error: string | null;
}

export interface MatrixRow {
  id: string;
  role_name: string;
  event_type: string;
  scope: Scope;
  enabled: boolean;
  updated_at: string;
}

export interface MatrixRowUpdate {
  scope?: Scope | null;
  enabled?: boolean | null;
}

export interface MatrixBulkUpdateRow {
  id: string;
  scope?: Scope | null;
  enabled?: boolean | null;
}
