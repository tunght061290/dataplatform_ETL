import { useTranslation } from 'react-i18next';
import {
  AlertTriangle,
  CheckCircle2,
  Clock,
  Hourglass,
  Play,
  StopCircle,
  XCircle,
} from 'lucide-react';
import type { RunStatus } from '@/types/pipeline';

// [D-031] In-flight states — block Run trigger để tránh double-submit.
// M1a: waiting_source là transient block trước khi running → cũng coi in-flight.
export const IN_FLIGHT_RUN_STATUSES: RunStatus[] = [
  'pending',
  'running',
  'canceling',
  'waiting_source',
];

export function isInFlight(s: RunStatus | null | undefined): boolean {
  return s != null && IN_FLIGHT_RUN_STATUSES.includes(s);
}

export function fmtRelative(iso: string | null): string {
  if (!iso) return '';
  const diffMs = Date.now() - new Date(iso).getTime();
  const m = Math.floor(diffMs / 60000);
  if (m < 1) return '<1m';
  if (m < 60) return `${m}m`;
  const h = Math.floor(m / 60);
  if (h < 24) return `${h}h`;
  return `${Math.floor(h / 24)}d`;
}

const PILL_CLS: Record<RunStatus, string> = {
  success: 'bg-success/15 text-success border-success/30',
  partial_success: 'bg-warning/15 text-warning border-warning/30',
  failed: 'bg-destructive/15 text-destructive border-destructive/30',
  running: 'bg-primary/15 text-primary border-primary/30 animate-pulse',
  pending: 'bg-primary/15 text-primary border-primary/30 animate-pulse',
  // [2026-09-04] `queued` joined RUN_STATUSES; these maps are exhaustive over
  // the union so the build broke until it was covered. Mirrors `pending` —
  // both mean "waiting for a slot, nothing running yet". Give it its own
  // colour/icon if the two are meant to read differently.
  queued: 'bg-primary/15 text-primary border-primary/30 animate-pulse',
  canceling: 'bg-warning/15 text-warning border-warning/30 animate-pulse',
  canceled: 'bg-muted text-muted-foreground border-border',
  // M1a — hourglass amber pulse khác với canceling (red-amber).
  waiting_source: 'bg-warning/10 text-warning border-warning/30 animate-pulse',
};

// UX_EVALUATION fix #4 — distinguish canceling vs partial_success (both
// warning bg) with status-specific icons. Improves at-a-glance recognition
// in RunsTable + IngestionList without colour reliance.
const PILL_ICON: Record<RunStatus, typeof AlertTriangle> = {
  success: CheckCircle2,
  partial_success: AlertTriangle,
  failed: XCircle,
  running: Play,
  pending: Clock,
  queued: Clock,
  canceling: StopCircle,
  canceled: StopCircle,
  // M1a — đồng hồ cát phân biệt chờ-nguồn vs pending (chờ-slot).
  waiting_source: Hourglass,
};

// [D-031] Pill cho latest_run_status — hiện cạnh StatusBadge trong IngestionList.
export default function RunPill({
  status,
  startedAt,
}: {
  status: RunStatus;
  startedAt: string | null;
}) {
  const { t } = useTranslation();
  const ago = fmtRelative(startedAt);
  const Icon = PILL_ICON[status];
  return (
    <span
      className={`inline-flex items-center gap-1 rounded border px-1.5 py-0.5 text-[10px] font-medium ${
        PILL_CLS[status] ?? 'bg-muted text-muted-foreground border-border'
      }`}
      title={
        status === 'waiting_source'
          ? t('pipelines.readiness.waitingTooltip')
          : undefined
      }
    >
      {Icon && <Icon className="h-2.5 w-2.5" />}
      {t(`pipelines.runStatus.${status}`)}
      {ago && <span className="opacity-70">· {ago}</span>}
    </span>
  );
}
