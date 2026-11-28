import { formatAppDateTime } from '@/lib/formatters';
import { Link } from 'react-router-dom';
import { useTranslation } from 'react-i18next';
import { ChevronRight } from 'lucide-react';
import { Card, CardContent } from '@/components/ui/card';
import { cn } from '@/lib/utils';
import { Skeleton } from '@/components/ui/skeleton';
import type { RuntimeComponent, SystemHealth } from '@/types/monitoring';

type Tone = 'up' | 'degraded' | 'down' | 'unknown';

interface Service {
  key: string;
  label: string;
  tone: Tone;
  detail?: string;
}

// Warn while there is still room to act. Past ~90% the kernel is reclaiming
// hard and the next allocation spike is the OOM kill, so the amber window has
// to open earlier than the alert threshold to be worth anything.
const MEMORY_WARN = 0.75;

function ratioLabel(ratio: number | null | undefined): string | undefined {
  if (ratio == null) return undefined;
  return `${Math.round(ratio * 100)}%`;
}

function runtimeTone(component: RuntimeComponent | undefined): Tone {
  if (!component) return 'unknown';
  if (component.stale) return 'unknown';
  if (component.memory_ratio != null && component.memory_ratio >= MEMORY_WARN) {
    return 'degraded';
  }
  return 'up';
}

/** Build the pill list from whatever the snapshot actually contains.
 *
 * Components absent from this deployment are omitted rather than rendered as
 * "unknown" — a permanent grey dot for something nobody installed trains
 * operators to ignore the strip. */
export function buildServices(
  metrics: SystemHealth | undefined,
  labels: Record<string, string>,
): Service[] {
  const snapshot = metrics;
  const runtime = new Map(
    (snapshot?.runtime ?? []).map((item) => [item.component, item]),
  );
  const services: Service[] = [];

  services.push({
    key: 'postgresql',
    label: labels.postgresql,
    tone: snapshot?.pg_connections != null ? 'up' : 'unknown',
  });
  services.push({
    key: 'redis',
    label: labels.redis,
    tone: snapshot?.redis_memory_bytes != null ? 'up' : 'unknown',
  });

  for (const key of ['api', 'worker', 'dagster_daemon'] as const) {
    const component = runtime.get(key);
    // Required runtime roles stay visible when their heartbeat is missing.
    services.push({
      key,
      label: labels[key],
      tone: runtimeTone(component),
      detail: ratioLabel(component?.memory_ratio),
    });
  }

  if (snapshot?.dagster) {
    services.push({
      key: 'dagster',
      label: labels.dagster,
      // Webserver up but a daemon unhealthy (no schedules/sensors) is
      // degraded, not "all good".
      tone: snapshot.dagster.status !== 'up'
        ? 'down'
        : (snapshot.dagster.daemons ?? []).some((d) => !d.healthy) ? 'degraded' : 'up',
    });
  }
  if (snapshot?.starrocks) {
    const fes = snapshot.starrocks.frontends ?? [];
    const workers = [...(snapshot.starrocks.backends ?? []), ...(snapshot.starrocks.compute_nodes ?? [])];
    const up = fes.some((n) => n.alive) && workers.some((n) => n.alive);
    const allUp = [...fes, ...workers].every((n) => n.alive);
    services.push({
      key: 'starrocks',
      label: labels.starrocks ?? 'StarRocks',
      tone: !up ? 'down' : allUp ? 'up' : 'degraded',
    });
  }
  if (snapshot?.minio_buckets) {
    services.push({
      key: 'minio',
      label: labels.minio ?? 'Object storage (S3)',
      tone: 'up',
    });
  }
  if (snapshot?.seatunnel) {
    services.push({
      key: 'seatunnel',
      label: labels.seatunnel,
      tone: snapshot.seatunnel.status === 'up' ? 'up' : 'down',
    });
  }

  return services;
}

function Dot({ service, toneLabel }: { service: Service; toneLabel: string }) {
  const fill = service.tone === 'up' ? 'bg-success'
    : service.tone === 'unknown' ? 'bg-gray-400'
    : service.tone === 'degraded' ? 'bg-warning' : 'bg-destructive';
  return <li className="flex min-w-0 items-center gap-2 py-1">
    <span className={cn('h-2 w-2 shrink-0 rounded-full', fill)} aria-hidden />
    <span className="min-w-0 flex-1 truncate text-xs" title={service.label}>{service.label}</span>
    <span className="sr-only">{toneLabel}</span>
    {service.tone !== 'up' && <span className={cn('shrink-0 text-xs', service.tone === 'unknown' ? 'text-muted-foreground' : service.tone === 'degraded' ? 'text-warning-fg' : 'text-danger-fg')}>
      {toneLabel}{service.detail ? ` · ${service.detail}` : ''}
    </span>}
  </li>;
}

interface Props {
  metrics: SystemHealth | undefined;
  loading: boolean;
  isStale?: boolean;
  observedAt?: string | null;
}

/** Component health as a status board, not a nine-row ledger.
 *
 * Nine rows that all read "binh thuong" spend a third of the rail restating
 * the same fact. Statuspage, Datadog and GitHub all collapse a healthy fleet
 * into one sentence and let the individual dots carry only the exceptions, so
 * the eye lands on whatever is not green. The dots stay visible either way —
 * an operator still needs to see that a component is being watched at all. */
export default function ServiceHealthStrip({ metrics, loading, isStale, observedAt }: Props) {
  const { t } = useTranslation();

  const labels: Record<string, string> = {
    postgresql: t('dashboard.services.postgresql'),
    redis: t('dashboard.services.redis'),
    api: t('dashboard.services.api'),
    worker: t('dashboard.services.worker'),
    dagster_daemon: t('dashboard.services.dagsterDaemon'),
    dagster: t('dashboard.services.dagster'),
    seatunnel: t('dashboard.services.seatunnel'),
  };
  const toneLabels: Record<Tone, string> = {
    up: t('dashboard.services.toneUp'),
    degraded: t('dashboard.services.toneDegraded'),
    down: t('dashboard.services.toneDown'),
    unknown: t('dashboard.services.toneUnknown'),
  };

  const services = buildServices(metrics, labels).map((s) => (isStale ? { ...s, tone: 'unknown' as Tone } : s));
  const unhealthy = services.filter((s) => s.tone === 'down' || s.tone === 'degraded');
  const unknown = services.filter((s) => s.tone === 'unknown');
  const summaryTone = unhealthy.length ? 'text-danger-fg' : unknown.length ? 'text-warning-fg' : 'text-success-fg';
  const summary = unhealthy.length
    ? t('dashboard.services.summaryDown', { count: unhealthy.length })
    : unknown.length
      ? t('dashboard.services.summaryUnknown', { count: unknown.length })
      : t('dashboard.services.summaryUp', { count: services.length });

  return <Card className="rounded-xl" data-testid="dashboard-services"><CardContent className="p-5">
    <div className="flex flex-wrap items-baseline justify-between gap-x-3 gap-y-1">
      <h2 className="text-sm font-semibold">{t('dashboard.services.title')}</h2>
      {!loading && <p className={cn('text-xs font-medium', summaryTone)}>{summary}</p>}
    </div>
    {isStale && <p role="status" className="mt-2 text-xs text-warning-fg">{t('dashboardWorkbench.unverified')}</p>}
    {loading ? <Skeleton className="mt-3 h-24" /> : <ul className="mt-3 grid grid-cols-1 gap-x-4 sm:grid-cols-2 xl:grid-cols-1 2xl:grid-cols-2">
      {services.map((service) => <Dot key={service.key} service={service} toneLabel={toneLabels[service.tone]} />)}
    </ul>}
    <div className="mt-3 flex flex-wrap items-center justify-between gap-x-3 gap-y-1">
      <Link to="/monitoring?tab=system" className="inline-flex min-h-9 items-center gap-1 rounded text-xs font-medium text-primary focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring">
        {unhealthy.length ? t('dashboard.services.issuesCta', { count: unhealthy.length }) : t('dashboard.services.detailCta')}<ChevronRight className="h-4 w-4" />
      </Link>
      {observedAt && <p className="text-xs tabular-nums text-muted-foreground">{formatAppDateTime(observedAt)}</p>}
    </div>
  </CardContent></Card>;
}
