import { Link } from 'react-router-dom';
import { useTranslation } from 'react-i18next';
import { ChevronRight } from 'lucide-react';
import { formatRelative } from '@/lib/formatters';
import StatusHeadline from './StatusHeadline';
import type { AlertIncident } from '@/types/monitoring';

interface Props {
  incidents: AlertIncident[] | undefined;
  total?: number;
}

/** Unresolved incidents, surfaced above the fold.
 *
 * Snowsight and GitHub both put an active incident in a banner rather than
 * behind a nav item, on the reasoning that someone who has to go looking for
 * the alert has already lost the time the alert was meant to buy. There is no
 * dismiss control for the same reason — the banner leaves when the incident
 * is resolved, not when it is inconvenient.
 *
 * It renders through the same headline component as the all-clear and the
 * unverified states, so the top strip keeps one shape and only its colour and
 * sentence change with the situation. */
export default function IncidentBanner({ incidents, total }: Props) {
  const { t } = useTranslation();
  if (!incidents || incidents.length === 0) return null;

  const [top] = incidents;
  const remaining = Math.max(0, (total ?? incidents.length) - 1);
  const critical = top.severity_snapshot === 'critical' || top.severity_snapshot === 'error';
  const detail = [
    top.triggered_at ? formatRelative(top.triggered_at) : '',
    remaining > 0 ? t('dashboard.incident.more', { count: remaining }) : '',
  ].filter(Boolean).join(' · ');

  return <StatusHeadline
    tone={critical ? 'danger' : 'warning'}
    headline={top.message ?? t('dashboard.incident.fallback')}
    detail={detail || undefined}
    action={<Link to="/monitoring?tab=alerts"
      className="inline-flex min-h-8 shrink-0 items-center rounded text-sm font-medium underline underline-offset-4 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring">
      {t('dashboard.services.detailCta')}<ChevronRight className="h-4 w-4" />
    </Link>} />;
}
