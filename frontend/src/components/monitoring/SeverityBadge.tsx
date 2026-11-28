import { useTranslation } from 'react-i18next';
import { Badge } from '@/components/ui/badge';
import type { AlertSeverity, AlertState } from '@/types/monitoring';

const SEVERITY_VARIANT: Record<AlertSeverity, React.ComponentProps<typeof Badge>['variant']> = {
  info: 'info',
  warning: 'warning',
  error: 'danger',
  critical: 'destructive',
};

const STATE_VARIANT: Record<AlertState, React.ComponentProps<typeof Badge>['variant']> = {
  ok: 'success',
  pending: 'warning',
  firing: 'danger',
  resolved: 'muted',
};

export function SeverityBadge({ severity }: { severity: AlertSeverity }) {
  const { t } = useTranslation();
  return <Badge variant={SEVERITY_VARIANT[severity]}>{t(`monitoring.severity.${severity}`)}</Badge>;
}

export function StateBadge({ state }: { state: AlertState }) {
  const { t } = useTranslation();
  return <Badge variant={STATE_VARIANT[state]}>{t(`monitoring.state.${state}`)}</Badge>;
}
