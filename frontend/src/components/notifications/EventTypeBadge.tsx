// EventTypeBadge — colored badge per notification event_type.
import { useTranslation } from 'react-i18next';
import { Badge } from '@/components/ui/badge';
import { cn } from '@/lib/utils';

const VARIANT: Record<string, React.ComponentProps<typeof Badge>['variant']> = {
  ALERT_FIRING: 'danger',
  ALERT_RESOLVED: 'success',
  PIPELINE_FAILED: 'danger',
  PIPELINE_SUCCESS: 'success',
  DQ_FAILED: 'warning',
  TRANSFORM_FAILED: 'warning',
  SCHEMA_CHANGE: 'info',
};

// i18n keys per event_type — VN/EN labels live in en.json/vi.json.
const LABEL_KEYS: Record<string, string> = {
  ALERT_FIRING: 'notifications.eventType.ALERT_FIRING',
  ALERT_RESOLVED: 'notifications.eventType.ALERT_RESOLVED',
  PIPELINE_FAILED: 'notifications.eventType.PIPELINE_FAILED',
  PIPELINE_SUCCESS: 'notifications.eventType.PIPELINE_SUCCESS',
  DQ_FAILED: 'notifications.eventType.DQ_FAILED',
  TRANSFORM_FAILED: 'notifications.eventType.TRANSFORM_FAILED',
  SCHEMA_CHANGE: 'notifications.eventType.SCHEMA_CHANGE',
};

export function EventTypeBadge({ eventType, className }: { eventType: string; className?: string }) {
  const { t } = useTranslation();
  const key = LABEL_KEYS[eventType];
  return (
    <Badge variant={VARIANT[eventType] ?? 'muted'} className={cn('font-medium', className)}>
      {key ? t(key) : eventType}
    </Badge>
  );
}
