import { Badge } from '@/components/ui/badge';
import type { AuditSeverity, AuditStatus } from '@/types/audit';

const SEV_VARIANT: Record<AuditSeverity, React.ComponentProps<typeof Badge>['variant']> = {
  info: 'muted',
  warning: 'warning',
  error: 'danger',
  critical: 'destructive',
};

const STATUS_VARIANT: Record<AuditStatus, React.ComponentProps<typeof Badge>['variant']> = {
  success: 'success',
  failure: 'danger',
  denied: 'warning',
};

export function SeverityBadge({ severity }: { severity: AuditSeverity }) {
  return (
    <Badge variant={SEV_VARIANT[severity]} className="font-medium">
      {severity}
    </Badge>
  );
}

export function StatusBadge({ status }: { status: AuditStatus }) {
  return (
    <Badge variant={STATUS_VARIANT[status]} className="font-medium">
      {status}
    </Badge>
  );
}
