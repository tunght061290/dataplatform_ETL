import { Badge } from '@/components/ui/badge';
import type { AuditCategory } from '@/types/audit';

const VARIANT: Record<AuditCategory, React.ComponentProps<typeof Badge>['variant']> = {
  auth: 'info',
  data: 'success',
  query: 'secondary',
  admin: 'warning',
  system: 'muted',
  security: 'danger',
};

const LABELS: Record<AuditCategory, string> = {
  auth: 'Auth',
  data: 'Data',
  query: 'Query',
  admin: 'Admin',
  system: 'System',
  security: 'Security',
};

export default function CategoryBadge({ category }: { category: AuditCategory }) {
  return (
    <Badge variant={VARIANT[category]} className="font-medium">
      {LABELS[category]}
    </Badge>
  );
}
