import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Skeleton } from '@/components/ui/skeleton';
import { cn } from '@/lib/utils';
import type { LucideIcon } from 'lucide-react';

interface Props {
  title: string;
  value: string | number;
  icon?: LucideIcon;
  hint?: string;
  tone?: 'default' | 'success' | 'warning' | 'error';
  loading?: boolean;
}

const TONE_CLS: Record<NonNullable<Props['tone']>, string> = {
  default: 'text-foreground',
  success: 'text-green-600',
  warning: 'text-amber-600',
  error: 'text-red-600',
};

export default function KpiCard({
  title,
  value,
  icon: Icon,
  hint,
  tone = 'default',
  loading = false,
}: Props) {
  return (
    <Card>
      <CardHeader className="pb-2 flex flex-row items-center justify-between">
        <CardTitle className="text-sm font-medium text-muted-foreground">
          {title}
        </CardTitle>
        {Icon && <Icon className="h-4 w-4 text-muted-foreground" />}
      </CardHeader>
      <CardContent>
        {loading ? (
          <Skeleton className="h-8 w-20" />
        ) : (
          <div className={cn('text-3xl font-bold tabular-nums', TONE_CLS[tone])}>
            {value}
          </div>
        )}
        {hint && (
          <div className="text-xs text-muted-foreground mt-1">{hint}</div>
        )}
      </CardContent>
    </Card>
  );
}
