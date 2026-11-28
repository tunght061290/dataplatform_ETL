import React from 'react';
import { useTranslation } from 'react-i18next';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Skeleton } from '@/components/ui/skeleton';
import { cn } from '@/lib/utils';

interface Props {
  title: string;
  value: number | null | undefined;
  unit?: string;
  max?: number;
  warnAt?: number;
  errorAt?: number;
  loading?: boolean;
  format?: (v: number) => string;
  /** Icon trợ giúp tùy chọn cạnh tiêu đề (vd <HelpHint section="..." />). */
  help?: React.ReactNode;
}

export default function GaugeCard({
  title,
  value,
  unit,
  max = 100,
  warnAt = 70,
  errorAt = 90,
  loading,
  format,
  help,
}: Props) {
  const { t } = useTranslation();
  const tone =
    value == null
      ? 'default'
      : value >= errorAt
        ? 'error'
        : value >= warnAt
          ? 'warning'
          : 'success';

  const toneCls = {
    default: 'text-foreground',
    success: 'bg-green-500',
    warning: 'bg-amber-500',
    error: 'bg-red-500',
  } as const;

  const textCls = {
    default: 'text-foreground',
    success: 'text-green-600',
    warning: 'text-amber-600',
    error: 'text-red-600',
  } as const;

  const pct = value == null ? 0 : Math.min(100, (value / max) * 100);

  return (
    <Card>
      <CardHeader className="pb-2">
        <CardTitle className="text-sm font-medium text-muted-foreground flex items-center gap-1.5">
          {title}
          {help}
        </CardTitle>
      </CardHeader>
      <CardContent>
        {loading ? (
          <Skeleton className="h-12 w-full" />
        ) : (
          <>
            <div className={cn('text-2xl font-bold tabular-nums', textCls[tone])}>
              {value == null ? '–' : format ? format(value) : `${value.toFixed(1)}${unit ?? ''}`}
            </div>
            <div className="mt-2 h-2 w-full rounded bg-muted overflow-hidden">
              <div
                className={cn('h-full transition-all', toneCls[tone])}
                style={{ width: `${pct}%` }}
              />
            </div>
            <div className="text-xs text-muted-foreground mt-1">
              {t('monitoring.max')}: {format ? format(max) : `${max}${unit ?? ''}`}
            </div>
          </>
        )}
      </CardContent>
    </Card>
  );
}
