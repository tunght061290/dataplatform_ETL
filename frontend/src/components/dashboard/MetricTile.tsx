import type { ReactNode } from 'react';
import { Card, CardContent } from '@/components/ui/card';
import { Skeleton } from '@/components/ui/skeleton';
import { cn } from '@/lib/utils';
import type { Tone } from './StateBar';

interface Props {
  label: string;
  value: string;
  /** Rendered small and muted right after the value — "/ 38", "trên 10 run". */
  suffix?: string;
  /** One short line. Long definitions belong in the page's glossary block. */
  hint?: string;
  icon?: ReactNode;
  tone?: Tone;
  loading?: boolean;
  stale?: boolean;
  staleLabel?: string;
  children?: ReactNode;
  footer?: ReactNode;
}

/** A KPI tile that only shouts when something is wrong.
 *
 * Tinting every tile by its own tone turns the row into a traffic light where
 * nothing stands out, so success and idle stay on the neutral card surface and
 * only `danger` earns the red wash — the pattern Stripe and Linear use for
 * counters that double as alerts. */
export default function MetricTile({
  label, value, suffix, hint, icon, tone, loading, stale, staleLabel, children, footer,
}: Props) {
  const alarming = tone === 'danger';
  return (
    <Card className={cn('rounded-xl', alarming && 'border-danger-border bg-danger-bg')}>
      <CardContent className="flex h-full flex-col p-4 sm:p-5">
        <div className="flex items-start justify-between gap-2">
          <h3 className={cn('text-xs font-medium leading-relaxed', alarming ? 'text-danger-fg' : 'text-muted-foreground')}>{label}</h3>
          <span className={cn('shrink-0', alarming ? 'text-danger-fg' : 'text-muted-foreground')} aria-hidden>{icon}</span>
        </div>
        {loading ? (
          <Skeleton className="mt-3 h-9 w-24" />
        ) : (
          <p className={cn('mt-2 text-3xl font-semibold tracking-tight tabular-nums', alarming && 'text-danger-fg')}>
            {value}
            {suffix && <span className="ml-1.5 text-sm font-normal text-muted-foreground">{suffix}</span>}
          </p>
        )}
        {hint && <p className="mt-1.5 text-xs leading-relaxed text-muted-foreground">{hint}</p>}
        {children}
        {stale && !loading && <p className="mt-2 text-xs text-warning-fg">{staleLabel}</p>}
        {footer && <div className="mt-auto pt-3">{footer}</div>}
      </CardContent>
    </Card>
  );
}
