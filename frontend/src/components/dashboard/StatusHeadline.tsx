import type { ReactNode } from 'react';
import { AlertOctagon, AlertTriangle, CheckCircle2, HelpCircle } from 'lucide-react';
import { cn } from '@/lib/utils';
import type { Tone } from './StateBar';

const SKIN: Record<Tone, string> = {
  success: 'border-success-border bg-success-bg text-success-fg',
  danger: 'border-danger-border bg-danger-bg text-danger-fg',
  warning: 'border-warning-border bg-warning-bg text-warning-fg',
  info: 'border-info-border bg-info-bg text-info-fg',
  neutral: 'border-border bg-muted/30 text-muted-foreground',
};
const ICON: Record<Tone, typeof CheckCircle2> = {
  success: CheckCircle2,
  danger: AlertOctagon,
  warning: AlertTriangle,
  info: HelpCircle,
  neutral: HelpCircle,
};

/** The two-second answer, kept on one line at the top of the page.
 *
 * Every console that operators actually trust — Snowsight, Datadog, GitHub —
 * opens with a single verdict instead of making the reader assemble one out of
 * a tile grid. The verdict is a sentence, not a colour: an operator reading it
 * over someone's shoulder still learns what is wrong. */
export default function StatusHeadline({
  tone, headline, detail, action, className,
}: {
  tone: Tone;
  headline: string;
  detail?: string;
  action?: ReactNode;
  className?: string;
}) {
  const Icon = ICON[tone];
  return (
    <div role="status" className={cn('flex flex-wrap items-center gap-x-3 gap-y-1.5 rounded-xl border px-4 py-3', SKIN[tone], className)}>
      <Icon className="h-4 w-4 shrink-0" aria-hidden />
      <p className="min-w-48 flex-1 text-sm">
        <span className="font-semibold">{headline}</span>
        {detail && <span className="ml-2 opacity-90">{detail}</span>}
      </p>
      {action}
    </div>
  );
}
