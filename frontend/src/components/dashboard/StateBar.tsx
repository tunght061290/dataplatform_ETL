import { cn } from '@/lib/utils';
import { formatNumber } from '@/lib/formatters';

export type Tone = 'success' | 'danger' | 'warning' | 'info' | 'neutral';

/** Static class strings — Tailwind only keeps classes it can read literally,
 * so these can never be built by interpolation. */
const FILL: Record<Tone, string> = {
  success: 'bg-success',
  danger: 'bg-destructive',
  warning: 'bg-warning',
  info: 'bg-info',
  neutral: 'bg-gray-400',
};

export interface StateSegment {
  key: string;
  label: string;
  count: number;
  tone: Tone;
  /** Present when the slice can be drilled into. */
  onSelect?: () => void;
}

function Entry({ label, count, tone, onSelect }: Omit<StateSegment, 'key'>) {
  const body = (
    <>
      <span className={cn('h-2 w-2 shrink-0 rounded-full', FILL[tone])} aria-hidden />
      <span>{label}</span>
      <span className="font-semibold tabular-nums text-foreground">{formatNumber(count)}</span>
    </>
  );
  const shared = 'flex min-h-8 items-center gap-1.5 text-xs text-muted-foreground';
  return onSelect ? (
    <button
      type="button"
      onClick={onSelect}
      aria-label={`${label}: ${formatNumber(count)}`}
      className={cn(shared, '-mx-1.5 rounded-md px-1.5 hover:bg-muted focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring')}
    >
      {body}
    </button>
  ) : (
    <span className={shared}>{body}</span>
  );
}

/** One proportional bar over a legend, where each legend entry is the
 * drill-down control for its own slice.
 *
 * Colour never carries meaning on its own — every slice is named and counted
 * in the legend, so the reading survives greyscale printing and colour
 * blindness. Empty slices are dropped rather than rendered at zero width;
 * a legend of states that do not occur is noise, and Snowsight, Fivetran and
 * Databricks all omit them for that reason. */
export default function StateBar({
  segments,
  className,
  barClassName,
}: {
  segments: StateSegment[];
  className?: string;
  barClassName?: string;
}) {
  const shown = segments.filter((s) => s.count > 0);
  const sum = shown.reduce((n, s) => n + s.count, 0);
  return (
    <div className={className}>
      <div className={cn('flex h-2 w-full overflow-hidden rounded-full bg-muted', barClassName)} aria-hidden>
        {shown.map((s) => (
          // min 4px: 1 failure among 5,000 successes was a 0.02% sliver —
          // invisible, though it is exactly the slice that matters.
          <div key={s.key} className={cn('h-full', FILL[s.tone])} style={{ width: `${(100 * s.count) / (sum || 1)}%`, minWidth: 4 }} />
        ))}
      </div>
      {shown.length > 0 && (
        <ul className="mt-2 flex flex-wrap gap-x-4">
          {shown.map(({ key, ...entry }) => (
            <li key={key}>
              <Entry {...entry} />
            </li>
          ))}
        </ul>
      )}
    </div>
  );
}
