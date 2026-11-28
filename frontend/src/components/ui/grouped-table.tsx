import { useCallback, useMemo, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { ChevronDown, ChevronRight, Layers } from 'lucide-react';
import { cn } from '@/lib/utils';
import { Button } from '@/components/ui/button';
import { TableCell, TableRow } from '@/components/ui/table';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuLabel,
  DropdownMenuRadioGroup,
  DropdownMenuRadioItem,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';

/**
 * Grouping is a *display mode*, not a structure — the pattern Linear, Dagster
 * and dbt converged on. Every axis here is derived from data the row already
 * carries, so switching one never costs a round-trip.
 *
 * Group headers are plain rows, not `position: sticky`. `<Table>` renders an
 * `overflow-auto` wrapper with no height cap, so a sticky child pins to a
 * container that never scrolls — it would drift instead of stick. Lists this
 * size gain nothing from it either way.
 */

/** Row health, rolled up onto the group header so a sick group reads at a glance. */
export type GroupTone = 'ok' | 'run' | 'bad' | 'idle';

export interface GroupByOption<T> {
  id: string;
  label: string;
  /** One line in the menu explaining what the axis splits on. */
  hint?: string;
  /**
   * Omit for the flat option. Returning an array fans the row out into every
   * key it carries — right for tag-like axes (a model really does belong to
   * two chuyên đề) and wrong for exclusive ones, which return a single string.
   */
  keyOf?: (item: T) => string | string[];
  /** Tailwind `bg-*` class or a raw CSS color. Falls back to a hashed palette. */
  colorOf?: (item: T, key: string) => string;
  /** Keys pushed to the bottom regardless of size, e.g. "Chưa phân loại". */
  isResidual?: (key: string) => boolean;
  /**
   * Fixed order for axes whose groups have a natural sequence (run state:
   * running before failed before ok). Lower first; overrides size.
   */
  rank?: (key: string) => number;
}

export interface BuiltGroup<T> {
  key: string;
  color: string;
  items: T[];
}

/**
 * Mid-saturation hues at matched lightness, each with a dark-mode step so the
 * rail keeps the same weight on either ground.
 */
const RAIL_PALETTE = [
  'bg-primary',
  'bg-teal-500 dark:bg-teal-400',
  'bg-violet-500 dark:bg-violet-400',
  'bg-amber-500 dark:bg-amber-400',
  'bg-rose-500 dark:bg-rose-400',
  'bg-sky-500 dark:bg-sky-400',
  'bg-orange-500 dark:bg-orange-400',
  'bg-slate-400 dark:bg-slate-500',
];

export const RESIDUAL_RAIL = 'bg-muted-foreground/40';

function isRawColor(c: string): boolean {
  return c.startsWith('#') || c.startsWith('rgb') || c.startsWith('hsl');
}

function hashRail(key: string): string {
  let h = 0;
  for (let i = 0; i < key.length; i += 1) h = (h * 31 + key.charCodeAt(i)) | 0;
  return RAIL_PALETTE[Math.abs(h) % RAIL_PALETTE.length];
}

/** Groups in descending size; residual keys last. Returns [] for the flat option. */
export function buildGroups<T>(
  items: T[],
  option: GroupByOption<T> | undefined,
): BuiltGroup<T>[] {
  if (!option?.keyOf) return [];
  const keyOf = option.keyOf;
  const map = new Map<string, BuiltGroup<T>>();
  for (const item of items) {
    const raw = keyOf(item);
    const keys = (Array.isArray(raw) ? raw : [raw]).filter(Boolean);
    for (const key of keys.length ? keys : ['—']) {
      let g = map.get(key);
      if (!g) {
        g = {
          key,
          color: option.colorOf?.(item, key) ?? hashRail(key),
          items: [],
        };
        map.set(key, g);
      }
      g.items.push(item);
    }
  }
  const residual = option.isResidual;
  const rank = option.rank;
  return [...map.values()].sort((a, b) => {
    if (rank) {
      const d = rank(a.key) - rank(b.key);
      if (d !== 0) return d;
    }
    if (residual) {
      const ra = residual(a.key) ? 1 : 0;
      const rb = residual(b.key) ? 1 : 0;
      if (ra !== rb) return ra - rb;
    }
    return b.items.length - a.items.length || a.key.localeCompare(b.key, 'vi');
  });
}

function readCollapsed(key: string): Set<string> {
  try {
    const raw = localStorage.getItem(key);
    const parsed: unknown = raw ? JSON.parse(raw) : [];
    return new Set(Array.isArray(parsed) ? parsed.filter((k) => typeof k === 'string') : []);
  } catch {
    return new Set();
  }
}

/**
 * Collapse state + the currently selected axis, both persisted per list — a
 * group folded away stays folded when the operator comes back to the list.
 */
export function useGrouping<T>(
  storageKey: string,
  options: GroupByOption<T>[],
  defaultId: string,
) {
  const [groupId, setGroupIdRaw] = useState<string>(() => {
    try {
      const saved = localStorage.getItem(storageKey);
      if (saved && options.some((o) => o.id === saved)) return saved;
    } catch {
      /* private mode / blocked storage — the default is correct */
    }
    return defaultId;
  });
  const collapsedKey = `${storageKey}:collapsed:${groupId}`;
  const [collapsed, setCollapsedRaw] = useState<Set<string>>(() =>
    readCollapsed(collapsedKey),
  );

  const setCollapsed = useCallback(
    (update: (prev: Set<string>) => Set<string>) => {
      setCollapsedRaw((prev) => {
        const next = update(prev);
        try {
          localStorage.setItem(collapsedKey, JSON.stringify([...next]));
        } catch {
          /* persistence is a convenience, never a requirement */
        }
        return next;
      });
    },
    [collapsedKey],
  );

  const setGroupId = useCallback(
    (next: string) => {
      setGroupIdRaw(next);
      setCollapsedRaw(readCollapsed(`${storageKey}:collapsed:${next}`));
      try {
        localStorage.setItem(storageKey, next);
      } catch {
        /* persistence is a convenience, never a requirement */
      }
    },
    [storageKey],
  );

  const toggle = useCallback(
    (key: string) => {
      setCollapsed((prev) => {
        const next = new Set(prev);
        if (next.has(key)) next.delete(key);
        else next.add(key);
        return next;
      });
    },
    [setCollapsed],
  );

  /** Fold every group in `keys`, or open them all when `keys` is empty. */
  const setAll = useCallback(
    (keys: string[]) => setCollapsed(() => new Set(keys)),
    [setCollapsed],
  );

  const option = useMemo(
    () => options.find((o) => o.id === groupId) ?? options[0],
    [options, groupId],
  );

  return { groupId, setGroupId, option, collapsed, toggle, setAll };
}

export function GroupByMenu<T>({
  options,
  value,
  onChange,
}: {
  options: GroupByOption<T>[];
  value: string;
  onChange: (id: string) => void;
}) {
  const { t } = useTranslation();
  const active = options.find((o) => o.id === value);
  const grouping = !!active?.keyOf;

  return (
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <Button
          variant="outline"
          size="sm"
          className={cn(
            'h-9 gap-1.5',
            grouping && 'border-primary bg-accent text-accent-foreground',
          )}
        >
          <Layers className="h-4 w-4" />
          <span className="max-w-[13rem] truncate">
            {grouping
              ? t('grouping.active', 'Nhóm: {{label}}', { label: active?.label })
              : t('grouping.trigger', 'Nhóm theo')}
          </span>
          <ChevronDown className="h-3.5 w-3.5 opacity-60" />
        </Button>
      </DropdownMenuTrigger>
      <DropdownMenuContent align="end" className="w-72">
        <DropdownMenuLabel className="text-[10px] uppercase tracking-wide text-muted-foreground">
          {t('grouping.trigger', 'Nhóm theo')}
        </DropdownMenuLabel>
        <DropdownMenuRadioGroup value={value} onValueChange={onChange}>
          {options.map((o) => (
            <DropdownMenuRadioItem
              key={o.id}
              value={o.id}
              className="items-start py-2"
            >
              <div className="min-w-0">
                <div
                  className={cn(
                    'text-sm leading-tight',
                    o.id === value && 'font-semibold',
                  )}
                >
                  {o.label}
                </div>
                {o.hint && (
                  <div className="mt-0.5 text-xs leading-snug text-muted-foreground">
                    {o.hint}
                  </div>
                )}
              </div>
            </DropdownMenuRadioItem>
          ))}
        </DropdownMenuRadioGroup>
      </DropdownMenuContent>
    </DropdownMenu>
  );
}

const TONE_PILL: Record<GroupTone, string> = {
  bad: 'bg-destructive/10 text-destructive border-destructive/30',
  run: 'bg-primary/10 text-primary border-primary/30',
  ok: 'bg-success/10 text-success border-success/30',
  idle: 'bg-muted text-muted-foreground border-transparent',
};

/**
 * Roll-up shown on the header. Problems first, and a plain "all good" instead
 * of a count when nothing needs attention — the point is to spot the sick
 * group, not to read four numbers on every healthy one.
 */
function HealthPills({ tones }: { tones: GroupTone[] }) {
  const { t } = useTranslation();
  const count = { ok: 0, run: 0, bad: 0, idle: 0 };
  for (const tone of tones) count[tone] += 1;

  const pills: { key: string; tone: GroupTone; label: string }[] = [];
  if (count.bad)
    pills.push({
      key: 'bad',
      tone: 'bad',
      label: t('grouping.health.bad', '{{n}} lỗi', { n: count.bad }),
    });
  if (count.run)
    pills.push({
      key: 'run',
      tone: 'run',
      label: t('grouping.health.run', '{{n}} đang chạy', { n: count.run }),
    });
  if (count.ok && !count.bad && !count.run)
    pills.push({
      key: 'ok',
      tone: 'ok',
      label: t('grouping.health.allOk', 'Bình thường'),
    });
  else if (count.ok)
    pills.push({
      key: 'ok',
      tone: 'ok',
      label: t('grouping.health.ok', '{{n}} tốt', { n: count.ok }),
    });
  if (count.idle && !count.ok && !count.bad && !count.run)
    pills.push({
      key: 'idle',
      tone: 'idle',
      label: t('grouping.health.idle', 'Chưa chạy'),
    });

  if (pills.length === 0) return null;
  return (
    <div className="flex flex-wrap items-center gap-1">
      {pills.map((p) => (
        <span
          key={p.key}
          className={cn(
            'inline-flex items-center rounded-full border px-2 py-px text-[10px] font-semibold tabular',
            TONE_PILL[p.tone],
          )}
        >
          {p.label}
        </span>
      ))}
    </div>
  );
}

export function GroupHeaderRow({
  colSpan,
  name,
  count,
  color,
  expanded,
  onToggle,
  tones,
  action,
}: {
  colSpan: number;
  name: string;
  count: number;
  color: string;
  expanded: boolean;
  onToggle: () => void;
  tones?: GroupTone[];
  action?: React.ReactNode;
}) {
  const { t } = useTranslation();
  const Chevron = expanded ? ChevronDown : ChevronRight;
  return (
    <TableRow className="border-t bg-muted/30 hover:bg-muted/50" data-group-key={name}>
      <TableCell colSpan={colSpan} className="p-0">
        {/* The cell spans a table that can be wider than the viewport, so the
            summary is pinned to the left edge of the scroll container — a
            roll-up you have to scroll sideways to reach is no roll-up. */}
        <div className="sticky left-0 flex w-fit max-w-full items-center gap-2 px-3 py-1.5">
          <button
            type="button"
            onClick={onToggle}
            aria-expanded={expanded}
            className="-mx-1 flex min-w-0 items-center gap-2 rounded px-1 py-0.5 text-left focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
            title={
              expanded
                ? t('grouping.collapse', 'Thu gọn nhóm')
                : t('grouping.expand', 'Mở nhóm')
            }
          >
            <Chevron className="h-4 w-4 shrink-0 text-muted-foreground" />
            {/* Subject colors arrive as hex from the DB; every other axis
                names a Tailwind class so it can carry a dark-mode step. */}
            <span
              className={cn(
                'h-4 w-[3px] shrink-0 rounded-full',
                isRawColor(color) ? undefined : color,
              )}
              style={isRawColor(color) ? { backgroundColor: color } : undefined}
            />
            <span className="truncate text-sm font-semibold">{name}</span>
            <span className="shrink-0 rounded-full bg-background px-1.5 text-[11px] font-semibold tabular text-muted-foreground">
              {count}
            </span>
          </button>
          {tones && tones.length > 0 && <HealthPills tones={tones} />}
          {action}
        </div>
      </TableCell>
    </TableRow>
  );
}
