import { useId } from 'react';
import { useTranslation } from 'react-i18next';
import { Loader2, Play } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { Checkbox } from '@/components/ui/checkbox';
import { cn } from '@/lib/utils';

interface Props {
  /** Ids of the rows shown right now (after search and filter). */
  visibleIds: readonly string[];
  selected: ReadonlySet<string>;
  total: number;
  onSelectVisible: (on: boolean) => void;
  onClear: () => void;
  onRun: () => void;
  /** Why Run cannot be pressed now, shown next to the button rather than in a
   *  hover tooltip — a greyed button whose reason only surfaced on hover read
   *  as broken (see the row action slot in TablesSyncList). */
  blockedReason: string | null;
  isStarting: boolean;
}

/** The header row of the table list. Idle, it is the "select all" control;
 *  once a table is picked it turns into the batch action bar, in place, so
 *  the list below never jumps. It sits outside the list's scroll area and
 *  stays in view however far the operator scrolls. */
export default function TableSelectionBar({
  visibleIds,
  selected,
  total,
  onSelectVisible,
  onClear,
  onRun,
  blockedReason,
  isStarting,
}: Props) {
  const { t } = useTranslation();
  const checkboxId = useId();
  const count = selected.size;
  const shownSelected = visibleIds.filter((id) => selected.has(id)).length;
  const hidden = count - shownSelected;
  const allShown = visibleIds.length > 0 && shownSelected === visibleIds.length;
  const active = count > 0;

  return (
    <div
      role="toolbar"
      aria-label={t('pipelines.detail.tables.selectionToolbar')}
      className={cn(
        'flex min-h-9 flex-wrap items-center gap-x-3 gap-y-1 rounded-md border px-1.5 py-1 text-xs transition-colors',
        active ? 'border-primary/30 bg-primary/5' : 'border-transparent',
      )}
    >
      <Checkbox
        id={checkboxId}
        checked={allShown ? true : shownSelected > 0 ? 'indeterminate' : false}
        disabled={visibleIds.length === 0}
        onClick={(e) => {
          e.preventDefault();
          onSelectVisible(!allShown);
        }}
        aria-label={
          allShown
            ? t('pipelines.detail.tables.deselectShown')
            : t('pipelines.detail.tables.selectAll', { count: visibleIds.length })
        }
      />
      {active ? (
        <>
          <span aria-live="polite" className="font-medium text-foreground tabular-nums">
            {t('pipelines.detail.tables.selectedCount', { count, total })}
          </span>
          {hidden > 0 && (
            <span className="text-muted-foreground">
              {t('pipelines.detail.tables.selectedHidden', { count: hidden })}
            </span>
          )}
          <button
            type="button"
            onClick={onClear}
            className="rounded-sm text-primary underline-offset-4 hover:underline focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
          >
            {t('pipelines.detail.tables.clearSelection')}
          </button>
          <div className="ml-auto flex items-center gap-2">
            {blockedReason && (
              <span className="text-muted-foreground">{blockedReason}</span>
            )}
            <Button
              type="button"
              size="sm"
              className="h-7 gap-1 px-2.5 text-xs"
              disabled={!!blockedReason || isStarting}
              onClick={onRun}
            >
              {isStarting ? (
                <Loader2 className="h-3.5 w-3.5 animate-spin" />
              ) : (
                <Play className="h-3.5 w-3.5" />
              )}
              {t('pipelines.detail.tables.runSelected', { count })}
            </Button>
          </div>
        </>
      ) : (
        <>
          <label
            htmlFor={checkboxId}
            className="cursor-pointer select-none text-muted-foreground"
          >
            {t('pipelines.detail.tables.selectAll', { count: visibleIds.length })}
          </label>
          <span className="ml-auto hidden text-muted-foreground/70 sm:inline">
            {t('pipelines.detail.tables.shiftHint')}
          </span>
        </>
      )}
    </div>
  );
}
