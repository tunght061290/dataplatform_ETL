import { useEffect, useMemo, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Button } from '@/components/ui/button';
import { Checkbox } from '@/components/ui/checkbox';
import { Input } from '@/components/ui/input';
import {
  Dialog,
  DialogContent,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import type { Pipeline, PipelineTable } from '@/types/pipeline';
import type { Draft, TableRequest } from './types';
import { dateToWatermark, displayDate, splits, takesDates, type Split } from './format';

// Reload a range picked by hand: tables + one date range. Each table gets the
// range in its own watermark format (20261120 / 2026-11-20 / 202611); a table
// whose column does not hold dates takes its bounds typed by hand. The name
// of the campaign is derived, never asked for.

type SplitChoice = 'auto' | Split;

export function incrementalTables(pipeline: Pipeline): PipelineTable[] {
  return (pipeline.tables ?? []).filter(
    (table) => (table.sync_mode ?? pipeline.sync_mode) === 'incremental' && table.watermark_column,
  );
}

export default function BackfillRangeDialog({
  pipeline,
  open,
  preselect,
  onClose,
  onPlan,
}: {
  pipeline: Pipeline;
  open: boolean;
  /** Table ids ticked when the dialog opens (e.g. a recovery). */
  preselect?: string[];
  onClose: () => void;
  onPlan: (draft: Draft) => void;
}) {
  const { t } = useTranslation();
  const tables = useMemo(() => incrementalTables(pipeline), [pipeline]);
  const [picked, setPicked] = useState<Set<string>>(new Set());
  const [from, setFrom] = useState('');
  const [to, setTo] = useState('');
  const [manual, setManual] = useState<Record<string, { from: string; to: string }>>({});
  const [split, setSplit] = useState<SplitChoice>('auto');

  useEffect(() => {
    if (!open) return;
    setPicked(new Set(preselect ?? []));
    setSplit('auto');
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [open]);

  const chosen = tables.filter((table) => picked.has(table.id));
  const dated = chosen.filter(takesDates);
  const handTyped = chosen.filter((table) => !takesDates(table));
  const datesValid = dated.length === 0 || (!!from && !!to && from <= to);
  const manualValid = handTyped.every((table) => manual[table.id]?.from && manual[table.id]?.to);
  const ready = chosen.length > 0 && datesValid && manualValid;

  const toggle = (id: string, on: boolean) =>
    setPicked((prev) => {
      const next = new Set(prev);
      if (on) next.add(id);
      else next.delete(id);
      return next;
    });

  const submit = () => {
    const requests: TableRequest[] = chosen.map((table) => {
      const options = splits(table);
      const partition_by = split !== 'auto' && options.includes(split) ? split : options[0];
      const bounds = takesDates(table)
        ? {
            backfill_from: dateToWatermark(table.watermark_value_kind, from) ?? '',
            backfill_to: dateToWatermark(table.watermark_value_kind, to) ?? '',
          }
        : { backfill_from: manual[table.id].from.trim(), backfill_to: manual[table.id].to.trim() };
      return { table_id: table.id, partition_by, ...bounds };
    });
    const name = dated.length
      ? t('batchOps.range.name', { from: displayDate(from), to: displayDate(to) })
      : t('batchOps.range.nameManual');
    onPlan({ name, tables: requests });
  };

  return (
    <Dialog open={open} onOpenChange={(o) => !o && onClose()}>
      <DialogContent className="grid-cols-[minmax(0,1fr)] sm:max-w-xl">
        <DialogHeader>
          <DialogTitle>{t('batchOps.range.title')}</DialogTitle>
        </DialogHeader>

        {tables.length === 0 ? (
          <p className="text-sm text-muted-foreground">{t('batchOps.range.noTables')}</p>
        ) : (
          <div className="space-y-4">
            <div className="space-y-1">
              <label className="flex items-center gap-2 border-b pb-2 text-xs text-muted-foreground">
                <Checkbox
                  checked={
                    chosen.length === tables.length ? true : chosen.length ? 'indeterminate' : false
                  }
                  onCheckedChange={(v) =>
                    setPicked(v === true ? new Set(tables.map((tb) => tb.id)) : new Set())
                  }
                />
                {t('batchOps.range.allTables', { count: tables.length })}
              </label>
              <ul className="max-h-48 space-y-0.5 overflow-y-auto">
                {tables.map((table) => (
                  <li key={table.id}>
                    <label className="flex items-center gap-2 rounded px-1 py-1 text-sm hover:bg-muted/50">
                      <Checkbox
                        checked={picked.has(table.id)}
                        onCheckedChange={(v) => toggle(table.id, v === true)}
                      />
                      <span className="min-w-0 flex-1 truncate font-mono text-xs" title={table.sink_table}>
                        {table.sink_table}
                      </span>
                      <span className="shrink-0 text-[11px] text-muted-foreground">
                        {table.watermark_column}
                      </span>
                    </label>
                  </li>
                ))}
              </ul>
            </div>

            {dated.length > 0 && (
              <div className="grid grid-cols-2 gap-3">
                <label className="space-y-1 text-xs">
                  <span>{t('batchOps.range.from')}</span>
                  <Input type="date" value={from} onChange={(e) => setFrom(e.target.value)} />
                </label>
                <label className="space-y-1 text-xs">
                  <span>{t('batchOps.range.to')}</span>
                  <Input type="date" value={to} min={from || undefined} onChange={(e) => setTo(e.target.value)} />
                </label>
              </div>
            )}

            {handTyped.length > 0 && (
              <div className="space-y-2">
                <p className="text-xs text-muted-foreground">{t('batchOps.range.manual')}</p>
                {handTyped.map((table) => (
                  <div key={table.id} className="grid grid-cols-[minmax(0,1fr)_7rem_7rem] items-center gap-2">
                    <span className="truncate font-mono text-xs" title={table.sink_table}>
                      {table.sink_table}
                    </span>
                    {(['from', 'to'] as const).map((end) => (
                      <Input
                        key={end}
                        className="h-8 text-xs"
                        maxLength={100}
                        aria-label={`${table.sink_table} ${t(`batchOps.range.${end}`)}`}
                        placeholder={t(`batchOps.range.${end}`)}
                        value={manual[table.id]?.[end] ?? ''}
                        onChange={(e) =>
                          setManual((prev) => ({
                            ...prev,
                            [table.id]: { ...(prev[table.id] ?? { from: '', to: '' }), [end]: e.target.value },
                          }))
                        }
                      />
                    ))}
                  </div>
                ))}
              </div>
            )}

            {chosen.length > 0 && (
              <label className="flex items-center gap-2 text-xs text-muted-foreground">
                {t('batchOps.range.split')}
                <select
                  className="h-8 rounded-md border bg-background px-2 text-foreground"
                  value={split}
                  onChange={(e) => setSplit(e.target.value as SplitChoice)}
                >
                  {(['auto', 'range', 'day', 'month'] as const).map((option) => (
                    <option key={option} value={option}>
                      {t(`batchOps.split.${option}`)}
                    </option>
                  ))}
                </select>
              </label>
            )}
          </div>
        )}

        <DialogFooter>
          <Button variant="outline" onClick={onClose}>
            {t('common.cancel')}
          </Button>
          <Button disabled={!ready} onClick={submit}>
            {t('batchOps.range.next')}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
