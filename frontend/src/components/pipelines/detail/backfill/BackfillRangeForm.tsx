import { useEffect, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { ChevronDown, ChevronRight } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { usePipelineWatermarkCurrent } from '@/hooks/usePipelines';
import type { Pipeline, PipelineTable } from '@/types/pipeline';
import type { Draft, TableRequest } from './types';

// A range picked by hand: a table that loads past a cursor rather than by
// slice, a reload wider than the schedule's window, or the recovery of a
// target that was dropped while its checkpoint stayed.

type Selection = Required<Pick<TableRequest, 'table_id' | 'backfill_from' | 'backfill_to' | 'partition_by'>>;

const isSliced = (table: PipelineTable) => /\{\{|\{%/.test(table.watermark_initial ?? '');

const EXAMPLES: Record<string, string> = {
  yyyymmdd: '20260923',
  yyyymm: '202609',
  iso_date: '2026-09-23',
  // A bare date is the whole day (the run reads it up to the next 00:00).
  iso_datetime: '2026-09-23',
  integer: '123456',
};

function splits(table: PipelineTable): Selection['partition_by'][] {
  const kind = table.watermark_value_kind ?? '';
  return [
    ...(isSliced(table) ? (['slice'] as const) : []),
    'range',
    ...(['yyyymmdd', 'iso_date', 'iso_datetime'].includes(kind) ? (['day'] as const) : []),
    ...(kind === 'yyyymm' ? (['month'] as const) : []),
    ...(kind === 'integer' ? (['value'] as const) : []),
  ];
}

export default function BackfillRangeForm({
  pipeline,
  onPlan,
}: {
  pipeline: Pipeline;
  onPlan: (draft: Draft) => void;
}) {
  const { t } = useTranslation();
  const tables = (pipeline.tables ?? []).filter(
    (table) => (table.sync_mode ?? pipeline.sync_mode) === 'incremental' && table.watermark_column,
  );
  const current = usePipelineWatermarkCurrent(pipeline.id, tables.length > 0);
  const [open, setOpen] = useState(false);
  const [name, setName] = useState('');
  const [selections, setSelections] = useState<Selection[]>([]);
  // A cursor table whose target is gone: a normal run would carry on past the
  // checkpoint and never reload the history. Prepare that range once.
  const recovery = (current.data ?? []).filter((row) => row.recovery_required);
  useEffect(() => {
    const prepared = recovery.flatMap((row) => {
      const table = tables.find((tb) => tb.sink_table === row.sink_table);
      return table && !isSliced(table) && row.suggested_backfill_from
        ? [
            {
              table_id: table.id,
              backfill_from: row.suggested_backfill_from,
              backfill_to: row.suggested_backfill_to ?? row.suggested_backfill_from,
              partition_by: 'range' as const,
            },
          ]
        : [];
    });
    if (!prepared.length) return;
    setOpen(true);
    setSelections((prev) => (prev.length ? prev : prepared));
    setName((prev) => prev || t('batchOps.range.recoveryName'));
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [recovery.length]);

  const edit = (id: string, update: Partial<Selection>) =>
    setSelections((rows) => rows.map((row) => (row.table_id === id ? { ...row, ...update } : row)));

  return (
    <section className="space-y-3 border-t pt-4">
      <button
        type="button"
        className="flex items-center gap-1 text-sm font-semibold"
        aria-expanded={open}
        onClick={() => setOpen((value) => !value)}
      >
        {open ? <ChevronDown className="h-4 w-4" /> : <ChevronRight className="h-4 w-4" />}
        {t('batchOps.range.title')}
      </button>
      {open && recovery.length > 0 && (
        <p role="alert" className="rounded border border-destructive/40 bg-destructive/10 p-2 text-xs text-destructive">
          {t('batchOps.range.recovery', {
            tables: recovery.map((row) => row.sink_table).join(', '),
          })}
        </p>
      )}
      {open && (
        <form
          className="space-y-3"
          onSubmit={(event) => {
            event.preventDefault();
            onPlan({ name: name.trim(), tables: selections });
          }}
        >
          <p className="max-w-3xl text-xs text-muted-foreground">{t('batchOps.range.help')}</p>
          <label className="block max-w-lg space-y-1 text-sm">
            <span>{t('batchOps.campaignName')}</span>
            <Input value={name} required maxLength={200} onChange={(e) => setName(e.target.value)} />
          </label>
          {tables.map((table) => {
            const selected = selections.find((row) => row.table_id === table.id);
            const example = EXAMPLES[table.watermark_value_kind ?? ''] ?? '';
            return (
              <div key={table.id} className="space-y-3 rounded-md border p-3">
                <label className="flex items-start gap-2 text-sm">
                  <input
                    type="checkbox"
                    className="mt-1"
                    checked={!!selected}
                    onChange={(e) =>
                      setSelections((rows) =>
                        e.target.checked
                          ? [
                              ...rows,
                              {
                                table_id: table.id,
                                backfill_from: '',
                                backfill_to: '',
                                partition_by: splits(table)[0],
                              },
                            ]
                          : rows.filter((row) => row.table_id !== table.id),
                      )
                    }
                  />
                  <span className="break-all">
                    {table.source_schema ? `${table.source_schema}.` : ''}
                    {table.source_table} → {table.sink_table}
                    <span className="ml-2 text-xs text-muted-foreground">
                      {table.watermark_column} ·{' '}
                      {table.watermark_value_kind ?? t('batchOps.unknownFormat')}
                    </span>
                  </span>
                </label>
                {selected && (
                  <div className="grid gap-3 sm:grid-cols-3">
                    <label className="space-y-1 text-xs">
                      <span>{t('batchOps.from')}</span>
                      <Input
                        required
                        maxLength={100}
                        placeholder={example}
                        value={selected.backfill_from}
                        onChange={(e) => edit(table.id, { backfill_from: e.target.value })}
                      />
                    </label>
                    <label className="space-y-1 text-xs">
                      <span>{t('batchOps.to')}</span>
                      <Input
                        required
                        maxLength={100}
                        placeholder={example}
                        value={selected.backfill_to}
                        onChange={(e) => edit(table.id, { backfill_to: e.target.value })}
                      />
                    </label>
                    <label className="space-y-1 text-xs">
                      <span>{t('batchOps.partition')}</span>
                      <select
                        className="h-9 w-full rounded-md border bg-background px-2"
                        value={selected.partition_by}
                        onChange={(e) =>
                          edit(table.id, { partition_by: e.target.value as Selection['partition_by'] })
                        }
                      >
                        {splits(table).map((option) => (
                          <option key={option} value={option}>
                            {t(`batchOps.split.${option}`)}
                          </option>
                        ))}
                      </select>
                    </label>
                  </div>
                )}
              </div>
            );
          })}
          <Button type="submit" variant="outline" disabled={!selections.length || !name.trim()}>
            {t('batchOps.preview')}
          </Button>
        </form>
      )}
    </section>
  );
}
