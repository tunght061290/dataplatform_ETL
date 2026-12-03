import { useEffect, useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import { useTranslation } from 'react-i18next';
import { Link } from 'react-router-dom';
import { CheckCircle2, Info, Loader2 } from 'lucide-react';
import api from '@/lib/api';
import { extractApiError } from '@/lib/apiError';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent } from '@/components/ui/card';
import { Checkbox } from '@/components/ui/checkbox';
import { Input } from '@/components/ui/input';
import type { Pipeline } from '@/types/pipeline';
import { MAX_PARTS, type Draft, type GapTable, type GapsReport } from './types';
import { displayDate } from './format';

// The days/months each sliced table should hold since the pipeline took
// over, checked against the target. Only tables with something to fix get a
// row; the rest is one line. Nothing else in the product can tell which day
// a nightly load lost, and a later run never loads it back on its own.

type Missing = GapTable['missing'][number];
const keyOf = (table: GapTable, value: string) => `${table.table_id}|${value}`;

export default function BackfillGaps({
  pipeline,
  onPlan,
  onRange,
}: {
  pipeline: Pipeline;
  onPlan: (draft: Draft) => void;
  onRange: () => void;
}) {
  const { t } = useTranslation();
  const [window, setWindow] = useState({ since: '', until: '' });
  const [editing, setEditing] = useState(false);
  const [draftWindow, setDraftWindow] = useState({ since: '', until: '' });
  // Missing slices start ticked unless their last load read nothing: those
  // would most likely read nothing again.
  const [overrides, setOverrides] = useState<Record<string, boolean>>({});
  const query = useQuery<GapsReport>({
    queryKey: ['pipelines', pipeline.id, 'backfill-gaps', window.since, window.until],
    queryFn: async () =>
      (
        await api.get(`/pipelines/${pipeline.id}/backfills/gaps`, {
          params: { since: window.since || undefined, until: window.until || undefined },
        })
      ).data,
    staleTime: 60_000,
  });
  const report = query.data;
  useEffect(() => setOverrides({}), [report?.generated_at]);

  const tables = report?.tables ?? [];
  const chosen = (table: GapTable, slice: Missing) =>
    overrides[keyOf(table, slice.value)] ?? !slice.source_empty;
  const picked = tables
    .map((table) => ({ table, values: table.missing.filter((s) => chosen(table, s)).map((s) => s.value) }))
    .filter((row) => row.values.length > 0);
  const total = picked.reduce((sum, row) => sum + row.values.length, 0);
  const setAll = (value: boolean) =>
    setOverrides(Object.fromEntries(tables.flatMap((tb) => tb.missing.map((s) => [keyOf(tb, s.value), value]))));

  const problems = tables.filter((tb) => tb.supported && (tb.missing.length > 0 || tb.error));
  const complete = tables.filter((tb) => tb.supported && !tb.error && tb.missing.length === 0);
  const unsupported = tables.filter((tb) => !tb.supported);

  return (
    <Card>
      <CardContent className="space-y-3 pt-5">
        <div className="flex flex-wrap items-center gap-x-3 gap-y-2">
          <h3 className="text-sm font-semibold">{t('batchOps.gaps.title')}</h3>
          {report && !editing && (
            <span className="text-xs text-muted-foreground">
              {displayDate(report.since)} → {displayDate(report.until)}{' '}
              <button
                type="button"
                className="text-primary underline-offset-4 hover:underline"
                onClick={() => {
                  setDraftWindow({ since: report.since, until: report.until });
                  setEditing(true);
                }}
              >
                {t('batchOps.gaps.change')}
              </button>
            </span>
          )}
          {editing && (
            <form
              className="flex flex-wrap items-center gap-2"
              onSubmit={(e) => {
                e.preventDefault();
                setWindow(draftWindow);
                setEditing(false);
              }}
            >
              <Input type="date" className="h-8 w-40 text-xs" aria-label={t('batchOps.range.from')}
                value={draftWindow.since} onChange={(e) => setDraftWindow((w) => ({ ...w, since: e.target.value }))} />
              <span className="text-xs">→</span>
              <Input type="date" className="h-8 w-40 text-xs" aria-label={t('batchOps.range.to')}
                value={draftWindow.until} onChange={(e) => setDraftWindow((w) => ({ ...w, until: e.target.value }))} />
              <Button type="submit" size="sm" variant="outline" className="h-8">{t('batchOps.gaps.check')}</Button>
            </form>
          )}
          <Button size="sm" variant="outline" className="ml-auto h-8" onClick={onRange}>
            {t('batchOps.range.open')}
          </Button>
        </div>

        {query.isLoading && (
          <p role="status" className="flex items-center gap-2 text-sm text-muted-foreground">
            <Loader2 className="h-4 w-4 animate-spin" /> {t('batchOps.gaps.loading')}
          </p>
        )}
        {query.isError && (
          <div role="alert" className="flex flex-wrap items-center gap-3 text-sm text-destructive">
            {extractApiError(query.error, t('batchOps.error'))}
            <Button size="sm" variant="outline" onClick={() => query.refetch()}>{t('common.retry')}</Button>
          </div>
        )}

        {report && problems.length === 0 && complete.length > 0 && (
          <p className="flex items-center gap-2 text-sm text-success">
            <CheckCircle2 className="h-4 w-4" /> {t('batchOps.gaps.none')}
          </p>
        )}
        {problems.length > 0 && (
          <ul className="divide-y rounded-md border">
            {problems.map((table) => (
              <GapRow key={table.table_id} table={table} base={`/pipelines/${pipeline.id}`}
                chosen={(s) => chosen(table, s)}
                toggle={(s, v) => setOverrides((prev) => ({ ...prev, [keyOf(table, s.value)]: v }))} />
            ))}
          </ul>
        )}
        {report && (complete.length > 0 && problems.length > 0 || unsupported.length > 0) && (
          <div className="flex flex-wrap gap-x-4 gap-y-1 text-xs text-muted-foreground">
            {complete.length > 0 && problems.length > 0 && (
              <span className="flex items-center gap-1">
                <CheckCircle2 className="h-3.5 w-3.5 text-success" />
                {t('batchOps.gaps.completeCount', { count: complete.length })}
              </span>
            )}
            {unsupported.length > 0 && (
              <span
                className="flex cursor-help items-center gap-1"
                title={unsupported
                  .map((tb) => `${tb.sink_table}: ${t(`batchOps.gaps.reasonShort.${tb.reason ?? 'expression'}`)}`)
                  .join('\n')}
              >
                <Info className="h-3.5 w-3.5" />
                {t('batchOps.gaps.unsupported', { count: unsupported.length })}
              </span>
            )}
          </div>
        )}

        {total > 0 || problems.some((tb) => tb.missing.length) ? (
          <div className="flex flex-wrap items-center gap-3 border-t pt-3">
            <Button
              disabled={total === 0 || total > MAX_PARTS}
              onClick={() =>
                onPlan({
                  name: t('batchOps.gaps.campaignName', { date: displayDate(report?.until ?? '') }),
                  tables: picked.map(({ table, values }) => ({ table_id: table.table_id, values })),
                })
              }
            >
              {t('batchOps.gaps.plan', { count: total })}
            </Button>
            <button type="button" className="text-xs text-primary hover:underline" onClick={() => setAll(true)}>
              {t('batchOps.gaps.selectAll')}
            </button>
            <button type="button" className="text-xs text-primary hover:underline" onClick={() => setAll(false)}>
              {t('batchOps.gaps.selectNone')}
            </button>
            {total > MAX_PARTS && (
              <span role="alert" className="text-xs text-destructive">{t('batchOps.gaps.tooMany', { max: MAX_PARTS })}</span>
            )}
          </div>
        ) : null}
      </CardContent>
    </Card>
  );
}

function GapRow({
  table,
  base,
  chosen,
  toggle,
}: {
  table: GapTable;
  base: string;
  chosen: (slice: Missing) => boolean;
  toggle: (slice: Missing, value: boolean) => void;
}) {
  const { t } = useTranslation();
  const upcoming = [...table.pending, ...table.scheduled].map((s) => s.value);
  const unknown = (table.unknown ?? []).map((u) => u.value);
  return (
    <li className="space-y-2 px-3 py-2.5" data-testid={`gap-${table.sink_table}`}>
      <div className="flex flex-wrap items-center gap-2 text-sm">
        <span className="min-w-0 truncate font-mono text-xs" title={`${table.source_table} → ${table.sink_table}`}>
          {table.sink_table}
        </span>
        {table.missing.length > 0 && (
          <Badge variant="danger">{t('batchOps.gaps.missingCount', { count: table.missing.length })}</Badge>
        )}
        <span className="text-[11px] text-muted-foreground">{table.watermark_column}</span>
      </div>
      {table.error && <p className="text-xs text-warning">{t('batchOps.gaps.notChecked')}: {table.error}</p>}
      {table.missing.length > 0 && (
        <ul className="flex flex-wrap gap-1.5" aria-label={table.sink_table}>
          {table.missing.map((slice) => (
            <li key={slice.value}>
              <label className="flex cursor-pointer items-center gap-1.5 rounded border px-2 py-0.5 font-mono text-xs hover:bg-muted/50">
                <Checkbox checked={chosen(slice)} onCheckedChange={(v) => toggle(slice, v === true)} aria-label={slice.value} />
                {slice.value}
                {slice.source_empty && (
                  <span className="font-sans text-[11px] text-muted-foreground" title={t('batchOps.gaps.sourceEmptyTitle')}>
                    {t('batchOps.gaps.sourceEmpty')}
                  </span>
                )}
                {slice.last_attempt && slice.last_attempt.status !== 'success' && (
                  <Link className="font-sans text-[11px] text-destructive hover:underline"
                    to={`${base}?tab=runs&runId=${slice.last_attempt.run_id}`}>
                    #{slice.last_attempt.run_number}
                  </Link>
                )}
              </label>
            </li>
          ))}
        </ul>
      )}
      {(upcoming.length > 0 || unknown.length > 0) && (
        <p className="text-[11px] text-muted-foreground">
          {upcoming.length > 0 && t('batchOps.gaps.upcoming', { values: upcoming.join(', ') })}
          {upcoming.length > 0 && unknown.length > 0 && ' · '}
          {unknown.length > 0 && (
            <span title={t('batchOps.gaps.unknownTitle')}>{t('batchOps.gaps.unknownShort', { values: unknown.join(', ') })}</span>
          )}
        </p>
      )}
    </li>
  );
}
