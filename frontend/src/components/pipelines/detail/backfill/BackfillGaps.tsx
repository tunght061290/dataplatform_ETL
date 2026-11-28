import { useEffect, useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import { useTranslation } from 'react-i18next';
import { Link } from 'react-router-dom';
import api from '@/lib/api';
import { extractApiError } from '@/lib/apiError';
import { formatAppDateTime } from '@/lib/formatters';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Checkbox } from '@/components/ui/checkbox';
import { Input } from '@/components/ui/input';
import type { Pipeline } from '@/types/pipeline';
import { MAX_PARTS, type Draft, type GapTable, type GapsReport } from './types';

// The slices each sliced table should hold since the pipeline took over, read
// against the target. Nothing else in the product can tell an operator which
// day a nightly load lost, and a later run never loads it back on its own.

type Missing = GapTable['missing'][number];

const keyOf = (table: GapTable, value: string) => `${table.table_id}|${value}`;

export default function BackfillGaps({
  pipeline,
  onPlan,
}: {
  pipeline: Pipeline;
  onPlan: (draft: Draft) => void;
}) {
  const { t } = useTranslation();
  const [since, setSince] = useState('');
  const [until, setUntil] = useState('');
  const [checked, setChecked] = useState({ since: '', until: '' });
  // Missing slices start selected unless the last load of one read nothing:
  // reloading those would most likely read nothing again.
  const [overrides, setOverrides] = useState<Record<string, boolean>>({});
  const query = useQuery<GapsReport>({
    queryKey: ['pipelines', pipeline.id, 'backfill-gaps', checked.since, checked.until],
    queryFn: async () =>
      (
        await api.get(`/pipelines/${pipeline.id}/backfills/gaps`, {
          params: { since: checked.since || undefined, until: checked.until || undefined },
        })
      ).data,
    staleTime: 60_000,
  });
  const report = query.data;
  useEffect(() => setOverrides({}), [report?.generated_at]);
  const chosen = (table: GapTable, slice: Missing) =>
    overrides[keyOf(table, slice.value)] ?? !slice.source_empty;
  const picked = (report?.tables ?? [])
    .map((table) => ({
      table,
      values: table.missing.filter((slice) => chosen(table, slice)).map((s) => s.value),
    }))
    .filter((row) => row.values.length > 0);
  const total = picked.reduce((sum, row) => sum + row.values.length, 0);
  const setAll = (value: boolean) =>
    setOverrides(
      Object.fromEntries(
        (report?.tables ?? []).flatMap((table) =>
          table.missing.map((slice) => [keyOf(table, slice.value), value]),
        ),
      ),
    );
  const anyMissing = (report?.tables ?? []).some((table) => table.missing.length > 0);
  const erroredTables = (report?.tables ?? []).filter((table) => table.supported && !!table.error).length;

  return (
    <section aria-labelledby="backfill-gaps-title" className="space-y-3">
      <div className="flex flex-wrap items-end justify-between gap-3">
        <div className="max-w-2xl space-y-1">
          <h3 id="backfill-gaps-title" className="text-sm font-semibold">
            {t('batchOps.gaps.title')}
          </h3>
          <p className="text-xs text-muted-foreground">
            {report
              ? t('batchOps.gaps.help', { since: report.since, until: report.until })
              : t('batchOps.gaps.helpLoading')}
          </p>
        </div>
        <form
          className="flex flex-wrap items-end gap-2"
          onSubmit={(event) => {
            event.preventDefault();
            setChecked({ since, until });
          }}
        >
          <label className="space-y-1 text-xs">
            <span>{t('batchOps.gaps.since')}</span>
            <Input type="date" value={since} onChange={(e) => setSince(e.target.value)} />
          </label>
          <label className="space-y-1 text-xs">
            <span>{t('batchOps.gaps.until')}</span>
            <Input type="date" value={until} onChange={(e) => setUntil(e.target.value)} />
          </label>
          <Button type="submit" variant="outline" disabled={query.isFetching}>
            {t('batchOps.gaps.check')}
          </Button>
        </form>
      </div>

      {query.isLoading && (
        <p role="status" className="text-sm text-muted-foreground">
          {t('batchOps.gaps.loading')}
        </p>
      )}
      {query.isError && (
        <div role="alert" className="flex flex-wrap items-center gap-3 text-sm text-destructive">
          {extractApiError(query.error, t('batchOps.error'))}
          <Button size="sm" variant="outline" onClick={() => query.refetch()}>
            {t('common.retry')}
          </Button>
        </div>
      )}
      {report && (
        <div className="space-y-2">
          {report.tables.map((table) => (
            <GapRow
              key={table.table_id}
              table={table}
              base={`/pipelines/${pipeline.id}`}
              chosen={(slice) => chosen(table, slice)}
              toggle={(slice, value) =>
                setOverrides((prev) => ({ ...prev, [keyOf(table, slice.value)]: value }))
              }
            />
          ))}
          {/* "Không thiếu lát nào" only when every checkable table was actually
              checked — tables whose check errored must not count as complete. */}
          {!anyMissing && erroredTables === 0 && (
            <p className="text-sm text-success">{t('batchOps.gaps.none')}</p>
          )}
          {!anyMissing && erroredTables > 0 && (
            <p className="text-sm text-warning-fg">
              {t('batchOps.gaps.notChecked', 'Không kiểm tra được {{count}} bảng — xem lỗi ở từng bảng phía trên.', { count: erroredTables })}
            </p>
          )}
        </div>
      )}
      {anyMissing && (
        <div className="flex flex-wrap items-center gap-2 border-t pt-3">
          <Button
            disabled={total === 0 || total > MAX_PARTS}
            onClick={() =>
              onPlan({
                name: t('batchOps.gaps.campaignName', { date: report?.until ?? '' }),
                tables: picked.map(({ table, values }) => ({ table_id: table.table_id, values })),
              })
            }
          >
            {t('batchOps.gaps.plan', { count: total })}
          </Button>
          <Button variant="ghost" size="sm" onClick={() => setAll(true)}>
            {t('batchOps.gaps.selectAll')}
          </Button>
          <Button variant="ghost" size="sm" onClick={() => setAll(false)}>
            {t('batchOps.gaps.selectNone')}
          </Button>
          {total > MAX_PARTS && (
            <p role="alert" className="text-xs text-destructive">
              {t('batchOps.gaps.tooMany', { max: MAX_PARTS })}
            </p>
          )}
        </div>
      )}
    </section>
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
  const name = `${table.source_table} → ${table.sink_table}`;
  return (
    <div className="space-y-2 rounded-md border p-3" data-testid={`gap-${table.sink_table}`}>
      <div className="flex flex-wrap items-center gap-2 text-sm">
        <span className="break-all font-medium">{name}</span>
        {table.supported && !table.error && (
          <>
            <Badge variant={table.missing.length ? 'danger' : 'success'}>
              {table.missing.length
                ? t('batchOps.gaps.missingCount', { count: table.missing.length })
                : t('batchOps.gaps.complete')}
            </Badge>
            <span className="text-xs text-muted-foreground">
              {t('batchOps.gaps.coverage', {
                present: table.present,
                expected: table.expected,
                column: table.watermark_column,
                grain: t(`batchOps.gaps.grain.${table.grain ?? 'day'}`),
              })}
            </span>
          </>
        )}
      </div>
      {!table.supported && (
        <p className="text-xs text-muted-foreground">
          {t(`batchOps.gaps.reason.${table.reason ?? 'expression'}`)}
          {table.error ? ` ${table.error}` : ''}
        </p>
      )}
      {table.supported && table.error && <p className="text-xs text-warning">{table.error}</p>}
      {table.missing.length > 0 && (
        <ul className="flex flex-wrap gap-2" aria-label={t('batchOps.gaps.missingList', { name })}>
          {table.missing.map((slice) => (
            <li key={slice.value}>
              <label className="flex items-center gap-1.5 rounded border px-2 py-1 font-mono text-xs">
                <Checkbox
                  checked={chosen(slice)}
                  onCheckedChange={(value) => toggle(slice, value === true)}
                  aria-label={slice.value}
                />
                {slice.value}
                {slice.source_empty && (
                  <span className="font-sans text-muted-foreground">
                    · {t('batchOps.gaps.sourceEmpty')}
                  </span>
                )}
                {slice.last_attempt && slice.last_attempt.status !== 'success' && (
                  <Link
                    className="font-sans text-destructive underline"
                    to={`${base}?tab=runs&runId=${slice.last_attempt.run_id}`}
                  >
                    {t('batchOps.gaps.failedRun', { n: slice.last_attempt.run_number })}
                  </Link>
                )}
              </label>
            </li>
          ))}
        </ul>
      )}
      {table.pending.length > 0 && (
        <p className="text-xs text-muted-foreground">
          {t('batchOps.gaps.pending', {
            values: table.pending.map((p) => p.value).join(', '),
          })}
        </p>
      )}
      {table.scheduled.length > 0 && (
        <p className="text-xs text-muted-foreground">
          {t('batchOps.gaps.scheduled', {
            values: table.scheduled.map((s) => s.value).join(', '),
            at: formatAppDateTime(table.scheduled[0].next_fire_at),
          })}
        </p>
      )}
      {(table.unknown ?? []).length > 0 && (
        <p className="text-xs text-muted-foreground">
          {t('batchOps.gaps.unknown', {
            values: table.unknown.map((u) => u.value).join(', '),
            from: table.history_from ? formatAppDateTime(table.history_from) : '—',
          })}
        </p>
      )}
    </div>
  );
}
