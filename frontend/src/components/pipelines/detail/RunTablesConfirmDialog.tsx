import { useRef } from 'react';
import { useTranslation } from 'react-i18next';
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from '@/components/ui/alert-dialog';
import { cn } from '@/lib/utils';
import type { RunnableTable } from './runTables';

/** Upper bound of POST /pipelines/{id}/trigger-tables (`table_ids` max_length). */
export const MAX_TABLES_PER_RUN = 500;

interface Props {
  /** null = closed. */
  tables: RunnableTable[] | null;
  /** A target that lost its data while its checkpoint survived: a normal
   *  incremental run would skip the history, so it is left out of the run. */
  needsRecovery: (table: RunnableTable) => boolean;
  onCancel: () => void;
  onConfirm: (runnable: RunnableTable[]) => void;
}

/** Confirm before queuing tables into a new run — one table from its row's
 *  Play, or a selection from the batch bar or the page's Run button. It says what the run will do to
 *  each table (full load clears and reloads; incremental resumes from the
 *  checkpoint) and which tables it will leave out and why, before anything
 *  is queued rather than in a toast afterwards. */
export default function RunTablesConfirmDialog({
  tables,
  needsRecovery,
  onCancel,
  onConfirm,
}: Props) {
  const { t } = useTranslation();
  // `tables` is null while the dialog fades out: keep the last list, or it
  // flashes "run 0 tables" right after a confirm.
  const shown = useRef<RunnableTable[]>([]);
  if (tables) shown.current = tables;
  const all = shown.current;
  const skipped = all.filter(needsRecovery);
  const runnable = all.filter((tb) => !needsRecovery(tb));
  const fullLoad = runnable.filter((tb) => tb.syncMode === 'full_load');
  const incremental = runnable.filter((tb) => tb.syncMode !== 'full_load');
  const single = all.length === 1;
  const tooMany = runnable.length > MAX_TABLES_PER_RUN;

  return (
    <AlertDialog
      open={tables !== null}
      onOpenChange={(open) => {
        if (!open) onCancel();
      }}
    >
      {/* minmax(0,1fr): without it the grid column grows to the longest
          `schema.table → sink` line and the text and buttons spill out of
          the dialog; with it each name truncates (full name on hover). */}
      <AlertDialogContent className="grid-cols-[minmax(0,1fr)] sm:max-w-xl">
        <AlertDialogHeader>
          <AlertDialogTitle>
            {single
              ? t('pipelines.detail.tables.runOneConfirmTitle')
              : t('pipelines.detail.tables.runManyConfirmTitle', { count: all.length })}
          </AlertDialogTitle>
          <AlertDialogDescription asChild>
            <div className="space-y-3 text-sm">
              {runnable.length > 0 && (
                <p>
                  {single
                    ? t('pipelines.detail.tables.runOneConfirmBody')
                    : t('pipelines.detail.tables.runManyConfirmBody', {
                        count: runnable.length,
                      })}
                </p>
              )}
              {single && runnable.length === 1 ? (
                <>
                  <div className="rounded border bg-muted/40 p-2 font-mono text-xs break-all">
                    {runnable[0].name}
                  </div>
                  {fullLoad.length > 0 ? (
                    <p className="text-warning">
                      {t('pipelines.detail.tables.runOneConfirmFullLoad')}
                    </p>
                  ) : (
                    <p className="text-muted-foreground">
                      {t('pipelines.detail.tables.runOneConfirmIncremental')}
                    </p>
                  )}
                </>
              ) : (
                <>
                  {fullLoad.length > 0 && (
                    <TableGroup
                      tone="warning"
                      title={t('pipelines.detail.tables.groupFullLoad', {
                        count: fullLoad.length,
                      })}
                      tables={fullLoad}
                    />
                  )}
                  {incremental.length > 0 && (
                    <TableGroup
                      tone="muted"
                      title={t('pipelines.detail.tables.groupIncremental', {
                        count: incremental.length,
                      })}
                      tables={incremental}
                    />
                  )}
                </>
              )}
              {skipped.length > 0 && (
                <TableGroup
                  tone="destructive"
                  title={t('pipelines.detail.tables.groupSkipped', {
                    count: skipped.length,
                  })}
                  tables={skipped}
                />
              )}
              {tooMany && (
                <p className="text-destructive">
                  {t('pipelines.detail.tables.runSelectedTooMany', {
                    max: MAX_TABLES_PER_RUN,
                  })}
                </p>
              )}
            </div>
          </AlertDialogDescription>
        </AlertDialogHeader>
        <AlertDialogFooter>
          <AlertDialogCancel>{t('common.cancel')}</AlertDialogCancel>
          <AlertDialogAction
            disabled={runnable.length === 0 || tooMany}
            onClick={() => onConfirm(runnable)}
          >
            {single
              ? t('pipelines.detail.tables.runOneConfirmAction')
              : t('pipelines.detail.tables.runManyConfirmAction', {
                  count: runnable.length,
                })}
          </AlertDialogAction>
        </AlertDialogFooter>
      </AlertDialogContent>
    </AlertDialog>
  );
}

function TableGroup({
  tone,
  title,
  tables,
}: {
  tone: 'warning' | 'muted' | 'destructive';
  title: string;
  tables: RunnableTable[];
}) {
  return (
    <div className="space-y-1">
      <p
        className={cn(
          tone === 'warning' && 'text-warning',
          tone === 'muted' && 'text-muted-foreground',
          tone === 'destructive' && 'text-destructive',
        )}
      >
        {title}
      </p>
      <ul className="max-h-32 space-y-0.5 overflow-y-auto rounded border bg-muted/40 p-2 font-mono text-xs">
        {tables.map((tb) => (
          <li key={tb.tableId} className="truncate" title={tb.name}>
            {tb.name}
          </li>
        ))}
      </ul>
    </div>
  );
}
