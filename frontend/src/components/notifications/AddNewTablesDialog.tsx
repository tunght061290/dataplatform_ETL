// [2026-05-28 Layer 4 follow-up] Inline dialog opened from NotificationBell
// when user clicks a notification with event_metadata.kind="new_tables_detected".
//
// Decision (2026-05-28): "Không tự động thêm ngầm" — operator MUST review +
// confirm. This dialog is the confirm surface. It deliberately does NOT cover
// per-column mapping / watermark editing — that's wizard territory; if user
// needs per-column control they click "Mở wizard" and edit there instead.
//
// Three pipeline categories surfaced:
//   - pattern / schema_all → no action needed; pattern auto-resolves on next
//     trigger via pipeline_run_service._expand_selector (D-033).
//   - batch explicit + CDC → operator picks ONE, dialog PATCHes pipeline with
//     tables = existing + new (defaults inherited from pipeline).
import { useMemo, useState } from 'react';
import { useNavigate } from 'react-router-dom';
import { useTranslation } from 'react-i18next';
import { CheckCircle2, Info, Loader2, Plus } from 'lucide-react';
import { toast } from 'sonner';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Button } from '@/components/ui/button';
import { Checkbox } from '@/components/ui/checkbox';
import { Badge } from '@/components/ui/badge';
import { Label } from '@/components/ui/label';
import { ScrollArea } from '@/components/ui/scroll-area';
import { useAddNewTablesStore } from '@/stores/addNewTablesStore';
import { extractApiError } from '@/lib/apiError';
import { usePipelines, useUpdatePipeline } from '@/hooks/usePipelines';
import { useCatalogTables } from '@/hooks/useCatalog';
import type {
  Pipeline,
  PipelineTableInput,
  PipelineUpdatePayload,
} from '@/types/pipeline';

interface PipelineGroup {
  selectable: Pipeline[];   // batch-explicit + cdc
  autoPattern: Pipeline[];  // pattern / schema_all — info-only
}

function classifyPipelines(items: Pipeline[]): PipelineGroup {
  const selectable: Pipeline[] = [];
  const autoPattern: Pipeline[] = [];
  for (const p of items) {
    const mode = p.source_selector?.mode ?? 'explicit';
    if (mode === 'pattern' || mode === 'schema_all') {
      autoPattern.push(p);
    } else {
      selectable.push(p);
    }
  }
  return { selectable, autoPattern };
}

export function AddNewTablesDialog() {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const open = useAddNewTablesStore((s) => s.open);
  const payload = useAddNewTablesStore((s) => s.payload);
  const close = useAddNewTablesStore((s) => s.close);

  // Pre-check all rows by default. Operator can un-check tables they don't want.
  const [pickedKeys, setPickedKeys] = useState<Set<string>>(new Set());
  const [pipelineId, setPipelineId] = useState<string | null>(null);
  // Reset selection when payload changes (re-open with a different notif).
  const payloadKey = payload
    ? `${payload.connectionId}:${payload.newTables.map((n) => `${n.schema}.${n.table}`).join(',')}`
    : '';
  const [lastPayloadKey, setLastPayloadKey] = useState('');
  if (payloadKey !== lastPayloadKey) {
    setLastPayloadKey(payloadKey);
    setPickedKeys(new Set((payload?.newTables ?? []).map((n) => `${n.schema}.${n.table}`)));
    setPipelineId(null);
  }

  // Mounted app-wide: only fetch while the dialog is actually open for a
  // connection (it used to call /pipelines?page_size=100 on every page, for
  // every role — a 403 for viewers).
  const pipesQ = usePipelines(
    { source_connection_id: payload?.connectionId, page_size: 100 },
    { enabled: open && !!payload?.connectionId },
  );
  const groups = useMemo<PipelineGroup>(
    () => classifyPipelines(pipesQ.data?.items ?? []),
    [pipesQ.data],
  );

  // Catalog cache for the connection — used to derive PK for CDC targets and to
  // know the column list when building default mapping.
  const catalogQ = useCatalogTables(payload?.connectionId, { page_size: 500 });

  const updatePipeline = useUpdatePipeline();

  const handleClose = () => {
    if (updatePipeline.isPending) return;
    close();
  };

  // "Tạo pipeline mới" escape hatch — when user doesn't want to merge into
  // any existing pipeline, jump to wizard. We don't pre-fill tables (would
  // need wizard-side plumbing); user re-picks them from catalog inside Step 1.
  // Connection context is preserved in user's head — notification just said
  // which connection found the tables, so they know what to pick.
  const handleCreateNew = () => {
    if (updatePipeline.isPending) return;
    close();
    navigate('/pipelines?new=1');
  };

  const togglePick = (key: string) => {
    setPickedKeys((prev) => {
      const next = new Set(prev);
      if (next.has(key)) next.delete(key);
      else next.add(key);
      return next;
    });
  };

  const submit = async () => {
    if (!payload || !pipelineId) return;
    const pipeline = groups.selectable.find((p) => p.id === pipelineId);
    if (!pipeline) return;

    // Build PipelineTableInput[] for each picked new table.
    const pickedTables = payload.newTables.filter((n) =>
      pickedKeys.has(`${n.schema}.${n.table}`),
    );
    if (pickedTables.length === 0) {
      toast.error(t('addNewTables.errorNoTables', 'Chọn ít nhất một bảng để thêm'));
      return;
    }

    // CDC needs PK info → look up catalog cache. If a table has no PK info
    // and pipeline is CDC, block submit (operator must crawl + retry, or
    // open wizard to set PK manually).
    const catalogIdx = new Map<string, { name: string; is_primary_key?: boolean }[]>();
    for (const row of catalogQ.data?.items ?? []) {
      catalogIdx.set(`${row.schema_name}.${row.table_name}`, row.columns);
    }

    const isCdc = pipeline.pipeline_type === 'cdc';
    if (isCdc) {
      // A view has no redo for LogMiner to read — batch pipelines only.
      const views = pickedTables
        .filter((tbl) => tbl.object_type === 'VIEW')
        .map((tbl) => `${tbl.schema}.${tbl.table}`);
      if (views.length > 0) {
        toast.error(
          t(
            'addNewTables.errorCdcView',
            'CDC không bắt được thay đổi trên view: {{names}}. Bỏ chọn các view này, hoặc thêm chúng vào một pipeline batch.',
            { names: views.join(', ') },
          ),
        );
        return;
      }
      const noPk: string[] = [];
      for (const tbl of pickedTables) {
        const cols = catalogIdx.get(`${tbl.schema}.${tbl.table}`) ?? [];
        const hasPk =
          cols.some((c) => c.is_primary_key) ||
          cols.some((c) => c.name.toLowerCase() === 'id');
        if (!hasPk) noPk.push(`${tbl.schema}.${tbl.table}`);
      }
      if (noPk.length > 0) {
        toast.error(
          t(
            'addNewTables.errorCdcMissingPk',
            'Các bảng sau chưa có Primary Key trong catalog: {{names}}. Vui lòng mở wizard CDC để chỉ định.',
            { names: noPk.join(', ') },
          ),
        );
        return;
      }
    }

    // Append new entries to the existing tables[] of the pipeline. Defaults:
    //   - source_schema: from notification
    //   - source_table: from notification
    //   - sink_table: `${source_table}` (sink_schema-level prefix handled by
    //     pipeline.sink_schema; user can rename later in wizard)
    //   - sync_mode: inherit pipeline.sync_mode (or full_load default)
    //   - delete_handling: inherit ('none' for batch, 'soft' for CDC pipelines)
    //   - field_mappings: [] (BatchDriftService captures schema on first run)
    //   - watermark_column: null (incremental users edit in wizard)
    const newInputs: PipelineTableInput[] = pickedTables.map((tbl) => ({
      source_schema: tbl.schema,
      source_table: tbl.table,
      sink_table: tbl.table,
      sync_mode: null,         // null = inherit pipeline.sync_mode
      delete_handling: isCdc ? 'soft' : 'none',
      field_mappings: [],
      watermark_column: null,
    }));

    // The PUT replaces tables[] — resend EXISTING tables with every setting.
    // Dropping the start value turned a "= period of the run" table into
    // "read everything once, then append" on its next run.
    const existing: PipelineTableInput[] = pipeline.tables.map((tbl) => ({
      source_schema: tbl.source_schema,
      source_table: tbl.source_table,
      sink_table: tbl.sink_table,
      field_mappings: tbl.field_mappings,
      where_filter: tbl.where_filter,
      watermark_column: tbl.watermark_column,
      watermark_initial: tbl.watermark_initial ?? null,
      watermark_value_kind: tbl.watermark_value_kind ?? null,
      sync_mode: tbl.sync_mode,
      delete_handling: tbl.delete_handling,
      partition_column: tbl.partition_column,
      reader_parallelism: tbl.reader_parallelism,
      partition_splits: tbl.partition_splits,
      partition_lower_bound: tbl.partition_lower_bound,
      partition_upper_bound: tbl.partition_upper_bound,
      partition_values: tbl.partition_values,
    }));

    const payloadUpdate: PipelineUpdatePayload = {
      tables: [...existing, ...newInputs],
    };

    try {
      await updatePipeline.mutateAsync({ id: pipelineId, payload: payloadUpdate });
      toast.success(
        t(
          'addNewTables.success',
          'Đã thêm {{count}} bảng vào pipeline "{{name}}"',
          { count: pickedTables.length, name: pipeline.name },
        ),
      );
      close();
    } catch (err: unknown) {
      toast.error(
        t('addNewTables.errorPatch', 'Thêm thất bại: {{msg}}', {
          msg: extractApiError(err, 'unknown'),
        }),
      );
    }
  };

  if (!payload) return null;

  const tableKeys = payload.newTables.map((n) => `${n.schema}.${n.table}`);
  const allPicked = pickedKeys.size === tableKeys.length;
  const submitDisabled =
    !pipelineId || pickedKeys.size === 0 || updatePipeline.isPending;

  return (
    <Dialog open={open} onOpenChange={(v) => (!v ? handleClose() : null)}>
      <DialogContent className="max-w-2xl">
        <DialogHeader>
          <DialogTitle>
            {t('addNewTables.title', 'Thêm bảng mới vào pipeline')}
          </DialogTitle>
          <DialogDescription>
            {t(
              'addNewTables.description',
              'Connection "{{name}}" vừa phát hiện {{count}} bảng mới ở nguồn. Chọn 1 trong 3: thêm vào pipeline có sẵn, tạo pipeline mới, hoặc để sau.',
              { name: payload.connectionName, count: payload.newTables.length },
            )}
          </DialogDescription>
        </DialogHeader>

        {/* Section 1 — Tables (multi-select) */}
        <div className="space-y-2">
          <div className="flex items-center justify-between">
            <Label className="text-sm font-medium">
              {t('addNewTables.sectionTables', 'Bảng mới')}
            </Label>
            <button
              type="button"
              className="text-xs text-primary hover:underline"
              onClick={() => {
                if (allPicked) setPickedKeys(new Set());
                else setPickedKeys(new Set(tableKeys));
              }}
            >
              {allPicked
                ? t('common.deselectAll', 'Bỏ chọn tất cả')
                : t('common.selectAll', 'Chọn tất cả')}
            </button>
          </div>
          <ScrollArea className="max-h-40 rounded-md border">
            <div className="divide-y">
              {payload.newTables.map((n) => {
                const k = `${n.schema}.${n.table}`;
                return (
                  <label
                    key={k}
                    className="flex cursor-pointer items-center gap-2 px-3 py-2 hover:bg-muted/50"
                  >
                    <Checkbox
                      checked={pickedKeys.has(k)}
                      onCheckedChange={() => togglePick(k)}
                    />
                    <span className="text-sm">
                      <span className="text-muted-foreground">{n.schema}.</span>
                      <span className="font-mono">{n.table}</span>
                    </span>
                  </label>
                );
              })}
            </div>
          </ScrollArea>
        </div>

        {/* Section 2 — Pipelines */}
        <div className="space-y-2">
          <Label className="text-sm font-medium">
            {t('addNewTables.sectionPipeline', 'Thêm vào pipeline')}
          </Label>

          {/* Auto-pattern info — pattern/schema_all picks up new tables on its
              own at next trigger; explicitly tell the operator no action needed. */}
          {groups.autoPattern.length > 0 && (
            <div className="rounded-md border border-blue-200 bg-blue-50 p-3 text-xs text-blue-900 dark:border-blue-900 dark:bg-blue-950/40 dark:text-blue-200">
              <div className="mb-1 flex items-center gap-1 font-medium">
                <Info className="h-3.5 w-3.5" />
                {t(
                  'addNewTables.autoPatternTitle',
                  '{{count}} pipeline pattern-mode tự pick up không cần thao tác:',
                  { count: groups.autoPattern.length },
                )}
              </div>
              <ul className="ml-5 list-disc space-y-0.5">
                {groups.autoPattern.map((p) => (
                  <li key={p.id}>
                    {p.name}{' '}
                    <Badge variant="outline" className="text-[10px]">
                      {p.source_selector.mode}
                    </Badge>
                  </li>
                ))}
              </ul>
            </div>
          )}

          {pipesQ.isLoading && (
            <div className="rounded-md border px-3 py-4 text-center text-xs text-muted-foreground">
              <Loader2 className="mr-1 inline h-3 w-3 animate-spin" />
              {t('common.loading', 'Đang tải…')}
            </div>
          )}

          {!pipesQ.isLoading && groups.selectable.length === 0 && (
            <div className="space-y-2 rounded-md border px-3 py-4 text-center text-xs text-muted-foreground">
              <p>
                {t(
                  'addNewTables.emptySelectable',
                  'Không có pipeline explicit/CDC nào dùng connection này.',
                )}
              </p>
              <Button
                type="button"
                size="sm"
                onClick={handleCreateNew}
                disabled={updatePipeline.isPending}
              >
                <Plus className="mr-1 h-4 w-4" />
                {t('addNewTables.createNew', 'Tạo pipeline mới')}
              </Button>
            </div>
          )}

          {groups.selectable.length > 0 && (
            <ScrollArea className="max-h-48 rounded-md border">
              <div className="divide-y">
                {groups.selectable.map((p) => {
                  const checked = pipelineId === p.id;
                  return (
                    <label
                      key={p.id}
                      className={
                        'flex cursor-pointer items-start gap-2 px-3 py-2 hover:bg-muted/50 ' +
                        (checked ? 'bg-muted/40' : '')
                      }
                    >
                      <input
                        type="radio"
                        className="mt-1"
                        name="add-new-tables-pipeline"
                        checked={checked}
                        onChange={() => setPipelineId(p.id)}
                      />
                      <div className="min-w-0 flex-1">
                        <div className="flex items-center gap-2">
                          <span className="truncate text-sm font-medium">{p.name}</span>
                          <Badge variant="secondary" className="text-[10px]">
                            {p.pipeline_type}
                          </Badge>
                          <Badge variant="outline" className="text-[10px]">
                            {t('addNewTables.tableCount', '{{count}} bảng', { count: p.tables.length })}
                          </Badge>
                        </div>
                        <p className="truncate text-[11px] text-muted-foreground">
                          {p.sink_database}.{p.sink_schema} · {p.sync_mode}
                        </p>
                      </div>
                    </label>
                  );
                })}
              </div>
            </ScrollArea>
          )}
        </div>

        <DialogFooter className="gap-2 sm:gap-2">
          <Button
            variant="ghost"
            onClick={handleClose}
            disabled={updatePipeline.isPending}
          >
            {t('addNewTables.later', 'Để sau')}
          </Button>
          <div className="flex-1" />
          <Button
            type="button"
            variant="outline"
            onClick={handleCreateNew}
            disabled={updatePipeline.isPending}
          >
            <Plus className="mr-1 h-4 w-4" />
            {t('addNewTables.createNew', 'Tạo pipeline mới')}
          </Button>
          <Button onClick={submit} disabled={submitDisabled}>
            {updatePipeline.isPending ? (
              <Loader2 className="mr-1 h-4 w-4 animate-spin" />
            ) : (
              <CheckCircle2 className="mr-1 h-4 w-4" />
            )}
            {t('addNewTables.submit', 'Thêm {{count}} bảng', { count: pickedKeys.size })}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
