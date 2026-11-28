import { useTranslation } from 'react-i18next';
import {
  ArrowRight,
  Clock,
  Database,
  Filter,
  RefreshCw,
  Table2,
  Wand2,
} from 'lucide-react';
import type { PickedTable } from '@/components/catalog/TablePicker';
import type {
  MappingRule,
  SchemaAutomationConfig,
  SourceSelector,
  SyncMode,
} from '@/types/pipeline';
import { describeScheduleValue, type ScheduleValue } from './ScheduleSection';
import type { Step1Mode } from './Step1Tables';
import type { PerTableSyncMap } from './Step3Sync';
import { computeSinkTable, rowKey } from './collisionUtils';
import { describeScheduledValue } from './WatermarkInitialInput';
import { cn } from '@/lib/utils';

// [D-038 Step 5 sub-section] Read-only recap of every decision the user made
// in steps 0-4. Shown directly in the final step (not collapsible — wizard
// content area already scrolls, and burying info behind clicks hurts review
// quality). Source/sink names are resolved by the parent (we receive labels,
// not raw IDs, to keep this component pure).

interface Props {
  sourceLabel: string;
  sinkLabel: string;
  tableMode: Step1Mode;
  selected: PickedTable[];
  selector: SourceSelector;
  schema: SchemaAutomationConfig;
  /** File/REST sources have no source schema to watch — hide the policy rows. */
  showSchemaPolicy?: boolean;
  sync: { sync_mode: SyncMode; watermark_column: string | null };
  perTableSync: PerTableSyncMap;
  rules: MappingRule[];
  sinkOverrides: Record<string, string>;
  prefixSlug: string;
  schedule: ScheduleValue;
}

export default function PipelineSummaryCard({
  sourceLabel,
  sinkLabel,
  tableMode,
  selected,
  selector,
  schema,
  showSchemaPolicy = true,
  sync,
  perTableSync,
  rules,
  sinkOverrides,
  prefixSlug,
  schedule,
}: Props) {
  const { t } = useTranslation();

  const tablesText =
    tableMode === 'explicit'
      ? t('pipelines.wizardV2.step5.summary.tablesExplicit', { n: selected.length })
      : t('pipelines.wizardV2.step5.summary.tablesPattern', {
          schema: selector.schema_name ?? '?',
          pattern: selector.pattern ?? '?',
        });

  const scheduleText =
    schedule.schedule_type === 'manual'
      ? t(`pipelines.scheduleType.manual`)
      : describeScheduleValue(schedule, t);

  // `auto_add_tables` toggle is hidden in explicit mode (Step 2) — treat it
  // as off in the summary regardless of any stale value left from a prior
  // pattern-mode visit, so the recap matches what the user sees.
  const effectiveAutoAdd = tableMode === 'pattern' && schema.auto_add_tables;
  const modeCounts = selected.reduce(
    (counts, table) => {
      const mode = perTableSync[rowKey(table)]?.sync_mode ?? sync.sync_mode;
      if (mode === 'incremental') counts.incremental += 1;
      else counts.full += 1;
      return counts;
    },
    { full: 0, incremental: 0 },
  );
  const syncText = tableMode === 'explicit'
    ? [
        modeCounts.full > 0
          ? t('pipelines.wizardV2.step5.summary.fullCount', '{{count}} nạp lại toàn bộ', {
              count: modeCounts.full,
            })
          : '',
        modeCounts.incremental > 0
          ? t('pipelines.wizardV2.step5.summary.incrementalCount', '{{count}} chỉ lấy dữ liệu mới', {
              count: modeCounts.incremental,
            })
          : '',
      ].filter(Boolean).join(' · ')
    : t(`pipelines.syncMode.${sync.sync_mode}`);
  const newColumnPolicy = schema.auto_update_schema
    ? t('pipelines.wizardV2.step5.summary.schemaAddColumns', 'Tự thêm cột mới')
    : t('pipelines.wizardV2.step5.summary.schemaPauseNewColumns', 'Tạm dừng khi có cột mới');

  return (
    <div className="rounded-md border bg-card divide-y text-sm">
      <Row
        icon={<Database className="h-3.5 w-3.5" />}
        label={t('pipelines.wizardV2.step5.summary.source')}
        value={sourceLabel || '—'}
      />
      <Row
        icon={<Database className="h-3.5 w-3.5" />}
        label={t('pipelines.wizardV2.step5.summary.sink')}
        value={sinkLabel || '—'}
      />
      <Row
        icon={<Table2 className="h-3.5 w-3.5" />}
        label={t('pipelines.wizardV2.step5.summary.tables')}
        value={tablesText}
      />
      <Row
        icon={<RefreshCw className="h-3.5 w-3.5" />}
        label={t('pipelines.wizardV2.step5.summary.syncMode')}
        value={syncText}
      />
      {tableMode === 'explicit' && selected.length > 0 && (
        <div className="px-3 py-2.5">
          <div className="mb-2 text-xs font-medium text-muted-foreground">
            {t(
              'pipelines.wizardV2.step5.summary.tableConfiguration',
              'Cấu hình thực tế từng bảng',
            )}
          </div>
          <div className="max-h-72 divide-y overflow-y-auto rounded-md border bg-background">
            {selected.map((table) => {
              const key = rowKey(table);
              const per = perTableSync[key];
              const mode = per?.sync_mode ?? sync.sync_mode;
              const sinkTable = computeSinkTable(
                table,
                rules,
                sinkOverrides,
                prefixSlug,
              );
              return (
                <div
                  key={key}
                  className="grid gap-2.5 px-3 py-3 md:grid-cols-[minmax(0,1fr)_auto] md:items-start md:gap-4"
                >
                  <div className="min-w-0">
                    <div className="grid min-w-0 grid-cols-[minmax(0,auto)_16px_minmax(0,1fr)] items-center gap-1.5 font-mono text-xs font-medium">
                      <span className="truncate" title={`${table.schema ? `${table.schema}.` : ''}${table.table}`}>
                        {table.schema ? `${table.schema}.` : ''}{table.table}
                      </span>
                      <ArrowRight className="h-3.5 w-3.5 text-muted-foreground" />
                      <span className="truncate" title={sinkTable}>{sinkTable}</span>
                    </div>
                    <div className="mt-1 break-words text-[11px] leading-relaxed text-muted-foreground">
                      {describeTableLoad(mode, per, t)}
                    </div>
                    <p className="mt-1 text-[11px] text-muted-foreground">
                      {per?.partition_column && !per.partition_values && per.reader_parallelism !== 1
                        ? t('pipelines.wizardV2.step3.readLegacyRange', { key: per.partition_column })
                        : t('pipelines.wizardV2.step3.readChoiceSummary', { choice: t(`pipelines.wizardV2.step3.readChoice.${per?.reader_parallelism === 1 ? 'single' : per?.partition_values === 'auto:segments' ? 'native' : 'auto'}`) })}
                      {per?.partition_values && per.partition_values !== 'auto:segments' &&
                        <span> · {t('pipelines.wizardV2.step3.readDomainPreserved')}</span>}
                    </p>
                    {per?.where_filter && (
                      <div
                        data-testid="table-source-condition"
                        className="mt-2 flex max-w-full flex-wrap items-start gap-1.5 rounded-md border border-primary/20 bg-primary/5 px-2 py-1.5 text-[11px]"
                      >
                        <Filter className="mt-0.5 h-3 w-3 shrink-0 text-primary" />
                        <span className="shrink-0 text-muted-foreground">
                          {t('pipelines.wizardV2.step5.summary.sourceCondition', 'Điều kiện nguồn')}:
                        </span>
                        <code className="min-w-0 basis-full break-all text-primary sm:basis-auto">{per.where_filter}</code>
                      </div>
                    )}
                  </div>
                  <span
                    data-testid="table-sync-mode-badge"
                    className={cn(
                      'inline-flex h-6 w-fit shrink-0 self-start items-center gap-1 whitespace-nowrap rounded-full border px-2.5 text-[10px] font-medium leading-none',
                      mode === 'incremental'
                        ? 'border-primary/20 bg-primary/10 text-primary'
                        : 'border-border bg-muted/70 text-muted-foreground',
                    )}
                  >
                    <RefreshCw className="h-3 w-3" />
                    {t(`pipelines.syncMode.${mode}`)}
                  </span>
                </div>
              );
            })}
          </div>
        </div>
      )}
      {showSchemaPolicy && (
        <>
          <Row
            icon={<Wand2 className="h-3.5 w-3.5" />}
            label={t('pipelines.wizardV2.step5.summary.schemaNewColumns', 'Cột mới')}
            value={newColumnPolicy}
          />
          <Row
            icon={<Wand2 className="h-3.5 w-3.5" />}
            label={t('pipelines.wizardV2.step5.summary.schemaBreaking', 'Thay đổi không tương thích')}
            value={t('pipelines.wizardV2.step5.summary.schemaBreakingPause', 'Tạm dừng và thông báo')}
          />
        </>
      )}
      {effectiveAutoAdd && (
        <Row
          icon={<Wand2 className="h-3.5 w-3.5" />}
          label={t('pipelines.wizardV2.step5.summary.newTables', 'Bảng mới')}
          value={t('pipelines.wizardV2.step5.summary.newTablesAuto', 'Tự thêm nếu khớp pattern')}
        />
      )}
      <Row
        icon={<Wand2 className="h-3.5 w-3.5" />}
        label={t('pipelines.wizardV2.step5.summary.mappingRules')}
        value={String(rules.length)}
      />
      <Row
        icon={<Clock className="h-3.5 w-3.5" />}
        label={t('pipelines.wizardV2.step5.summary.schedule')}
        value={scheduleText}
      />
    </div>
  );
}

type TranslationFn = ReturnType<typeof useTranslation>['t'];

function describeTableLoad(
  mode: SyncMode,
  per: PerTableSyncMap[string] | undefined,
  t: TranslationFn,
): string {
  if (mode === 'full_load') {
    return t(
      'pipelines.wizardV2.step5.summary.fullTableScope',
      'Mỗi lần chạy nạp lại toàn bộ phạm vi đã chọn.',
    );
  }
  const column = per?.watermark_column || '—';
  const initial = per?.watermark_initial?.trim() || '';
  if (!initial) {
    return t(
      'pipelines.wizardV2.step5.summary.incrementalAllThenNew',
      '{{column}}: lần đầu toàn bộ, sau đó chỉ > mốc đã lưu.',
      { column },
    );
  }
  if (initial.includes('{{') || initial.includes('{%')) {
    return describeScheduledValue(column, initial, t);
  }
  return t(
    'pipelines.wizardV2.step5.summary.incrementalFromValue',
    '{{column}} ≥ {{value}} ở lần đầu, sau đó chỉ > mốc đã lưu.',
    { column, value: initial },
  );
}

function Row({
  icon,
  label,
  value,
}: {
  icon: React.ReactNode;
  label: string;
  value: string;
}) {
  return (
    <div className="grid min-w-0 grid-cols-[14px_minmax(0,1fr)] items-start gap-x-3 gap-y-1 px-3 py-2 sm:grid-cols-[14px_128px_minmax(0,1fr)]">
      <span className="text-muted-foreground">{icon}</span>
      <span className="text-xs text-muted-foreground">
        {label}:
      </span>
      <span className="col-start-2 min-w-0 break-words text-xs font-mono sm:col-start-3">{value}</span>
    </div>
  );
}
