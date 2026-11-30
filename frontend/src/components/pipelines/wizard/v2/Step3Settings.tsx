import { useEffect, useMemo, useRef } from 'react';
import { useTranslation } from 'react-i18next';
import { ChevronDown } from 'lucide-react';
import { Input } from '@/components/ui/input';
import { NumericInput } from '@/components/ui/numeric-input';
import { Label } from '@/components/ui/label';
import { suggestPipelineName } from '@/lib/pipelineNaming';
import type { PickedTable } from '@/components/catalog/TablePicker';
import type {
  MappingRule,
  SchemaAutomationConfig,
  SourceSelector,
  SyncMode,
} from '@/types/pipeline';
import Step4Mapping from './Step4Mapping';
import PipelineSummaryCard from './PipelineSummaryCard';
import ScheduleSection, { type ScheduleValue } from './ScheduleSection';
import { FreshnessAlertField } from './FreshnessAlertField';
import CollisionBanner from './CollisionBanner';
import CrossPipelineCollisionBanner from './CrossPipelineCollisionBanner';
import { computeSinkTable, detectCollisions, rowKey } from './collisionUtils';
import { useCheckCrossPipelineCollisions } from '@/hooks/usePipelines';
import type { Step1Mode } from './Step1Tables';
import type { PerTableSyncMap } from './Step3Sync';

interface Meta {
  name: string;
  description: string;
}

interface Props {
  meta: Meta;
  setMeta: (value: Meta) => void;
  selected: PickedTable[];
  sinkSchema: string;
  rules: MappingRule[];
  setRules: (value: MappingRule[]) => void;
  sinkOverrides: Record<string, string>;
  setSinkOverrides: (value: Record<string, string>) => void;
  schedule: ScheduleValue;
  setSchedule: (value: ScheduleValue) => void;
  /** Late-load alert threshold in minutes; null when the alert is off. */
  freshnessMinutes: number | null;
  setFreshnessMinutes: (value: number | null) => void;
  schemaCfg: SchemaAutomationConfig;
  tableMode: Step1Mode;
  /** False for file/REST sources: no source schema to watch for changes. */
  supportsSchemaAutomation: boolean;
  pipelineIdForExclude?: string;
  prefixSlug: string;
  sourceLabel: string;
  sinkLabel: string;
  selector: SourceSelector;
  sync: { sync_mode: SyncMode; watermark_column: string | null };
  perTableSync: PerTableSyncMap;
  readerBudget: number;
  setReaderBudget: (value: number) => void;
  maxReaderBudget: number;
}

export default function Step3Settings({
  meta,
  setMeta,
  selected,
  sinkSchema,
  rules,
  setRules,
  sinkOverrides,
  setSinkOverrides,
  schedule,
  setSchedule,
  freshnessMinutes,
  setFreshnessMinutes,
  schemaCfg,
  tableMode,
  supportsSchemaAutomation,
  pipelineIdForExclude,
  prefixSlug,
  sourceLabel,
  sinkLabel,
  selector,
  sync,
  perTableSync,
  readerBudget,
  setReaderBudget,
  maxReaderBudget,
}: Props) {
  const { t } = useTranslation();
  const collisions = useMemo(
    () =>
      tableMode === 'explicit'
        ? detectCollisions(selected, rules, sinkOverrides, prefixSlug)
        : [],
    [tableMode, selected, rules, sinkOverrides, prefixSlug],
  );
  const collidingKeys = useMemo(() => {
    const keys = new Set<string>();
    collisions.forEach((group) => group.rows.forEach((row) => keys.add(rowKey(row))));
    return keys;
  }, [collisions]);
  const sinkNames = useMemo(
    () =>
      tableMode === 'explicit'
        ? selected.map((row) => computeSinkTable(row, rules, sinkOverrides, prefixSlug))
        : [],
    [tableMode, selected, rules, sinkOverrides, prefixSlug],
  );
  // New pipelines are offered a name in the house convention; an existing one
  // keeps its name (SS and Lake pair pipelines by name, alerts quote it).
  const suggestedName = useMemo(
    () =>
      pipelineIdForExclude || !sourceLabel
        ? ''
        : suggestPipelineName({
            sourceName: sourceLabel,
            scheduleType: schedule.schedule_type,
            cronExpression: schedule.cron_expression,
            syncMode: sync.sync_mode,
          }),
    [pipelineIdForExclude, sourceLabel, schedule, sync.sync_mode],
  );
  const showSuggestion =
    !!suggestedName && !meta.name.trim().toUpperCase().startsWith(suggestedName);
  // Prefill an empty name once with the suggestion. As a placeholder it looked
  // filled in while "Triển khai" stayed disabled with "Nhập tên pipeline".
  const prefilledRef = useRef(false);
  useEffect(() => {
    if (prefilledRef.current || pipelineIdForExclude || !suggestedName) return;
    prefilledRef.current = true;
    if (!meta.name.trim()) setMeta({ ...meta, name: suggestedName });
  }, [suggestedName, pipelineIdForExclude, meta, setMeta]);
  const crossQ = useCheckCrossPipelineCollisions(
    sinkSchema,
    sinkNames,
    pipelineIdForExclude,
    tableMode === 'explicit' && selected.length > 0,
  );

  return (
    <div className="space-y-5">
      <div className="pb-1">
        <h2 className="text-lg font-semibold">
          {t('pipelines.wizardV2.settings.title', 'Thiết lập pipeline')}
        </h2>
        <p className="mt-0.5 text-sm text-muted-foreground">
          {t(
            'pipelines.wizardV2.settings.subtitle',
            'Đặt tên, lịch chạy và kiểm tra cấu hình trước khi tạo.',
          )}
        </p>
      </div>

      <Section title={t('pipelines.wizardV2.step5.secMeta', 'Thông tin pipeline')}>
        <div className="grid max-w-xl gap-3">
          <div className="space-y-1.5">
            <Label htmlFor="wizard-pipeline-name" className="text-sm">
              {t('pipelines.wizardV2.step5.fldName', 'Tên pipeline')}{' '}
              <span className="text-destructive">*</span>
            </Label>
            <Input
              id="wizard-pipeline-name"
              value={meta.name}
              placeholder={suggestedName || t('pipelines.wizardV2.step5.fldNamePlaceholder')}
              onChange={(event) => setMeta({ ...meta, name: event.target.value })}
            />
            {showSuggestion && (
              <p className="text-xs text-muted-foreground">
                {t(
                  'pipelines.wizardV2.step5.nameRule',
                  'Quy tắc: NGUỒN_TẦNSUẤT_KIỂU[_CHỦĐỀ] — gợi ý',
                )}{' '}
                <button
                  type="button"
                  className="font-mono font-medium text-primary underline-offset-2 hover:underline"
                  onClick={() => setMeta({ ...meta, name: suggestedName })}
                >
                  {suggestedName}
                </button>
                {t(
                  'pipelines.wizardV2.step5.nameRuleTopic',
                  ' (bấm để dùng, thêm _CHỦĐỀ nếu cùng nguồn có nhiều pipeline).',
                )}
              </p>
            )}
          </div>
          <div className="space-y-1.5">
            <Label className="text-sm">
              {t('pipelines.wizardV2.step5.fldDescription', 'Mô tả')}
            </Label>
            <Input
              value={meta.description}
              onChange={(event) => setMeta({ ...meta, description: event.target.value })}
            />
          </div>
        </div>
      </Section>

      <Section title={t('pipelines.wizardV2.step5.secSchedule', 'Lịch chạy')}>
        <ScheduleSection value={schedule} onChange={setSchedule} excludePipelineId={pipelineIdForExclude} />
        {/* The late-load alert belongs with the cadence it is measured
            against, not on a separate operations page where it stayed unset. */}
        <div className="border-t pt-3">
          <FreshnessAlertField
            value={freshnessMinutes}
            onChange={setFreshnessMinutes}
            schedule={schedule}
          />
        </div>
      </Section>

      <Section title={t('pipelines.wizardV2.settings.sourcePerformance', 'Hiệu năng nguồn')}>
        <div className="grid max-w-xl gap-2">
          <Label htmlFor="pipeline-reader-budget" className="text-sm">
            {t(
              'pipelines.wizardV2.settings.readerBudget',
              'Trần reader cho một bảng',
            )}
          </Label>
          <NumericInput
            id="pipeline-reader-budget"
            integer
            min={1}
            max={maxReaderBudget}
            emptyValue={1}
            value={readerBudget}
            onValueChange={(parsed) => {
              if (parsed === null) return;
              setReaderBudget(Math.max(1, Math.min(maxReaderBudget, parsed)));
            }}
            className="max-w-40"
          />
          <p className="text-xs text-muted-foreground">
            {t(
              'pipelines.wizardV2.settings.readerBudgetHint',
              'Mặc định theo hệ thống, nguồn này cho tối đa {{max}} reader an toàn. Bảng để trống cấu hình nâng cao sẽ được analyzer chọn key và số reader phù hợp; Oracle được chừa một session để lập khoảng.',
              { max: maxReaderBudget },
            )}
          </p>
        </div>
      </Section>

      {tableMode === 'explicit' && selected.length > 0 && (
        <Section title={t('pipelines.wizardV2.settings.destinationNames', 'Tên bảng đích')}>
          <CollisionBanner
            selected={selected}
            rules={rules}
            sinkOverrides={sinkOverrides}
            setSinkOverrides={setSinkOverrides}
            sinkSchema={sinkSchema}
            collisions={collisions}
            prefixSlug={prefixSlug}
          />
          <CrossPipelineCollisionBanner
            collisions={crossQ.data?.collisions ?? []}
            isLoading={crossQ.isLoading}
          />
          {/* A source set's target is named in its own dialog. */}
          {selected.some((row) => !row.sourceSet) && (
          <details className="group rounded-md border bg-card">
            <summary className="flex cursor-pointer list-none items-center justify-between gap-3 px-3 py-2.5 text-sm font-medium hover:bg-accent/30">
              <span>
                {t(
                  'pipelines.wizardV2.settings.advancedNaming',
                  'Tùy chỉnh tên đích (nâng cao)',
                )}
              </span>
              <ChevronDown className="h-4 w-4 text-muted-foreground transition-transform group-open:rotate-180" />
            </summary>
            <div className="border-t p-3">
              <Step4Mapping
                selected={selected}
                sinkSchema={sinkSchema}
                rules={rules}
                setRules={setRules}
                sinkOverrides={sinkOverrides}
                setSinkOverrides={setSinkOverrides}
                collidingKeys={collidingKeys}
                prefixSlug={prefixSlug}
              />
            </div>
          </details>
          )}
        </Section>
      )}

      <Section
        title={t(
          'pipelines.wizardV2.settings.confirmation',
          'Kiểm tra trước khi tạo',
        )}
      >
        <p className="text-xs text-muted-foreground">
          {t(
            'pipelines.wizardV2.settings.confirmationHint',
            'Đây là cấu hình sẽ được lưu. Bạn có thể chỉnh trực tiếp các mục phía trên trước khi tạo pipeline.',
          )}
        </p>
        <PipelineSummaryCard
          sourceLabel={sourceLabel}
          sinkLabel={sinkLabel}
          tableMode={tableMode}
          selected={selected}
          selector={selector}
          schema={schemaCfg}
          showSchemaPolicy={supportsSchemaAutomation}
          sync={sync}
          perTableSync={perTableSync}
          rules={rules}
          sinkOverrides={sinkOverrides}
          prefixSlug={prefixSlug}
          schedule={schedule}
        />
      </Section>
    </div>
  );
}

function Section({ title, children }: { title: string; children: React.ReactNode }) {
  return (
    <section className="overflow-hidden rounded-xl border border-border/70 bg-card shadow-sm">
      <div className="bg-muted/40 px-4 py-3 sm:px-5">
        <h3 className="text-sm font-semibold text-foreground">{title}</h3>
      </div>
      <div className="space-y-3 p-4 sm:p-5">{children}</div>
    </section>
  );
}
