import { useTranslation } from 'react-i18next';
import { Wand2, AlertCircle } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import type { PickedTable } from '@/components/catalog/TablePicker';
import type { MappingRule } from '@/types/pipeline';
import { applyMappingRulesClient } from './mappingClient';
import {
  computeSinkTable,
  rowKey,
  validateSinkTable,
  SINK_TABLE_MAX_LENGTH,
} from './collisionUtils';
import { buildDefaultSinkTable } from '@/lib/naming';
import { useAppConfig } from '@/hooks/useAppConfig';
import { cn } from '@/lib/utils';

// Table-name mapping: one editable target name per table, whatever the count.
//
// Above ten tables this used to switch to a global rule editor with no way to
// name one table (05/11/2026: two of seventeen VNP targets were another team's
// views and could not be renamed alone). Its preview also showed the bare
// source name while the table was saved as `{slug}_{schema}_{table}`, and any
// rule dropped that prefix from every table. No pipeline on SS or SR used a
// rule. Saved rules still name the tables they cover (`computeSinkTable`).
//
// State surface (lifted to PipelineWizardV2): mapping_rules.rules[] + a
// sinkOverrides map (schema.table → custom sink_table).

const SPLIT_WARNING_THRESHOLD = 50;

interface Props {
  selected: PickedTable[];
  sinkSchema: string;
  rules: MappingRule[];
  // Kept for the callers; rules are no longer edited here.
  setRules?: (r: MappingRule[]) => void;
  sinkOverrides: Record<string, string>;
  setSinkOverrides: (m: Record<string, string>) => void;
  // [D-053 Layer 2] Set of row keys (rowKey()) hiện đang collision — highlight
  // viền đỏ input để user định vị nhanh. Optional cho backward compat.
  collidingKeys?: Set<string>;
  // [2026-05-22] Slug from the sink connection (fallback to source) used
  // when Auto-Map All has no rules — produces `{slug}_{schema}_{table}`.
  prefixSlug: string;
}

export default function Step4Mapping({
  selected,
  sinkSchema,
  rules,
  sinkOverrides,
  setSinkOverrides,
  collidingKeys,
  prefixSlug,
}: Props) {
  const { t } = useTranslation();

  return (
    <div className="space-y-4">
      <div>
        <h3 className="text-base font-semibold">
          {t('pipelines.wizardV2.step4.title')}
        </h3>
        <p className="text-sm text-muted-foreground mt-1">
          {t('pipelines.wizardV2.step4.subtitleGrid', { count: selected.length })}
        </p>
      </div>

      {selected.length >= SPLIT_WARNING_THRESHOLD && (
        <div className="rounded-md border border-amber-500/30 bg-amber-500/5 px-3 py-2 text-xs text-amber-700 dark:text-amber-400 flex items-start gap-2">
          <AlertCircle className="h-3.5 w-3.5 mt-0.5 shrink-0" />
          <span>
            {t('pipelines.wizardV2.step4.splitWarnPrefix')}{' '}
            <strong>{selected.length}</strong>{' '}
            {t('pipelines.wizardV2.step4.splitWarnSuffix')}
          </span>
        </div>
      )}

      <PerTableGrid
        selected={selected}
        sinkSchema={sinkSchema}
        rules={rules}
        sinkOverrides={sinkOverrides}
        setSinkOverrides={setSinkOverrides}
        collidingKeys={collidingKeys}
        prefixSlug={prefixSlug}
      />
    </div>
  );
}

// ─── Per-table grid ──────────────────────────────────────────────────────

function PerTableGrid({
  selected,
  sinkSchema,
  rules,
  sinkOverrides,
  setSinkOverrides,
  collidingKeys,
  prefixSlug,
}: {
  selected: PickedTable[];
  sinkSchema: string;
  rules: MappingRule[];
  sinkOverrides: Record<string, string>;
  setSinkOverrides: (m: Record<string, string>) => void;
  collidingKeys?: Set<string>;
  prefixSlug: string;
}) {
  const { t } = useTranslation();
  const appConfig = useAppConfig();
  // Prefix hiển thị = namespace nạp thật (app-config `lakehouse_database`,
  // tức LAKE_INGEST_NAMESPACE); `sinkSchema` của wizard giữ để không phải sửa
  // call site.
  void sinkSchema;
  const displayPrefix = appConfig.data?.lakehouse_database ?? '';

  // [D-053] sinkOverrides giờ keyed bằng `schema.table` (rowKey) thay vì chỉ
  // `table` — tránh conflate 2 row khác schema cùng tên bảng.
  // [2026-05-22] When no mapping rules are defined, fall back to canonical
  // `{slug}_{schema}_{table}` so Auto-Map All mirrors what backend codegen
  // would produce on Deploy (matches the entry-to-Step-4 default behavior).
  const autoMapAll = () => {
    const next: Record<string, string> = {};
    for (const row of selected) {
      next[rowKey(row)] =
        rules && rules.length > 0
          ? applyMappingRulesClient(row.table, rules)
          : buildDefaultSinkTable(prefixSlug, row.schema, row.table);
    }
    setSinkOverrides(next);
  };

  // [2026-05-22] Reset clears every cell to blank (empty-string override
  // wins over the rule fallback so the input renders empty). User must
  // either type per-row or click Auto-Map All to re-populate. Validation
  // will flag the blanks and block Deploy until resolved.
  const clearOverrides = () => {
    const next: Record<string, string> = {};
    for (const row of selected) {
      next[rowKey(row)] = '';
    }
    setSinkOverrides(next);
  };

  return (
    <div className="space-y-3">
      <div className="flex flex-wrap items-center justify-end gap-2">
        <Button type="button" variant="outline" size="sm" onClick={clearOverrides}>
          {t('pipelines.wizardV2.step4.reset')}
        </Button>
        <Button type="button" size="sm" onClick={autoMapAll}>
          <Wand2 className="mr-1 h-4 w-4" />
          {t('pipelines.wizardV2.step4.autoMapAll')}
        </Button>
      </div>

      <div className="max-h-[28rem] overflow-auto rounded-md border">
        <table className="w-full table-fixed text-sm">
          <thead className="hidden bg-muted/50 text-xs text-muted-foreground sm:table-header-group">
            <tr>
              <th className="px-3 py-2 text-left font-medium">
                {t('pipelines.wizardV2.step4.colSource')}
              </th>
              <th className="px-3 py-2 text-left font-medium">
                {t('pipelines.wizardV2.step4.colSink')}
              </th>
            </tr>
          </thead>
          <tbody>
            {selected.map((row) => {
              const key = rowKey(row);
              const override = sinkOverrides[key];
              // Display KHỚP submit path: rules > canonical `{slug}_{schema}_{table}`.
              // Khi user gõ override (kể cả chuỗi rỗng) → tôn trọng giá trị họ gõ.
              const sinkVal =
                override !== undefined
                  ? override
                  : computeSinkTable(row, rules, {}, prefixSlug);
              const isColliding = collidingKeys?.has(key);
              // [P4] Validate ngay tại grid — bắt sớm khi user gõ tay vượt 63
              // char hoặc chứa ký tự lạ. Tách màu với collision: collision đỏ
              // viền, invalid đỏ viền + ring.
              const validation = validateSinkTable(sinkVal);
              const isInvalid = !validation.valid;
              const reasonKey = isInvalid
                ? `pipelines.wizardV2.collision.invalid.${validation.reason}`
                : null;
              return (
                <tr key={key} className="block border-t sm:table-row">
                  <td className="block break-all px-3 py-2 font-mono text-xs sm:table-cell">
                    <span className="text-muted-foreground">{row.schema}.</span>
                    {row.table}
                  </td>
                  <td className="block px-3 py-1.5 sm:table-cell">
                    <div className="flex min-w-0 flex-col gap-1">
                      <span className="break-all text-xs text-muted-foreground font-mono">
                        {displayPrefix ? `${displayPrefix}.` : ''}
                      </span>
                      <Input
                        value={sinkVal}
                        aria-label={`${t('pipelines.wizardV2.step4.colSink')} ${row.schema}.${row.table}`}
                        onChange={(e) =>
                          setSinkOverrides({ ...sinkOverrides, [key]: e.target.value })
                        }
                        className={cn(
                          'h-8 text-xs font-mono',
                          isColliding &&
                            'border-destructive ring-1 ring-destructive/40 focus-visible:ring-destructive',
                          isInvalid &&
                            !isColliding &&
                            'border-destructive ring-1 ring-destructive/40',
                        )}
                        maxLength={SINK_TABLE_MAX_LENGTH + 1}
                      />
                    </div>
                    {reasonKey && (
                      <div className="text-[10px] text-destructive mt-0.5 pl-12">
                        {t(reasonKey, { max: SINK_TABLE_MAX_LENGTH, len: validation.length })}
                      </div>
                    )}
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
    </div>
  );
}
