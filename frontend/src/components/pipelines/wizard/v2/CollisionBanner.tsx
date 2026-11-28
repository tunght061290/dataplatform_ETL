import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { AlertCircle, ChevronDown, ChevronRight } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import type { MappingRule } from '@/types/pipeline';
import type { PickedTable } from '@/components/catalog/TablePicker';
import {
  computeSinkTable,
  detectCollisions,
  resolveWithPrefix,
  resolveWithSuffix,
  rowKey,
  validateSinkTable,
  SINK_TABLE_MAX_LENGTH,
  type CollisionGroup,
} from './collisionUtils';
import { cn } from '@/lib/utils';

// [D-053 Layer 2 — 2026-05-14] Collision resolution UI.
//
// Hiển thị banner đỏ khi ≥1 nhóm bảng cùng sink_table. Cung cấp 3 action:
//   - Auto-prefix `{schema}_<sink>` cho các occurrence sau (giữ occurrence
//     đầu nguyên tên gốc).
//   - Auto-suffix `<sink>_{schema}`.
//   - Manual rename: expand inline editor cho từng row đụng độ, dùng key
//     `schema.table` để không conflate.
//
// Component sống bên TRÊN Step4Mapping để hoạt động ở cả 2 mode (grid ≤10
// và GlobalRules >10) — vì GlobalRules không có per-row UI nên đây là chỗ
// duy nhất user có thể chỉnh tay khi >10 bảng.

interface Props {
  selected: PickedTable[];
  rules: MappingRule[];
  sinkOverrides: Record<string, string>;
  setSinkOverrides: (m: Record<string, string>) => void;
  sinkSchema: string;
  // Caller có thể lấy collisions để truyền `collidingKeys` xuống Step4Mapping
  // để highlight. CollisionBanner re-compute độc lập bên trong.
  collisions: CollisionGroup[];
  // PHẢI khớp prefixSlug mà Step4FinalReview tính collisions, nếu không
  // currentSink hiển thị ở manual editor sẽ lệch giá trị backend lưu.
  prefixSlug?: string;
}

export default function CollisionBanner({
  rules,
  sinkOverrides,
  setSinkOverrides,
  sinkSchema,
  collisions,
  prefixSlug = '',
}: Props) {
  const { t } = useTranslation();
  const [expanded, setExpanded] = useState(false);

  if (collisions.length === 0) return null;

  const totalAffected = collisions.reduce((sum, g) => sum + g.rows.length, 0);
  // [P6] Nếu mọi nhóm cùng type → subtitle riêng cho type đó. Mixed → fallback
  // tới subtitle generic. `normalize` nguy hiểm hơn (user thường không thấy)
  // nên ưu tiên highlight khi có mặt.
  const types = new Set(collisions.map((g) => g.type));
  const subtitleKey = types.has('normalize')
    ? types.size === 1
      ? 'pipelines.wizardV2.collision.subtitleNormalize'
      : 'pipelines.wizardV2.collision.subtitleMixed'
    : 'pipelines.wizardV2.collision.subtitle';

  const onAutoPrefix = () => {
    const { overrides } = resolveWithPrefix(collisions, sinkOverrides);
    setSinkOverrides(overrides);
    setExpanded(false);
  };

  const onAutoSuffix = () => {
    const { overrides } = resolveWithSuffix(collisions, sinkOverrides);
    setSinkOverrides(overrides);
    setExpanded(false);
  };

  return (
    <div className="rounded-md border-2 border-destructive/60 bg-destructive/5 p-3 space-y-2">
      <div className="flex items-start gap-2">
        <AlertCircle className="h-4 w-4 mt-0.5 text-destructive shrink-0" />
        <div className="flex-1 min-w-0">
          <div className="text-sm font-semibold text-destructive">
            {t('pipelines.wizardV2.collision.title', {
              groups: collisions.length,
              tables: totalAffected,
            })}
          </div>
          <div className="text-xs text-muted-foreground mt-0.5">
            {t(subtitleKey)}
          </div>
        </div>
      </div>

      <div className="flex items-center gap-2 flex-wrap pl-6">
        <Button
          type="button"
          size="sm"
          variant="default"
          onClick={onAutoPrefix}
          className="h-7 text-xs"
        >
          {t('pipelines.wizardV2.collision.autoPrefix')}
        </Button>
        <Button
          type="button"
          size="sm"
          variant="outline"
          onClick={onAutoSuffix}
          className="h-7 text-xs"
        >
          {t('pipelines.wizardV2.collision.autoSuffix')}
        </Button>
        <Button
          type="button"
          size="sm"
          variant="ghost"
          onClick={() => setExpanded((v) => !v)}
          className="h-7 text-xs"
        >
          {expanded ? (
            <ChevronDown className="h-3 w-3 mr-1" />
          ) : (
            <ChevronRight className="h-3 w-3 mr-1" />
          )}
          {t('pipelines.wizardV2.collision.manual')}
        </Button>
      </div>

      {expanded && (
        <div className="pl-6 space-y-1.5">
          <div className="text-xs text-muted-foreground">
            {t('pipelines.wizardV2.collision.manualHint')}
          </div>
          {collisions.flatMap((g) =>
            g.rows.map((row) => {
              const key = rowKey(row);
              const currentSink = computeSinkTable(row, rules, sinkOverrides, prefixSlug);
              // [P4] Validate độ dài + ký tự identifier. Nếu invalid → border đỏ
              // đậm hơn (vs. orange/destructive khi chỉ collision) + tooltip.
              const validation = validateSinkTable(currentSink);
              const reasonKey = validation.valid
                ? null
                : `pipelines.wizardV2.collision.invalid.${validation.reason}`;
              return (
                <div key={key} className="flex flex-col gap-0.5">
                  <div className="flex items-center gap-2">
                    <span className="text-xs font-mono text-muted-foreground flex-1 truncate">
                      {row.schema}.{row.table}
                    </span>
                    <span className="text-xs text-muted-foreground">→</span>
                    <span className="text-xs font-mono text-muted-foreground">
                      {sinkSchema}.
                    </span>
                    <Input
                      value={currentSink}
                      onChange={(e) =>
                        setSinkOverrides({ ...sinkOverrides, [key]: e.target.value })
                      }
                      className={cn(
                        'h-7 text-xs font-mono w-48',
                        validation.valid
                          ? 'border-destructive/60'
                          : 'border-destructive ring-1 ring-destructive/60',
                      )}
                      maxLength={SINK_TABLE_MAX_LENGTH + 1}
                    />
                  </div>
                  {reasonKey && (
                    <div className="text-[10px] text-destructive pl-1 ml-auto">
                      {t(reasonKey, { max: SINK_TABLE_MAX_LENGTH, len: validation.length })}
                    </div>
                  )}
                </div>
              );
            }),
          )}
        </div>
      )}
    </div>
  );
}

// Re-export for callers that need collisions list (Step4FinalReview → highlight
// keys passed to Step4Mapping).
export { detectCollisions };
export type { CollisionGroup };
