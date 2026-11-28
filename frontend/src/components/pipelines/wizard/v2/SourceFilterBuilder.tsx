import { useEffect, useMemo, useRef, useState } from 'react';
import { AlertTriangle, Plus, Trash2 } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import type { DetectIncrementalCandidate, SyncMode } from '@/types/pipeline';

type Operator = '=' | '!=' | '>' | '>=' | '<' | '<=' | 'IN' | 'IS NULL' | 'IS NOT NULL';

interface Condition {
  column: string;
  operator: Operator;
  value: string;
}

interface Props {
  value: string | null | undefined;
  onChange: (value: string | null) => void;
  columns: DetectIncrementalCandidate[];
  watermarkColumn?: string | null;
  isExistingPipeline?: boolean;
  syncMode: SyncMode;
}

const OPERATORS: Operator[] = ['=', '!=', '>', '>=', '<', '<=', 'IN', 'IS NULL', 'IS NOT NULL'];
const IDENTIFIER_RE = /^[A-Za-z_][A-Za-z0-9_$#]*$/;

function unwrap(value: string): string {
  const trimmed = value.trim();
  if (trimmed.startsWith('(') && trimmed.endsWith(')')) return trimmed.slice(1, -1).trim();
  return trimmed;
}

function decodeLiteral(value: string): string {
  const trimmed = value.trim();
  if (trimmed.startsWith("'") && trimmed.endsWith("'")) {
    return trimmed.slice(1, -1).replace(/''/g, "'");
  }
  return trimmed;
}

function parseSimpleFilter(value: string): Condition[] | null {
  const raw = value.trim();
  if (!raw) return [];
  const generatedMulti = raw.startsWith('(')
    && raw.endsWith(')')
    && /\)\s+AND\s+\(/i.test(raw);
  // Existing free-form predicates must never be guessed and rewritten. Only
  // reopen the exact format produced by this builder, or one simple clause.
  if (!generatedMulti && /\s+AND\s+/i.test(raw)) return null;
  const parts = generatedMulti
    ? raw.slice(1, -1).split(/\)\s+AND\s+\(/i)
    : [raw];

  const conditions: Condition[] = [];
  for (const part of parts) {
    const clause = unwrap(part);
    const nullMatch = clause.match(/^([A-Za-z_][A-Za-z0-9_$#]*)\s+(IS NULL|IS NOT NULL)$/i);
    if (nullMatch) {
      conditions.push({
        column: nullMatch[1],
        operator: nullMatch[2].toUpperCase() as Operator,
        value: '',
      });
      continue;
    }
    const inMatch = clause.match(/^([A-Za-z_][A-Za-z0-9_$#]*)\s+IN\s*\((.*)\)$/i);
    if (inMatch) {
      conditions.push({
        column: inMatch[1],
        operator: 'IN',
        value: inMatch[2].split(',').map(decodeLiteral).join(', '),
      });
      continue;
    }
    const comparison = clause.match(
      /^([A-Za-z_][A-Za-z0-9_$#]*)\s*(=|!=|<>|>=|<=|>|<)\s*(.+)$/,
    );
    if (!comparison) return null;
    conditions.push({
      column: comparison[1],
      operator: comparison[2] === '<>' ? '!=' : comparison[2] as Operator,
      value: decodeLiteral(comparison[3]),
    });
  }
  return conditions;
}

function isNumericType(dataType: string | null | undefined): boolean {
  return /(number|numeric|decimal|int|float|double|real)/i.test(dataType ?? '');
}

function quoteValue(value: string, numeric: boolean): string {
  const trimmed = value.trim();
  if (numeric && /^-?\d+(\.\d+)?$/.test(trimmed)) return trimmed;
  return `'${trimmed.replace(/'/g, "''")}'`;
}

function serializeConditions(
  conditions: Condition[],
  typeByColumn: Map<string, string | null>,
): string | null {
  if (conditions.length === 0) return null;
  return conditions.map((condition) => {
    const column = IDENTIFIER_RE.test(condition.column) ? condition.column : '';
    if (condition.operator === 'IS NULL' || condition.operator === 'IS NOT NULL') {
      return `(${column} ${condition.operator})`;
    }
    const numeric = isNumericType(typeByColumn.get(column.toLowerCase()));
    if (condition.operator === 'IN') {
      const values = condition.value.split(',').map((item) => item.trim()).filter(Boolean);
      return `(${column} IN (${values.map((item) => quoteValue(item, numeric)).join(', ')}))`;
    }
    return `(${column} ${condition.operator} ${quoteValue(condition.value, numeric)})`;
  }).join(' AND ');
}

export function SourceFilterBuilder({
  value,
  onChange,
  columns,
  watermarkColumn,
  isExistingPipeline = false,
  syncMode,
}: Props) {
  const { t } = useTranslation();
  const initialValue = useRef((value ?? '').trim());
  const usableColumns = useMemo(
    () => columns.filter(
      (column) => column.column.toLowerCase() !== (watermarkColumn ?? '').toLowerCase(),
    ),
    [columns, watermarkColumn],
  );
  const typeByColumn = useMemo(
    () => new Map(usableColumns.map((column) => [column.column.toLowerCase(), column.data_type])),
    [usableColumns],
  );
  // Edit a local draft and only RE-PARSE when `value` changes from outside.
  // Deriving the rows from the serialized SQL on every keystroke ran the
  // text through trim()/split(',') and back, so a typed space or the comma
  // between IN values vanished immediately.
  const [draft, setDraft] = useState<Condition[] | null>(() => parseSimpleFilter(value ?? ''));
  const lastEmitted = useRef<string | null>(value ?? null);
  useEffect(() => {
    const incoming = value ?? null;
    if (incoming === lastEmitted.current) return;
    lastEmitted.current = incoming;
    setDraft(parseSimpleFilter(incoming ?? ''));
  }, [value]);
  const parsed = draft;
  const containsWatermark = parsed?.some(
    (condition) => condition.column.toLowerCase() === (watermarkColumn ?? '').toLowerCase(),
  ) ?? false;
  const changedExisting = isExistingPipeline && initialValue.current !== (value ?? '').trim();
  const isIncremental = syncMode === 'incremental';
  const filterTitle = isIncremental
    ? t(
        'pipelines.wizardV2.step3.sourceFilterTitleIncremental',
        'Điều kiện bổ sung',
      )
    : t(
        'pipelines.wizardV2.step3.sourceFilterTitleFull',
        'Giới hạn dữ liệu nguồn',
      );

  const update = (conditions: Condition[]) => {
    setDraft(conditions);
    const next = serializeConditions(conditions, typeByColumn);
    lastEmitted.current = next;
    onChange(next);
  };

  if (parsed === null || containsWatermark) {
    return (
      <div className="space-y-2">
        <div className="text-xs font-medium">
          {filterTitle}
        </div>
        <div className="rounded-md border border-amber-500/40 bg-amber-500/10 p-3 text-xs">
          <div className="font-medium text-amber-800 dark:text-amber-200">
            {t('pipelines.wizardV2.step3.legacyFilterTitle', 'Bộ lọc SQL cũ')}
          </div>
          <p className="mt-1 text-muted-foreground">
            {containsWatermark
              ? t(
                  'pipelines.wizardV2.step3.watermarkFilterLegacyHint',
                  'Điều kiện watermark đã được cấu hình ở Phạm vi dữ liệu; hãy xóa bộ lọc cũ này để tránh hai mốc xung đột.',
                )
              : t(
                  'pipelines.wizardV2.step3.legacyFilterHint',
                  'Biểu thức này nằm ngoài bộ lọc an toàn. Có thể giữ nguyên để xem, hoặc xóa và tạo lại bằng các trường bên dưới.',
                )}
          </p>
          <code className="mt-1 block break-all text-muted-foreground">{value}</code>
          <button
            type="button"
            className="mt-2 text-destructive underline"
            onClick={() => onChange(null)}
          >
            {t('pipelines.wizardV2.step3.replaceLegacyFilter', 'Xóa để tạo bộ lọc an toàn mới')}
          </button>
        </div>
      </div>
    );
  }

  return (
    <div className="space-y-2">
      <div>
        <div className="text-xs font-medium">
          {filterTitle}
          <span className="ml-1 font-normal text-muted-foreground">
            {isIncremental
              ? t(
                  'pipelines.wizardV2.step3.sourceFilterAdvanced',
                  '(nâng cao)',
                )
              : t(
                  'pipelines.wizardV2.step3.sourceFilterOptionalFull',
                  '(không bắt buộc; bỏ trống = toàn bộ bảng)',
                )}
          </span>
        </div>
        <p className="mt-0.5 text-[11px] text-muted-foreground">
          {isIncremental
            ? t(
                'pipelines.wizardV2.step3.sourceFilterHintIncremental',
                'Chỉ dùng cho điều kiện nghiệp vụ trên cột khác {{column}}; phạm vi nạp bù đã cấu hình ở phía trên.',
                { column: watermarkColumn || 'watermark' },
              )
            : t(
                'pipelines.wizardV2.step3.sourceFilterHintFull',
                'Dùng để nạp một phần dữ liệu, ví dụ KY_CUOC = 20260701.',
              )}
        </p>
      </div>

      {parsed.map((condition, index) => (
        <div
          key={`${index}-${condition.column}`}
          className="grid min-w-0 gap-2 sm:grid-cols-[minmax(0,1fr)_100px_minmax(0,1fr)_32px]"
        >
          <select
            value={condition.column}
            aria-label={t('pipelines.wizardV2.step3.filterColumn', 'Cột lọc')}
            onChange={(event) => {
              const next = [...parsed];
              next[index] = { ...condition, column: event.target.value };
              update(next);
            }}
            className="h-9 min-w-0 rounded-md border bg-background px-2 text-sm"
          >
            {!usableColumns.some(
              (column) => column.column.toLowerCase() === condition.column.toLowerCase(),
            ) && condition.column
              && condition.column.toLowerCase() !== (watermarkColumn ?? '').toLowerCase() && (
              <option value={condition.column}>{condition.column}</option>
            )}
            {usableColumns.map((column) => (
              <option key={column.column} value={column.column}>
                {column.column}
              </option>
            ))}
          </select>
          <select
            value={condition.operator}
            aria-label={t('pipelines.wizardV2.step3.filterOperator', 'Toán tử')}
            onChange={(event) => {
              const next = [...parsed];
              next[index] = { ...condition, operator: event.target.value as Operator };
              update(next);
            }}
            className="h-9 rounded-md border bg-background px-2 text-sm"
          >
            {OPERATORS.map((operator) => <option key={operator}>{operator}</option>)}
          </select>
          {condition.operator === 'IS NULL' || condition.operator === 'IS NOT NULL' ? (
            <div className="hidden sm:block" />
          ) : (
            <input
              type="text"
              value={condition.value}
              aria-label={t('pipelines.wizardV2.step3.filterValue', 'Giá trị lọc')}
              placeholder={condition.operator === 'IN'
                ? 'A, B, C'
                : t('pipelines.wizardV2.step3.filterValue', 'Giá trị')}
              onChange={(event) => {
                const next = [...parsed];
                next[index] = { ...condition, value: event.target.value };
                update(next);
              }}
              className="h-9 min-w-0 rounded-md border bg-background px-3 text-sm"
            />
          )}
          <button
            type="button"
            aria-label={t('pipelines.wizardV2.step3.removeFilter', 'Xóa điều kiện')}
            onClick={() => update(parsed.filter((_, itemIndex) => itemIndex !== index))}
            className="inline-flex h-9 w-8 items-center justify-center rounded-md text-muted-foreground hover:bg-muted hover:text-destructive"
          >
            <Trash2 className="h-4 w-4" />
          </button>
        </div>
      ))}

      {usableColumns.length > 0 && parsed.length < 8 && (
        <button
          type="button"
          onClick={() => update([
            ...parsed,
            { column: usableColumns[0].column, operator: '=', value: '' },
          ])}
          className="inline-flex items-center gap-1.5 rounded-md border bg-background px-2.5 py-1.5 text-xs hover:bg-muted"
        >
          <Plus className="h-3.5 w-3.5" />
          {t('pipelines.wizardV2.step3.addSourceFilter', 'Thêm bộ lọc')}
        </button>
      )}

      {usableColumns.length === 0 && (
        <p className="text-xs text-amber-700 dark:text-amber-300">
          {t(
            'pipelines.wizardV2.step3.noFilterColumns',
            'Chưa có metadata cột. Hãy crawl nguồn trước khi thêm bộ lọc.',
          )}
        </p>
      )}

      {changedExisting && (
        <div className="flex items-start gap-1.5 rounded-md border border-amber-500/40 bg-amber-500/10 px-2.5 py-2 text-xs text-amber-800 dark:text-amber-200">
          <AlertTriangle className="mt-0.5 h-3.5 w-3.5 shrink-0" />
          {t(
            'pipelines.wizardV2.step3.filterChangeReload',
            'Pipeline đã tồn tại: thay đổi bộ lọc cần nạp lại toàn bộ bảng một lần để tránh thiếu hoặc dư dữ liệu.',
          )}
        </div>
      )}
    </div>
  );
}
