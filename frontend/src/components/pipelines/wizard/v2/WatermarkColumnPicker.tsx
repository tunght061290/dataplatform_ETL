import { useMemo, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { AlertTriangle, Check, ChevronDown, Sparkles } from 'lucide-react';

import {
  Command,
  CommandEmpty,
  CommandGroup,
  CommandInput,
  CommandItem,
  CommandList,
} from '@/components/ui/command';
import { Popover, PopoverContent, PopoverTrigger } from '@/components/ui/popover';
import { cn } from '@/lib/utils';
import type { DetectIncrementalCandidate } from '@/types/pipeline';
import { assessWatermarkColumn, kindFormatExample } from './watermarkSemantics';

interface Props {
  value: string;
  columns: DetectIncrementalCandidate[];
  recommendedColumns?: string[];
  onChange: (column: DetectIncrementalCandidate | null) => void;
  sourceDbType?: string | null;
  id?: string;
}

function dedupeColumns(columns: DetectIncrementalCandidate[]): DetectIncrementalCandidate[] {
  const seen = new Set<string>();
  return columns.filter((column) => {
    const key = column.column.trim().toLowerCase();
    if (!key || seen.has(key)) return false;
    seen.add(key);
    return true;
  });
}

export function WatermarkColumnPicker({
  value,
  columns,
  recommendedColumns = [],
  onChange,
  sourceDbType,
  id,
}: Props) {
  const { t } = useTranslation();
  const [open, setOpen] = useState(false);
  const [query, setQuery] = useState('');
  const [showUnsupported, setShowUnsupported] = useState(false);
  const recommendedSet = useMemo(
    () => new Set(recommendedColumns.map((column) => column.toLowerCase())),
    [recommendedColumns],
  );
  const uniqueColumns = useMemo(() => dedupeColumns(columns), [columns]);
  const selected = uniqueColumns.find(
    (column) => column.column.toLowerCase() === value.toLowerCase(),
  ) ?? (value
    ? {
        column: value,
        data_type: null,
        reason: 'no_columns_in_cache' as const,
        value_kind: 'unknown' as const,
        eligible_as_watermark: true,
        requires_format_confirmation: true,
      }
    : null);

  const groups = useMemo(() => {
    const recommended: DetectIncrementalCandidate[] = [];
    const supported: DetectIncrementalCandidate[] = [];
    const unsupported: DetectIncrementalCandidate[] = [];
    for (const column of uniqueColumns) {
      const capability = assessWatermarkColumn(column, sourceDbType);
      // [2026-09-05] `unsupported` now means the values cannot be ordered at
      // all — a two-valued flag, a BLOB. Everything comparable is selectable,
      // and columns the platform cannot vouch for land in `supported` with the
      // warning rather than being greyed out. The three groups were always the
      // right shape; it was the classification behind them that refused
      // perfectly good columns whose names happened to be unfamiliar.
      if (!capability.eligible) unsupported.push(column);
      else if (recommendedSet.has(column.column.toLowerCase())) recommended.push(column);
      else supported.push(column);
    }
    return { recommended, supported, unsupported };
  }, [recommendedSet, sourceDbType, uniqueColumns]);
  const hasQuery = query.trim().length > 0;
  const renderUnsupported = hasQuery || showUnsupported;

  const handleOpenChange = (nextOpen: boolean) => {
    setOpen(nextOpen);
    if (!nextOpen) {
      setQuery('');
      setShowUnsupported(false);
    }
  };

  const renderColumn = (column: DetectIncrementalCandidate, disabled = false) => {
    const capability = assessWatermarkColumn(column, sourceDbType);
    const isSelected = column.column.toLowerCase() === value.toLowerCase();
    const format = kindFormatExample(capability.valueKind);
    return (
      <CommandItem
        key={column.column.toLowerCase()}
        value={`${column.column} ${column.data_type ?? ''} ${format}`}
        disabled={disabled}
        onSelect={() => {
          if (disabled) return;
          onChange(column);
          setOpen(false);
        }}
        data-testid={`watermark-column-option-${column.column}`}
        className="items-start py-2"
      >
        <Check className={cn('mt-0.5 h-4 w-4 shrink-0', isSelected ? 'opacity-100' : 'opacity-0')} />
        <div className="min-w-0 flex-1">
          <div className="flex min-w-0 items-center gap-2">
            <span className="truncate font-mono text-sm font-medium">{column.column}</span>
            {column.data_type && (
              <span className="shrink-0 rounded bg-muted px-1.5 py-0.5 font-mono text-[10px] text-muted-foreground">
                {column.data_type}
              </span>
            )}
          </div>
          <div className="mt-0.5 text-xs text-muted-foreground">
            {disabled
              ? t(
                  'pipelines.wizardV2.step3.watermarkUnsupportedType',
                  'Không phù hợp làm cột nhận biết dữ liệu mới.',
                )
              : format}
          </div>
        </div>
      </CommandItem>
    );
  };

  return (
    <Popover open={open} onOpenChange={handleOpenChange}>
      <PopoverTrigger asChild>
        <button
          id={id}
          type="button"
          role="combobox"
          aria-haspopup="listbox"
          aria-label={t(
            'pipelines.wizardV2.step3.watermarkFriendlyLabel',
            'Cột nhận biết dữ liệu mới',
          )}
          aria-expanded={open}
          data-testid="watermark-column-picker"
          className="flex h-9 w-full items-center justify-between gap-2 rounded-md border bg-background px-3 text-sm hover:bg-muted/60"
        >
          {selected ? (
            <span className="flex min-w-0 items-center gap-2">
              <span className="truncate font-mono">{selected.column}</span>
              {selected.data_type && (
                <span className="shrink-0 rounded bg-muted px-1.5 py-0.5 font-mono text-[10px] text-muted-foreground">
                  {selected.data_type}
                </span>
              )}
            </span>
          ) : (
            <span className="text-muted-foreground">
              {t('pipelines.wizardV2.step3.watermarkPlaceholder', 'Chọn cột…')}
            </span>
          )}
          <ChevronDown className="h-4 w-4 shrink-0 text-muted-foreground" />
        </button>
      </PopoverTrigger>
      <PopoverContent
        align="start"
        side="bottom"
        sideOffset={6}
        collisionPadding={12}
        sticky="always"
        className="z-[80] max-h-[min(480px,var(--radix-popover-content-available-height))] w-[min(520px,calc(100vw-1.5rem))] overflow-hidden p-0"
      >
        <Command className="h-auto min-h-0 max-h-[min(480px,var(--radix-popover-content-available-height))] flex-col [&_[cmdk-input-wrapper]]:sticky [&_[cmdk-input-wrapper]]:top-0 [&_[cmdk-input-wrapper]]:z-10 [&_[cmdk-input-wrapper]]:shrink-0 [&_[cmdk-input-wrapper]]:bg-popover">
          <CommandInput
            value={query}
            onValueChange={setQuery}
            aria-label={t(
              'pipelines.wizardV2.step3.searchWatermarkColumn',
              'Tìm theo tên hoặc kiểu dữ liệu',
            )}
            placeholder={t(
              'pipelines.wizardV2.step3.searchWatermarkColumn',
              'Tìm theo tên hoặc kiểu dữ liệu…',
            )}
          />
          <CommandList
            className="min-h-0 flex-1 overflow-y-auto overscroll-contain"
            onWheelCapture={(event) => event.stopPropagation()}
          >
            <CommandEmpty>
              {t('pipelines.wizardV2.step3.noWatermarkColumn', 'Không tìm thấy cột phù hợp.')}
            </CommandEmpty>
            {groups.recommended.length > 0 && (
              <CommandGroup
                heading={t('pipelines.wizardV2.step3.recommendedWatermarkColumns', 'Được đề xuất')}
              >
                {groups.recommended.map((column) => (
                  <div key={column.column} className="relative">
                    <Sparkles className="pointer-events-none absolute right-2 top-2.5 z-10 h-3.5 w-3.5 text-primary" />
                    {renderColumn(column)}
                  </div>
                ))}
              </CommandGroup>
            )}
            {groups.supported.length > 0 && (
              <CommandGroup
                heading={t(
                  'pipelines.wizardV2.step3.supportedWatermarkColumns',
                  'Cần xác nhận trước khi dùng',
                )}
              >
                <div className="flex items-start gap-1.5 px-2 pb-1 text-[11px] text-muted-foreground">
                  <AlertTriangle className="mt-0.5 h-3.5 w-3.5 shrink-0" />
                  {t(
                    'pipelines.wizardV2.step3.supportedWatermarkHint',
                    'Chỉ chọn khi cột phản ánh dữ liệu mới và không quay lại mốc cũ.',
                  )}
                </div>
                {groups.supported.map((column) => renderColumn(column))}
              </CommandGroup>
            )}
            {groups.unsupported.length > 0 && renderUnsupported && (
              <CommandGroup
                heading={t(
                  'pipelines.wizardV2.step3.unsupportedWatermarkColumns',
                  'Không dùng làm mốc được',
                )}
              >
                <div className="flex items-start gap-1.5 px-2 pb-1 text-[11px] text-muted-foreground">
                  <AlertTriangle className="mt-0.5 h-3.5 w-3.5 shrink-0" />
                  {t(
                    'pipelines.wizardV2.step3.unsupportedWatermarkHint',
                    'Giá trị của các cột này không xếp được theo thứ tự — cột cờ đúng/sai, hoặc kiểu nhị phân.',
                  )}
                </div>
                {groups.unsupported.map((column) => renderColumn(column, true))}
              </CommandGroup>
            )}
          </CommandList>
          {groups.unsupported.length > 0 && !hasQuery && (
            <div className="shrink-0 border-t bg-muted/20 p-1.5">
              <button
                type="button"
                onClick={() => setShowUnsupported((current) => !current)}
                aria-expanded={showUnsupported}
                className="flex w-full items-center justify-between rounded px-2 py-1.5 text-xs text-muted-foreground hover:bg-muted hover:text-foreground"
              >
                <span>
                  {showUnsupported
                    ? t(
                        'pipelines.wizardV2.step3.hideUnsuitableWatermarkColumns',
                        'Ẩn các cột không phù hợp',
                      )
                    : t(
                        'pipelines.wizardV2.step3.showUnsuitableWatermarkColumns',
                        'Xem {{count}} cột không phù hợp',
                        { count: groups.unsupported.length },
                      )}
                </span>
                <ChevronDown
                  className={cn(
                    'h-3.5 w-3.5 transition-transform',
                    showUnsupported && 'rotate-180',
                  )}
                />
              </button>
            </div>
          )}
        </Command>
      </PopoverContent>
    </Popover>
  );
}
