import { X } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { Button } from '@/components/ui/button';
import { cn } from '@/lib/utils';

export interface FilterChip {
  key: string;
  /** Label shown to user, e.g. "Layer: Raw" */
  label: string;
  onRemove: () => void;
}

export interface FilterChipBarProps {
  chips: FilterChip[];
  onClearAll?: () => void;
  className?: string;
}

/**
 * Compact horizontal bar of applied filters with X to remove + optional
 * "Clear all" button. Renders nothing when no chips.
 */
export function FilterChipBar({ chips, onClearAll, className }: FilterChipBarProps) {
  const { t } = useTranslation();
  if (chips.length === 0) return null;

  return (
    <div className={cn('flex flex-wrap items-center gap-2', className)}>
      {chips.map((c) => (
        <button
          key={c.key}
          type="button"
          onClick={c.onRemove}
          className="inline-flex items-center gap-1 rounded-full border bg-secondary px-2.5 py-1 text-xs font-medium text-secondary-foreground hover:bg-accent transition-colors"
        >
          <span>{c.label}</span>
          <X className="h-3 w-3 opacity-60" />
        </button>
      ))}
      {onClearAll && chips.length > 1 && (
        <Button
          variant="ghost"
          size="sm"
          onClick={onClearAll}
          className="h-7 text-xs text-muted-foreground hover:text-foreground"
        >
          {t('common.clearAll', 'Xóa tất cả')}
        </Button>
      )}
    </div>
  );
}
