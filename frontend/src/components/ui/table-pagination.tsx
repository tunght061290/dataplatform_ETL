import { ChevronLeft, ChevronRight, ChevronsLeft, ChevronsRight } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { formatNumber } from '@/lib/formatters';

import { Button } from '@/components/ui/button';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { cn } from '@/lib/utils';

interface TablePaginationProps {
  /** 1-based page number. */
  page: number;
  pageSize: number;
  total: number;
  onPageChange: (page: number) => void;
  onPageSizeChange?: (pageSize: number) => void;
  pageSizeOptions?: number[];
  /** Noun shown after the count, e.g. "snapshot", "file". */
  itemLabel?: string;
  loading?: boolean;
  className?: string;
}

/** Footer pager for a table: range summary, page-size picker and first/prev/next/last. */
export function TablePagination({
  page,
  pageSize,
  total,
  onPageChange,
  onPageSizeChange,
  pageSizeOptions = [10, 20, 50],
  itemLabel,
  loading = false,
  className,
}: TablePaginationProps) {
  const { t } = useTranslation();
  const noun = itemLabel ?? t('common.pagination.rows', 'dòng');
  const pageCount = Math.max(1, Math.ceil(total / pageSize));
  const current = Math.min(Math.max(1, page), pageCount);
  const from = total === 0 ? 0 : (current - 1) * pageSize + 1;
  const to = Math.min(total, current * pageSize);
  const go = (next: number) => onPageChange(Math.min(Math.max(1, next), pageCount));

  return (
    <div className={cn('flex flex-wrap items-center justify-between gap-2 border-t bg-muted/30 px-3 py-2 text-xs text-muted-foreground', className)}>
      <span className="tabular-nums">
        {total === 0
          ? t('common.pagination.empty', 'Không có {{noun}}', { noun })
          : t('common.pagination.range', '{{from}}–{{to}} / {{total}} {{noun}}', {
              from: formatNumber(from),
              to: formatNumber(to),
              total: formatNumber(total),
              noun,
            })}
      </span>
      <div className="flex items-center gap-2">
        {onPageSizeChange && (
          <div className="flex items-center gap-1.5">
            <span>{t('common.pagination.perPage', 'Mỗi trang')}</span>
            <Select value={String(pageSize)} onValueChange={(value) => onPageSizeChange(Number(value))}>
              <SelectTrigger className="h-7 w-[68px] text-xs" aria-label={t('common.pagination.perPageAria', 'Số dòng mỗi trang')}><SelectValue /></SelectTrigger>
              <SelectContent>
                {pageSizeOptions.map((size) => <SelectItem key={size} value={String(size)}>{size}</SelectItem>)}
              </SelectContent>
            </Select>
          </div>
        )}
        <div className="flex items-center gap-1">
          <Button variant="outline" size="icon" className="h-7 w-7" disabled={loading || current <= 1} onClick={() => go(1)} aria-label={t('common.pagination.first', 'Trang đầu')}><ChevronsLeft className="h-3.5 w-3.5" /></Button>
          <Button variant="outline" size="icon" className="h-7 w-7" disabled={loading || current <= 1} onClick={() => go(current - 1)} aria-label={t('common.pagination.prev', 'Trang trước')}><ChevronLeft className="h-3.5 w-3.5" /></Button>
          <span className="min-w-[72px] text-center tabular-nums">{t('common.pagination.pageOf', 'Trang {{current}} / {{count}}', { current, count: pageCount })}</span>
          <Button variant="outline" size="icon" className="h-7 w-7" disabled={loading || current >= pageCount} onClick={() => go(current + 1)} aria-label={t('common.pagination.next', 'Trang sau')}><ChevronRight className="h-3.5 w-3.5" /></Button>
          <Button variant="outline" size="icon" className="h-7 w-7" disabled={loading || current >= pageCount} onClick={() => go(pageCount)} aria-label={t('common.pagination.last', 'Trang cuối')}><ChevronsRight className="h-3.5 w-3.5" /></Button>
        </div>
      </div>
    </div>
  );
}
