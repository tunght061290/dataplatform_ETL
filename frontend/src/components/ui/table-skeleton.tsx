import { Skeleton } from '@/components/ui/skeleton';
import { TableBody, TableCell, TableRow } from '@/components/ui/table';
import { cn } from '@/lib/utils';

export interface TableSkeletonProps {
  rows?: number;
  cols: number;
  /** Optional widths per column (Tailwind w-* classes). Defaults rotate w-24/w-32/w-40. */
  widths?: string[];
  className?: string;
}

const DEFAULT_WIDTHS = ['w-24', 'w-32', 'w-40', 'w-28', 'w-36', 'w-20'];

/**
 * Drop-in skeleton rows for a shadcn <Table>. Use INSIDE <Table> in place of the
 * generic "Đang tải..." text:
 *
 *   {isLoading ? <TableSkeleton rows={5} cols={6} /> : <TableBody>...</TableBody>}
 */
export function TableSkeleton({
  rows = 5,
  cols,
  widths = DEFAULT_WIDTHS,
  className,
}: TableSkeletonProps) {
  return (
    <TableBody className={className}>
      {Array.from({ length: rows }).map((_, r) => (
        <TableRow key={r} aria-hidden="true">
          {Array.from({ length: cols }).map((_, c) => (
            <TableCell key={c}>
              <Skeleton className={cn('h-4', widths[c % widths.length])} />
            </TableCell>
          ))}
        </TableRow>
      ))}
    </TableBody>
  );
}
