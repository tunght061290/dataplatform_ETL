import { useTranslation } from 'react-i18next';
import { AlertTriangle, ListFilter } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { cn } from '@/lib/utils';

// Banner cảnh báo health tổng thể, khác với FailedRunBanner (chỉ cho last
// failed run). Hiện khi success_rate 7d thấp:
//   <50%  → đỏ (danger)
//   <80%  → amber (warning)
// Caller phải có ít nhất 1 run trong window để banner xuất hiện — pipeline
// chưa chạy hoặc đạt ≥80% thì component return null.

interface Props {
  successRate: number; // 0-100
  failedCount: number;
  totalCount: number;
  onViewFailed: () => void;
}

export default function LowSuccessRateBanner({
  successRate,
  failedCount,
  totalCount,
  onViewFailed,
}: Props) {
  const { t } = useTranslation();
  // Skip banner khi chưa có terminal run/failure nào (avoid "0% — 0 failed"
  // misleading) hoặc khi ổn (>=80%).
  if (totalCount === 0 || failedCount <= 0 || successRate >= 80) return null;

  const isDanger = successRate < 50;
  const title = isDanger
    ? t('pipelines.detail.lowSuccessBanner.titleDanger', { n: failedCount })
    : t('pipelines.detail.lowSuccessBanner.titleWarning', { n: failedCount });

  return (
    // Compact 1-dòng — chỉ báo tình trạng + shortcut. Chi tiết mở tab "Lịch
    // sử chạy" đã có filter theo status. Trước đây banner cao ~90px với header
    // + sub + button riêng — trùng thông tin với KPI card "Tỉ lệ thành công".
    <div
      className={cn(
        'flex flex-wrap items-center gap-2 rounded-md border px-3 py-1.5 text-sm',
        isDanger
          ? 'border-destructive/40 bg-destructive/5 text-destructive'
          : 'border-warning/40 bg-warning/5 text-warning',
      )}
    >
      <AlertTriangle className="h-4 w-4 shrink-0" />
      <span className="font-medium">{title}</span>
      <span className="text-xs text-muted-foreground">
        · {successRate}% · {failedCount}/{totalCount}
      </span>
      <Button
        size="sm"
        variant="outline"
        className="ml-auto h-7"
        onClick={onViewFailed}
      >
        <ListFilter className="mr-1.5 h-3.5 w-3.5" />
        {t('pipelines.detail.lowSuccessBanner.viewFailed')}
      </Button>
    </div>
  );
}
