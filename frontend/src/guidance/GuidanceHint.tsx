import { useLocation } from 'react-router-dom';
import { Lightbulb, X, ArrowRight } from 'lucide-react';
import { useGuidanceStore } from '@/stores/guidanceStore';
import { primaryTourForRoute } from './tours';

// [Guidance 2026-05-31] Bong bóng gợi ý LẦN ĐẦU (kiểu OM "Learn how this
// feature works?"). Tự hiện khi vào 1 màn hình có tour mà user CHƯA xem & CHƯA
// tắt. Bấm "Xem ngay" → chạy tour; bấm X → tắt vĩnh viễn (không hiện lại).
// Mount toàn cục (AppLayout) → không phải sửa từng trang.
export default function GuidanceHint() {
  const { pathname } = useLocation();
  const startTour = useGuidanceStore((s) => s.startTour);
  const dismissHint = useGuidanceStore((s) => s.dismissHint);
  // Subscribe để re-render khi completed/dismissed đổi.
  const completed = useGuidanceStore((s) => s.completedTourIds);
  const dismissed = useGuidanceStore((s) => s.dismissedHintIds);

  const tour = primaryTourForRoute(pathname);
  if (!tour) return null;
  const show = !completed.includes(tour.id) && !dismissed.includes(tour.id);
  if (!show) return null;

  return (
    <div className="mb-4 flex items-center gap-3 rounded-lg border border-primary/30 bg-primary/5 px-3.5 py-2.5 text-sm">
      <Lightbulb className="h-4 w-4 shrink-0 text-primary" />
      <div className="min-w-0 flex-1">
        <span className="font-medium">Lần đầu vào trang này?</span>{' '}
        <span className="text-muted-foreground">
          Xem hướng dẫn nhanh ({tour.steps.length} bước) — {tour.description}
        </span>
      </div>
      <button
        type="button"
        onClick={() => startTour(tour.id)}
        className="inline-flex shrink-0 items-center gap-1 rounded-md bg-primary px-2.5 py-1 text-xs font-medium text-primary-foreground hover:bg-primary/90 transition-colors"
      >
        Xem ngay
        <ArrowRight className="h-3 w-3" />
      </button>
      <button
        type="button"
        onClick={() => dismissHint(tour.id)}
        aria-label="Tắt gợi ý này"
        className="shrink-0 rounded-sm p-1 text-muted-foreground hover:bg-muted hover:text-foreground transition-colors"
      >
        <X className="h-3.5 w-3.5" />
      </button>
    </div>
  );
}
