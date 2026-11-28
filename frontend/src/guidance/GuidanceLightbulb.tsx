import { useState } from 'react';
import { useLocation } from 'react-router-dom';
import { Lightbulb, PlayCircle, Compass, Check } from 'lucide-react';
import { Button } from '@/components/ui/button';
import {
  Popover,
  PopoverContent,
  PopoverTrigger,
} from '@/components/ui/popover';
import { cn } from '@/lib/utils';
import { useGuidanceStore } from '@/stores/guidanceStore';
import { toursForRoute } from './tours';

interface Props {
  /** Ghi đè route để lấy tour (mặc định dùng pathname hiện tại). */
  route?: string;
  className?: string;
}

// [Guidance 2026-05-31] Bóng đèn 💡 CỐ ĐỊNH cạnh tiêu đề mục — đúng kiểu
// OpenMetadata. Luôn hiển thị, bấm lúc nào cũng được → popover liệt kê các
// hướng dẫn của màn hình hiện tại. Tái sử dụng ở mọi
// trang chính. KHÁC GuidanceHint (bong bóng chỉ gợi ý LẦN ĐẦU rồi ẩn) —
// cái này không bao giờ tự ẩn.
export default function GuidanceLightbulb({ route, className }: Props) {
  const { pathname } = useLocation();
  const startTour = useGuidanceStore((s) => s.startTour);
  const isCompleted = useGuidanceStore((s) => s.isCompleted);
  const [open, setOpen] = useState(false);

  // Đóng popover trước khi chạy action (tour phủ toàn màn hình / mở drawer).
  const act = (fn: () => void) => {
    setOpen(false);
    fn();
  };

  const target = route ?? pathname;
  const screenTours = toursForRoute(target).filter((t) => t.id !== 'welcome');

  return (
    <Popover open={open} onOpenChange={setOpen}>
      <PopoverTrigger asChild>
        <Button
          variant="ghost"
          size="icon"
          aria-label="Hướng dẫn màn hình này"
          title="Hướng dẫn màn hình này"
          data-tour="guidance-lightbulb"
          className={cn(
            'h-7 w-7 text-amber-500 hover:bg-amber-50 hover:text-amber-600 dark:hover:bg-amber-950/40',
            className,
          )}
        >
          <Lightbulb className="h-[18px] w-[18px]" />
        </Button>
      </PopoverTrigger>
      <PopoverContent align="start" className="w-72 p-0">
        <div className="border-b px-3 py-2.5">
          <p className="text-sm font-medium">Tìm hiểu cách dùng?</p>
          <p className="text-xs text-muted-foreground">
            {screenTours.length > 0
              ? `${screenTours.length} hướng dẫn cho màn hình này`
              : 'Hướng dẫn nhanh nền tảng'}
          </p>
        </div>

        {screenTours.length > 0 && (
          <div className="max-h-72 overflow-y-auto py-1">
            {screenTours.map((tour) => (
              <button
                key={tour.id}
                type="button"
                onClick={() => act(() => startTour(tour.id))}
                className="flex w-full items-start gap-2.5 px-3 py-2 text-left transition-colors hover:bg-muted/60"
              >
                <PlayCircle className="mt-0.5 h-4 w-4 shrink-0 text-primary" />
                <span className="flex flex-col">
                  <span className="flex items-center gap-1.5 text-sm font-medium leading-snug">
                    {tour.label}
                    {isCompleted(tour.id) && (
                      <Check className="h-3 w-3 text-emerald-500" />
                    )}
                  </span>
                  <span className="text-[11px] leading-snug text-muted-foreground">
                    {tour.description}
                  </span>
                </span>
              </button>
            ))}
          </div>
        )}

        <div className="border-t py-1">
          <button
            type="button"
            onClick={() => act(() => startTour('welcome'))}
            className="flex w-full items-center gap-2.5 px-3 py-2 text-left text-sm transition-colors hover:bg-muted/60"
          >
            <Compass className="h-4 w-4 shrink-0 text-muted-foreground" />
            Giới thiệu tổng quan
          </button>
        </div>
      </PopoverContent>
    </Popover>
  );
}
