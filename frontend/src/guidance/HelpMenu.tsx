import { useLocation } from 'react-router-dom';
import { HelpCircle, PlayCircle, Compass, RotateCcw } from 'lucide-react';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuLabel,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { useGuidanceStore } from '@/stores/guidanceStore';
import { primaryTourForRoute } from './tours';

// [Guidance 2026-05-31] Nút "?" ở Header — điểm vào hướng dẫn ở MỌI trang.
// data-tour="help-button" để tour tổng quan chỉ vào chính nút này.
export default function HelpMenu() {
  const { pathname } = useLocation();
  const startTour = useGuidanceStore((s) => s.startTour);
  const pageTour = primaryTourForRoute(pathname);

  return (
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <Button
          variant="ghost"
          size="icon"
          className="h-8 w-8"
          aria-label="Trợ giúp & hướng dẫn"
          data-tour="help-button"
        >
          <HelpCircle className="h-4 w-4" />
        </Button>
      </DropdownMenuTrigger>
      <DropdownMenuContent align="end" className="w-60">
        <DropdownMenuLabel>Trợ giúp & hướng dẫn</DropdownMenuLabel>
        <DropdownMenuSeparator />
        {pageTour && (
          <DropdownMenuItem onClick={() => startTour(pageTour.id)}>
            <PlayCircle className="mr-2 h-4 w-4 text-primary" />
            <div className="flex flex-col">
              <span>{pageTour.label}</span>
              <span className="text-[11px] text-muted-foreground">
                {pageTour.description}
              </span>
            </div>
          </DropdownMenuItem>
        )}
        <DropdownMenuItem onClick={() => startTour('welcome')}>
          <Compass className="mr-2 h-4 w-4" />
          Giới thiệu tổng quan
        </DropdownMenuItem>
        <DropdownMenuItem
          onClick={() => startTour(pageTour ? pageTour.id : 'welcome', { autoplay: true })}
        >
          <RotateCcw className="mr-2 h-4 w-4" />
          Chạy demo tự động
        </DropdownMenuItem>
      </DropdownMenuContent>
    </DropdownMenu>
  );
}
