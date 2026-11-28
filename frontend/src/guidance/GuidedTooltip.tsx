import type { TooltipRenderProps } from 'react-joyride';
import { X } from 'lucide-react';
import { Button } from '@/components/ui/button';

// [Guidance 2026-05-31] Tooltip tùy biến cho react-joyride — render bằng
// design system (Card/Button shadcn) để khớp UI app, thay vì tooltip mặc định.
// Thuần Việt: Quay lại / Tiếp / Xong / Bỏ qua.
export default function GuidedTooltip({
  index,
  size,
  step,
  backProps,
  primaryProps,
  skipProps,
  tooltipProps,
  isLastStep,
  continuous,
}: TooltipRenderProps) {
  return (
    <div
      {...tooltipProps}
      className="w-[340px] max-w-[92vw] rounded-lg border bg-popover text-popover-foreground shadow-xl"
    >
      <div className="flex items-start justify-between gap-2 px-4 pt-4">
        {step.title && (
          <h3 className="text-sm font-semibold leading-snug">{step.title}</h3>
        )}
        {/* skipProps đóng tour (X). aria-label thuần Việt. */}
        <button
          {...skipProps}
          aria-label="Đóng hướng dẫn"
          className="-mr-1 -mt-1 rounded-sm p-1 text-muted-foreground hover:bg-muted hover:text-foreground transition-colors"
        >
          <X className="h-4 w-4" />
        </button>
      </div>

      <div className="px-4 py-3 text-sm text-muted-foreground leading-relaxed">
        {step.content}
      </div>

      <div className="flex items-center justify-between gap-2 border-t px-4 py-2.5">
        <span className="text-[11px] tabular-nums text-muted-foreground">
          {index + 1}/{size}
        </span>
        <div className="flex items-center gap-2">
          {index > 0 && (
            <Button variant="ghost" size="sm" {...backProps}>
              Quay lại
            </Button>
          )}
          {!isLastStep && (
            <Button variant="ghost" size="sm" {...skipProps} className="text-muted-foreground">
              Bỏ qua
            </Button>
          )}
          <Button size="sm" {...primaryProps}>
            {isLastStep ? 'Xong' : continuous ? 'Tiếp' : 'Đóng'}
          </Button>
        </div>
      </div>
    </div>
  );
}
