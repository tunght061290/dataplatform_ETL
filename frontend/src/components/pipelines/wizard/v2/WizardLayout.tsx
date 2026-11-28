import { useTranslation } from 'react-i18next';
import { useEffect, useRef } from 'react';
import { Check, ChevronLeft, ChevronRight, Loader2, X } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { cn } from '@/lib/utils';

// Review is embedded at the end of Settings so simple pipelines do not pay
// for a read-only navigation step. The confirmation content is still visible
// immediately above the final Create/Save action.
export const WIZARD_V2_TOTAL_STEPS = 4;

export interface StepMeta {
  index: number; // 0-based; rendered as dot index+1
  labelKey: string; // i18n key under pipelines.wizardV2.steps
}

interface Props {
  step: number; // 0..WIZARD_V2_TOTAL_STEPS-1
  steps: StepMeta[];
  onCancel: () => void;
  onBack: () => void;
  onNext: () => void;
  nextDisabled?: boolean;
  /** Why Next/Deploy is disabled — shown next to the button. */
  nextBlockReason?: string | null;
  isSubmitting?: boolean;
  // When true, Next button changes to "Deploy" (final step).
  isFinal?: boolean;
  // i18n key for the final-step submit label — defaults to deploy. Edit mode
  // passes `pipelines.wizardV2.saveButton` to render "Save changes" instead.
  submitLabelKey?: string;
  children: React.ReactNode;
}

export default function WizardLayout({
  step,
  steps,
  onCancel,
  onBack,
  onNext,
  nextDisabled,
  nextBlockReason,
  isSubmitting,
  isFinal,
  submitLabelKey = 'pipelines.wizardV2.deploy',
  children,
}: Props) {
  const { t } = useTranslation();
  const bodyRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    bodyRef.current?.scrollTo({ top: 0 });
  }, [step]);

  return (
    <div className="flex min-h-0 min-w-0 flex-1 flex-col overflow-hidden">
      <div className="min-w-0 shrink-0 border-b px-4 py-3 sm:px-6">
        <ProgressDots step={step} steps={steps} />
      </div>

      <div ref={bodyRef} data-testid="wizard-body" className="min-h-0 min-w-0 flex-1 overflow-y-auto overscroll-contain px-4 py-4 [overflow-wrap:anywhere] sm:px-6">{children}</div>

      <div data-testid="wizard-footer" className="flex min-w-0 shrink-0 items-center justify-between gap-2 border-t bg-background px-3 py-3 sm:px-6">
        <Button type="button" variant="ghost" onClick={onCancel} className="shrink-0 px-2 text-xs sm:px-4 sm:text-sm">
          <X className="mr-1 hidden h-4 w-4 sm:block" />
          {t('common.cancel')}
        </Button>
        <div className="flex min-w-0 items-center justify-end gap-2">
          {/* A greyed-out Next with no reason left users guessing what was
              missing; say it right beside the button. */}
          {nextDisabled && nextBlockReason && !isSubmitting && (
            <p
              role="status"
              data-testid="wizard-next-block"
              className="hidden min-w-0 max-w-md text-right text-xs text-warning-fg sm:block"
            >
              {nextBlockReason}
            </p>
          )}
          <Button
            type="button"
            variant="outline"
            onClick={onBack}
            disabled={step === 0 || isSubmitting}
            className="h-auto min-h-10 min-w-0 whitespace-normal px-2 text-xs sm:px-4 sm:text-sm"
          >
            <ChevronLeft className="mr-1 hidden h-4 w-4 shrink-0 sm:block" />
            {t('common.back')}
          </Button>
          <Button
            type="button"
            onClick={onNext}
            disabled={nextDisabled || isSubmitting}
            title={nextDisabled && nextBlockReason ? nextBlockReason : undefined}
            className="h-auto min-h-10 min-w-0 whitespace-normal px-2 text-xs sm:px-4 sm:text-sm"
          >
            {isSubmitting ? (
              <Loader2 className="mr-1 h-4 w-4 shrink-0 animate-spin" />
            ) : isFinal ? (
              <Check className="mr-1 hidden h-4 w-4 shrink-0 sm:block" />
            ) : null}
            {isFinal ? t(submitLabelKey) : t('common.next')}
            {!isFinal && !isSubmitting && <ChevronRight className="ml-1 h-4 w-4" />}
          </Button>
        </div>
      </div>
    </div>
  );
}

function ProgressDots({ step, steps }: { step: number; steps: StepMeta[] }) {
  const { t } = useTranslation();
  return (
    <div className="grid grid-cols-4 items-start gap-2 sm:flex sm:flex-wrap sm:items-center sm:gap-1.5">
      {steps.map((s, i) => {
        const done = i < step;
        const active = i === step;
        return (
          <div key={s.index} aria-current={active ? 'step' : undefined} className="flex min-w-0 flex-col items-center gap-1.5 sm:flex-row">
            <div
              className={cn(
                'flex h-6 w-6 items-center justify-center rounded-full text-[11px] font-semibold shrink-0 transition-colors',
                done && 'bg-success text-white',
                active && 'bg-primary text-primary-foreground ring-2 ring-primary/30',
                !done && !active && 'bg-muted text-muted-foreground',
              )}
            >
              {done ? <Check className="h-3.5 w-3.5" /> : i + 1}
            </div>
            <span
              className={cn(
                'text-center text-[11px] sm:whitespace-nowrap sm:text-xs',
                active ? 'font-semibold text-foreground' : 'text-muted-foreground',
              )}
            >
              {t(s.labelKey)}
            </span>
            {i < steps.length - 1 && (
              <div
                className={cn(
                  'mx-1 hidden h-px w-4 shrink-0 sm:block',
                  done ? 'bg-success' : 'bg-border',
                )}
              />
            )}
          </div>
        );
      })}
    </div>
  );
}
