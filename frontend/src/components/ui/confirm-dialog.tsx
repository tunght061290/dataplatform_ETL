import { useEffect, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Loader2 } from 'lucide-react';
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from '@/components/ui/alert-dialog';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { cn } from '@/lib/utils';

type Tone = 'default' | 'danger' | 'warning';

export interface ConfirmDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  title: string;
  description?: React.ReactNode;
  confirmLabel?: string;
  cancelLabel?: string;
  tone?: Tone;
  /** Called when user clicks confirm. May be async; dialog closes after it resolves. */
  onConfirm: () => void | Promise<void>;
  /**
   * Type-to-confirm guard for destructive actions (Stripe/AWS pattern).
   * When set, an input is rendered under the description and confirm stays
   * disabled until the user types this exact text (trimmed, case-sensitive).
   */
  requireTypeText?: string;
  /** Label shown above the type-to-confirm input. */
  typePromptLabel?: React.ReactNode;
  /** Keeps confirm disabled while the action is known to be refused. */
  confirmDisabled?: boolean;
}

const TONE_BTN: Record<Tone, string> = {
  default: '',
  danger: 'bg-destructive text-destructive-foreground hover:bg-destructive/90',
  warning: 'bg-warning text-white hover:bg-warning/90',
};

export function ConfirmDialog({
  open,
  onOpenChange,
  title,
  description,
  confirmLabel,
  cancelLabel,
  tone = 'default',
  onConfirm,
  requireTypeText,
  typePromptLabel,
  confirmDisabled: blocked = false,
}: ConfirmDialogProps) {
  const { t } = useTranslation();
  const [busy, setBusy] = useState(false);
  const [typed, setTyped] = useState('');

  // Reset typed input whenever the dialog opens so the guard doesn't carry
  // over from a previous invocation (would auto-enable confirm on re-open).
  useEffect(() => {
    if (open) setTyped('');
  }, [open]);

  const typeGuardSatisfied =
    !requireTypeText || typed.trim() === requireTypeText;
  const confirmDisabled = busy || blocked || !typeGuardSatisfied;

  const handleConfirm = async () => {
    if (confirmDisabled) return;
    try {
      setBusy(true);
      await onConfirm();
      onOpenChange(false);
    } catch {
      // Keep the dialog open so the user can retry; the caller reports the
      // error (toast). Rethrowing here only produced an unhandled rejection.
    } finally {
      setBusy(false);
    }
  };

  return (
    <AlertDialog open={open} onOpenChange={(o) => !busy && onOpenChange(o)}>
      <AlertDialogContent>
        <AlertDialogHeader>
          <AlertDialogTitle>{title}</AlertDialogTitle>
          {description && (
            // asChild → <div>: descriptions often contain lists/blocks, and
            // a <div> inside the default <p> is invalid HTML.
            <AlertDialogDescription asChild>
              <div className="text-sm text-muted-foreground">{description}</div>
            </AlertDialogDescription>
          )}
        </AlertDialogHeader>
        {requireTypeText && (
          <div className="space-y-1.5">
            {typePromptLabel && (
              <Label className="text-xs text-muted-foreground">
                {typePromptLabel}
              </Label>
            )}
            <Input
              autoFocus
              value={typed}
              onChange={(e) => setTyped(e.target.value)}
              onKeyDown={(e) => {
                if (e.key === 'Enter') {
                  e.preventDefault();
                  void handleConfirm();
                }
              }}
              placeholder={requireTypeText}
              className="font-mono"
              autoComplete="off"
              spellCheck={false}
            />
          </div>
        )}
        <AlertDialogFooter>
          <AlertDialogCancel disabled={busy}>
            {cancelLabel ?? t('common.cancel')}
          </AlertDialogCancel>
          <AlertDialogAction
            disabled={confirmDisabled}
            onClick={(e) => {
              e.preventDefault();
              void handleConfirm();
            }}
            className={cn(TONE_BTN[tone])}
          >
            {busy && <Loader2 className="mr-2 h-4 w-4 animate-spin" />}
            {confirmLabel ?? t('common.confirm')}
          </AlertDialogAction>
        </AlertDialogFooter>
      </AlertDialogContent>
    </AlertDialog>
  );
}
