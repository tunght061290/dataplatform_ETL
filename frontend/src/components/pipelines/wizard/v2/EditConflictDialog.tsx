import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { AlertTriangle, Loader2 } from 'lucide-react';
import {
  AlertDialog,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from '@/components/ui/alert-dialog';
import { Button } from '@/components/ui/button';
import { formatAppDateTime } from '@/lib/formatters';
import type { EditSection, VersionConflict } from './editConflict';

export interface EditConflictState extends VersionConflict {
  mine: EditSection[];
  theirs: EditSection[];
}

interface Props {
  conflict: EditConflictState | null;
  onClose: () => void;
  /** Throw away this form's edits and load what the server has now. */
  onReload: () => void;
  /** Save only the sections this person changed, on top of the new version. */
  onApply: () => Promise<void>;
}

export default function EditConflictDialog({ conflict, onClose, onReload, onApply }: Props) {
  const { t } = useTranslation();
  const [busy, setBusy] = useState(false);
  if (!conflict) return null;

  const label = (section: EditSection) =>
    t(`pipelines.wizardV2.conflict.section.${section}`);
  const list = (sections: EditSection[]) => sections.map(label).join(', ');
  const overlap = conflict.mine.filter((s) => conflict.theirs.includes(s));

  const apply = async () => {
    setBusy(true);
    try {
      await onApply();
    } finally {
      setBusy(false);
    }
  };

  return (
    <AlertDialog open onOpenChange={(open) => !open && !busy && onClose()}>
      {/* One shrinkable column and room for three buttons: the default grid
          column grew to the button row, which overflowed the dialog by 8 px. */}
      <AlertDialogContent
        data-testid="edit-conflict-dialog"
        className="grid-cols-[minmax(0,1fr)] sm:max-w-xl"
      >
        <AlertDialogHeader>
          <AlertDialogTitle className="flex items-center gap-2">
            <AlertTriangle className="h-5 w-5 text-warning" />
            {t('pipelines.wizardV2.conflict.title')}
          </AlertDialogTitle>
          <AlertDialogDescription asChild>
            <div className="space-y-3 text-sm text-muted-foreground">
              <p>
                {t('pipelines.wizardV2.conflict.who', {
                  who: conflict.savedBy ?? t('pipelines.wizardV2.conflict.someone'),
                  when: conflict.savedAt ? formatAppDateTime(conflict.savedAt) : '—',
                })}
                {conflict.savedFrom &&
                  t('pipelines.wizardV2.conflict.from', { ip: conflict.savedFrom })}
                {'. '}
                <strong className="text-foreground">{t('pipelines.wizardV2.conflict.notSaved')}</strong>
              </p>
              <dl className="grid grid-cols-[auto_minmax(0,1fr)] gap-x-3 gap-y-1 rounded-md border bg-muted/30 px-3 py-2 text-xs [overflow-wrap:anywhere]">
                <dt>{t('pipelines.wizardV2.conflict.mine')}</dt>
                <dd data-testid="conflict-mine" className="font-medium text-foreground">
                  {conflict.mine.length ? list(conflict.mine) : t('pipelines.wizardV2.conflict.nothing')}
                </dd>
                <dt>{t('pipelines.wizardV2.conflict.theirs')}</dt>
                <dd data-testid="conflict-theirs" className="font-medium text-foreground">
                  {conflict.theirs.length ? list(conflict.theirs) : t('pipelines.wizardV2.conflict.otherSettings')}
                </dd>
              </dl>
              {overlap.length > 0 && conflict.mine.length > 0 && (
                <p data-testid="conflict-overlap" className="text-xs text-warning">
                  {t('pipelines.wizardV2.conflict.overlap', { sections: list(overlap) })}
                </p>
              )}
            </div>
          </AlertDialogDescription>
        </AlertDialogHeader>
        <AlertDialogFooter className="gap-2 sm:flex-wrap sm:gap-2 sm:space-x-0">
          <AlertDialogCancel disabled={busy}>{t('pipelines.wizardV2.conflict.later')}</AlertDialogCancel>
          <Button variant="outline" disabled={busy} onClick={onReload}>
            {t('pipelines.wizardV2.conflict.reload')}
          </Button>
          {conflict.mine.length > 0 && (
            <Button disabled={busy} onClick={() => void apply()}>
              {busy && <Loader2 className="mr-1.5 h-4 w-4 animate-spin" />}
              {t('pipelines.wizardV2.conflict.apply')}
            </Button>
          )}
        </AlertDialogFooter>
      </AlertDialogContent>
    </AlertDialog>
  );
}
