// Dialog Lưu query (create mới) — đơn giản: name + visibility.
// Update version đã làm tự động ở backend khi user PUT cùng id.
import { useEffect, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { toast } from 'sonner';
import { toastApiError } from '@/lib/apiError';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { useCreateSavedQuery, useUpdateSavedQuery } from '@/hooks/useQuery';
import type { SavedQueryVisibility } from '@/types/query';

interface Props {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  sql: string;
  /** The saved query this tab was opened from — Save offers to UPDATE it
   *  (it could only create a new one, so edits could never be saved back). */
  existing?: { id: string; name: string } | null;
  /** Called after a successful save with the saved query's id + name. */
  onSaved?: (saved: { id: string; name: string; sql: string }) => void;
}

export default function SaveQueryDialog({ open, onOpenChange, sql, existing, onSaved }: Props) {
  const { t } = useTranslation();
  const [name, setName] = useState('');
  const [visibility, setVisibility] = useState<SavedQueryVisibility>('private');
  const [asNew, setAsNew] = useState(false);
  const create = useCreateSavedQuery();
  const update = useUpdateSavedQuery();
  useEffect(() => {
    if (open) {
      setAsNew(false);
      setName(existing?.name ?? '');
    }
  }, [open, existing?.id, existing?.name]);
  const updating = !!existing && !asNew;

  const submit = async () => {
    if (!name.trim()) {
      toast.error(t('workspace.saveQuery.nameRequired'));
      return;
    }
    try {
      const saved = updating
        ? await update.mutateAsync({ id: existing!.id, payload: { name: name.trim(), sql_text: sql } })
        : await create.mutateAsync({ name: name.trim(), sql_text: sql, visibility });
      toast.success(updating ? t('workspace.saveQuery.updated', 'Đã cập nhật truy vấn') : t('workspace.saveQuery.saved'));
      onSaved?.({ id: saved.id, name: saved.name, sql });
      setName('');
      onOpenChange(false);
    } catch (e: unknown) {
      toastApiError(e, t('workspace.saveQuery.saveFailed'));
    }
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="sm:max-w-md">
        <DialogHeader>
          <DialogTitle>{t('workspace.saveQuery.title')}</DialogTitle>
          <DialogDescription>
            {t('workspace.saveQuery.description')}
          </DialogDescription>
        </DialogHeader>
        <div className="space-y-3">
          {existing && (
            <label className="flex items-center gap-2 text-sm">
              <input
                type="checkbox"
                checked={asNew}
                onChange={(e) => setAsNew(e.target.checked)}
                className="h-4 w-4 rounded border-input"
              />
              {t('workspace.saveQuery.saveAsNew', 'Lưu thành truy vấn mới (không ghi đè "{{name}}")', { name: existing.name })}
            </label>
          )}
          <div className="space-y-1">
            <Label htmlFor="sq-name">{t('workspace.saveQuery.nameLabel')}</Label>
            <Input
              id="sq-name"
              value={name}
              onChange={(e) => setName(e.target.value)}
              placeholder={t('workspace.saveQuery.namePlaceholder')}
              autoFocus
            />
          </div>
          <div className="space-y-1">
            <Label>{t('workspace.saveQuery.visibilityLabel')}</Label>
            <Select value={visibility} onValueChange={(v) => setVisibility(v as SavedQueryVisibility)}>
              <SelectTrigger>
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value="private">{t('workspace.saveQuery.visibilityPrivate')}</SelectItem>
                <SelectItem value="shared">{t('workspace.saveQuery.visibilityShared')}</SelectItem>
              </SelectContent>
            </Select>
          </div>
        </div>
        <DialogFooter>
          <Button variant="outline" onClick={() => onOpenChange(false)}>
            {t('workspace.saveQuery.cancel')}
          </Button>
          <Button onClick={() => void submit()} disabled={create.isPending || update.isPending}>
            {create.isPending || update.isPending
              ? t('workspace.saveQuery.saving')
              : updating
                ? t('workspace.saveQuery.update', 'Cập nhật')
                : t('workspace.saveQuery.save')}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
