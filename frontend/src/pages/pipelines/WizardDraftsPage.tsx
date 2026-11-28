// K-7 — Wizard drafts inbox. Resumable in-progress pipeline wizard sessions.
//
// Drafts live in localStorage (lib/wizardDraft.ts). This page is a thin
// reader: list, resume, delete. The wizard itself owns autosave + cleanup
// on successful deploy.
//
// Resume flow: clicking Resume navigates to /pipelines?resumeDraft={id}.
// IngestionList sees the query param and opens PipelineWizardV2 with
// `draftId={id}` so the wizard hydrates from the snapshot.
import { useCallback, useEffect, useMemo, useState } from 'react';
import { Link, useNavigate } from 'react-router-dom';
import { useTranslation } from 'react-i18next';
import { ArrowLeft, FileText, Play, Trash2 } from 'lucide-react';
import { formatDistanceToNow } from 'date-fns';
import { vi, enUS } from 'date-fns/locale';
import { Button } from '@/components/ui/button';
import { Card, CardContent } from '@/components/ui/card';
import { Badge } from '@/components/ui/badge';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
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
import {
  deleteDraft,
  listDrafts,
  type WizardDraftRecord,
} from '@/lib/wizardDraft';
import { useUIStore } from '@/stores/uiStore';
import { formatAppDateTime } from '@/lib/formatters';

const TOTAL_STEPS = 4; // mirror WIZARD_V2_TOTAL_STEPS — kept as a local const
// instead of importing from the wizard module to avoid pulling its full
// dependency graph into this lightweight page.

export default function WizardDraftsPage() {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const locale = useUIStore((s) => s.locale);
  const dateLocale = locale === 'vi' ? vi : enUS;
  const [drafts, setDrafts] = useState<WizardDraftRecord[]>([]);
  const [confirmDelete, setConfirmDelete] = useState<WizardDraftRecord | null>(null);

  // localStorage doesn't fire `storage` events for same-tab writes, so we
  // re-read on mount + on visibilitychange. The wizard saves every 1.5s
  // while open, so this page just needs a fresh read each time the user
  // navigates here.
  const refresh = useCallback(() => setDrafts(listDrafts()), []);
  useEffect(() => {
    refresh();
    const onVis = () => {
      if (document.visibilityState === 'visible') refresh();
    };
    document.addEventListener('visibilitychange', onVis);
    return () => document.removeEventListener('visibilitychange', onVis);
  }, [refresh]);

  const onResume = (id: string) => {
    navigate(`/pipelines?resumeDraft=${encodeURIComponent(id)}`);
  };

  const onDelete = (rec: WizardDraftRecord) => setConfirmDelete(rec);
  const onConfirmDelete = () => {
    if (!confirmDelete) return;
    deleteDraft(confirmDelete.meta.id);
    setConfirmDelete(null);
    refresh();
  };

  const headerCount = useMemo(() => drafts.length, [drafts]);

  return (
    <div className="space-y-4">
      <div className="flex items-center justify-between flex-wrap gap-3">
        <div className="flex items-center gap-3">
          <Button asChild variant="ghost" size="icon">
            <Link to="/pipelines" aria-label={t('common.back', 'Quay lại')}>
              <ArrowLeft className="h-4 w-4" />
            </Link>
          </Button>
          <div>
            <h1 className="text-2xl font-semibold">
              {t('pipelines.drafts.title', 'Nháp pipeline')}
            </h1>
            <p className="text-sm text-muted-foreground">
              {t(
                'pipelines.drafts.subtitle',
                'Wizard đang dang dở (lưu cục bộ trên trình duyệt, tự xóa sau 30 ngày)',
              )}
            </p>
          </div>
        </div>
        <Badge variant="secondary" className="text-xs">
          {t('pipelines.drafts.count', '{{count}} nháp', { count: headerCount })}
        </Badge>
      </div>

      <Card>
        <CardContent className="p-0">
          {drafts.length === 0 ? (
            <div className="flex flex-col items-center justify-center py-16 text-center">
              <FileText className="h-10 w-10 text-muted-foreground/40 mb-3" />
              <p className="text-sm text-muted-foreground">
                {t('pipelines.drafts.empty', 'Chưa có nháp nào.')}
              </p>
              <p className="text-xs text-muted-foreground mt-1 max-w-md">
                {t(
                  'pipelines.drafts.emptyHint',
                  'Khi mở wizard tạo pipeline và đóng dở, hệ thống sẽ tự lưu trạng thái vào đây để bạn tiếp tục.',
                )}
              </p>
            </div>
          ) : (
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>{t('pipelines.drafts.colName', 'Tên')}</TableHead>
                  <TableHead className="w-32">
                    {t('pipelines.drafts.colStep', 'Bước')}
                  </TableHead>
                  <TableHead className="w-32">
                    {t('pipelines.drafts.colTables', 'Bảng')}
                  </TableHead>
                  <TableHead className="w-44">
                    {t('pipelines.drafts.colUpdated', 'Cập nhật')}
                  </TableHead>
                  <TableHead className="w-32 text-right">
                    {t('common.actions', 'Hành động')}
                  </TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {drafts.map((d) => {
                  const tableCount =
                    d.payload.table_mode === 'explicit'
                      ? d.payload.selected.length
                      : d.payload.selector.pattern
                        ? -1 // pattern mode — count unknown until expansion
                        : 0;
                  return (
                    <TableRow key={d.meta.id} className="hover:bg-muted/40">
                      <TableCell>
                        <button
                          type="button"
                          className="text-left font-medium hover:underline"
                          onClick={() => onResume(d.meta.id)}
                        >
                          {d.meta.name.trim() ||
                            t('pipelines.drafts.untitled', '(Chưa đặt tên)')}
                        </button>
                      </TableCell>
                      <TableCell>
                        <Badge variant="outline" className="text-xs">
                          {Math.min(d.payload.step + 1, TOTAL_STEPS)} / {TOTAL_STEPS}
                        </Badge>
                      </TableCell>
                      <TableCell className="text-xs">
                        {tableCount < 0
                          ? t('pipelines.drafts.tablesByPattern', 'Theo mẫu tên bảng')
                          : tableCount === 0
                            ? '—'
                            : tableCount}
                      </TableCell>
                      <TableCell className="text-xs">
                        <div>
                          {formatDistanceToNow(new Date(d.meta.updated_at), {
                            addSuffix: true,
                            locale: dateLocale,
                          })}
                        </div>
                        <div className="text-muted-foreground">
                          {formatAppDateTime(d.meta.updated_at)}
                        </div>
                      </TableCell>
                      <TableCell className="text-right">
                        <div className="flex items-center justify-end gap-1">
                          <Button
                            variant="ghost"
                            size="sm"
                            onClick={() => onResume(d.meta.id)}
                          >
                            <Play className="h-3.5 w-3.5 mr-1" />
                            {t('pipelines.drafts.resume', 'Tiếp tục')}
                          </Button>
                          <Button
                            variant="ghost"
                            size="icon"
                            className="text-destructive hover:text-destructive"
                            onClick={() => onDelete(d)}
                            aria-label={t('common.delete', 'Xóa')}
                          >
                            <Trash2 className="h-3.5 w-3.5" />
                          </Button>
                        </div>
                      </TableCell>
                    </TableRow>
                  );
                })}
              </TableBody>
            </Table>
          )}
        </CardContent>
      </Card>

      <AlertDialog
        open={!!confirmDelete}
        onOpenChange={(o) => !o && setConfirmDelete(null)}
      >
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>
              {t('pipelines.drafts.confirmTitle', 'Xóa nháp này?')}
            </AlertDialogTitle>
            <AlertDialogDescription>
              {t(
                'pipelines.drafts.confirmBody',
                'Bạn sẽ không thể khôi phục trạng thái wizard đã lưu.',
              )}
            </AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel>
              {t('common.cancel', 'Hủy')}
            </AlertDialogCancel>
            <AlertDialogAction
              onClick={onConfirmDelete}
              className="bg-destructive hover:bg-destructive/90"
            >
              {t('common.delete', 'Xóa')}
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
    </div>
  );
}
