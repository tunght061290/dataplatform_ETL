// Dialog hiển thị History & Saved trong 2 tab.
// User chọn 1 item → load SQL vào tab editor hiện tại.
import { useEffect, useState } from 'react';
import { Link } from 'react-router-dom';
import { useTranslation } from 'react-i18next';
import { format } from 'date-fns';
import { CheckCircle2, Clock, FileText, Trash2, XCircle, Loader2 } from 'lucide-react';
import { toast } from 'sonner';
import { toastApiError } from '@/lib/apiError';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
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
import { Button } from '@/components/ui/button';
import { Badge } from '@/components/ui/badge';
import { ScrollArea } from '@/components/ui/scroll-area';
import { Separator } from '@/components/ui/separator';
import { Skeleton } from '@/components/ui/skeleton';
import { EmptyState } from '@/components/ui/empty-state';
import { useAuthStore } from '@/stores/authStore';
import {
  useDeleteSavedQuery,
  useQueryHistory,
  useSavedQueries,
} from '@/hooks/useQuery';

type Tab = 'history' | 'saved';

interface Props {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  initialTab?: Tab;
  onLoadSql: (sql: string) => void;
}

export default function HistorySavedDialog({ open, onOpenChange, initialTab = 'history', onLoadSql }: Props) {
  const { t } = useTranslation();
  const [tab, setTab] = useState<Tab>(initialTab);
  // Open on the requested tab every time (it kept whichever tab was last used).
  useEffect(() => {
    if (open) setTab(initialTab);
  }, [open, initialTab]);
  const [pendingDelete, setPendingDelete] = useState<{ id: string; name: string } | null>(null);
  const history = useQueryHistory(1, 50);
  const saved = useSavedQueries(1, 50);
  const del = useDeleteSavedQuery();
  const myId = useAuthStore((s) => s.user?.id);

  const load = (sql: string) => {
    onLoadSql(sql);
    onOpenChange(false);
  };

  const doDelete = async () => {
    if (!pendingDelete) return;
    try {
      await del.mutateAsync(pendingDelete.id);
      toast.success(t('workspace.historySaved.deleted'));
    } catch (e: unknown) {
      toastApiError(e, t('workspace.historySaved.deleteFailed'));
    } finally {
      setPendingDelete(null);
    }
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="sm:max-w-3xl">
        <DialogHeader>
          <DialogTitle>{t('workspace.historySaved.title')}</DialogTitle>
          <DialogDescription>
            {t('workspace.historySaved.description')}
          </DialogDescription>
        </DialogHeader>

        <div className="flex gap-2 border-b">
          <button
            type="button"
            onClick={() => setTab('history')}
            className={`-mb-px border-b-2 px-3 py-1.5 text-sm ${
              tab === 'history' ? 'border-primary text-primary' : 'border-transparent text-muted-foreground'
            }`}
          >
            {t('workspace.historySaved.historyTab', { count: history.data?.total ?? 0 })}
          </button>
          <button
            type="button"
            onClick={() => setTab('saved')}
            className={`-mb-px border-b-2 px-3 py-1.5 text-sm ${
              tab === 'saved' ? 'border-primary text-primary' : 'border-transparent text-muted-foreground'
            }`}
          >
            {t('workspace.historySaved.savedTab', { count: saved.data?.total ?? 0 })}
          </button>
        </div>

        <ScrollArea className="h-[60vh]">
          {tab === 'history' && (
            <ul className="divide-y">
              {history.isPending && (
                <li className="space-y-2 p-3">
                  <Skeleton className="h-4 w-3/4" />
                  <Skeleton className="h-4 w-1/2" />
                  <Skeleton className="h-4 w-2/3" />
                </li>
              )}
              {history.data?.items.length === 0 && (
                <li className="p-0">
                  <EmptyState
                    size="sm"
                    icon={Clock}
                    title={t('workspace.historySaved.emptyHistoryTitle')}
                    description={t('workspace.historySaved.emptyHistoryDesc')}
                  />
                </li>
              )}
              {history.data?.items.map((h) => (
                <li key={h.id} className="cursor-pointer p-3 hover:bg-accent" onClick={() => load(h.sql_text)}>
                  <div className="flex items-center gap-2 text-xs text-muted-foreground">
                    {h.status === 'success' ? (
                      <CheckCircle2 className="h-3.5 w-3.5 text-emerald-600" />
                    ) : (
                      <XCircle className="h-3.5 w-3.5 text-destructive" />
                    )}
                    <span>{format(new Date(h.created_at), 'yyyy-MM-dd HH:mm:ss')}</span>
                    {h.row_count != null && <span>• {h.row_count} rows</span>}
                    {h.duration_ms != null && <span>• {h.duration_ms}ms</span>}
                    {h.tables_accessed && h.tables_accessed.length > 0 && (
                      <span>• {h.tables_accessed.join(', ')}</span>
                    )}
                  </div>
                  <pre className="mt-1 line-clamp-3 whitespace-pre-wrap text-xs">{h.sql_text}</pre>
                  {h.error_message && (
                    <div className="mt-1 text-xs text-destructive">{h.error_message}</div>
                  )}
                </li>
              ))}
            </ul>
          )}

          {tab === 'saved' && (
            <ul className="divide-y">
              {saved.isPending && (
                <li className="space-y-2 p-3">
                  <Skeleton className="h-4 w-3/4" />
                  <Skeleton className="h-4 w-1/2" />
                </li>
              )}
              {saved.data?.items.length === 0 && (
                <li className="p-0">
                  <EmptyState
                    size="sm"
                    icon={FileText}
                    title={t('workspace.historySaved.emptySavedTitle')}
                    description={t('workspace.historySaved.emptySavedDesc')}
                  />
                </li>
              )}
              {saved.data?.items.map((sq) => {
                const mine = sq.user_id === myId;
                return (
                  <li key={sq.id} className="p-3 hover:bg-accent">
                    <div className="flex items-center justify-between gap-2">
                      <button
                        type="button"
                        onClick={() => load(sq.sql_text)}
                        className="flex-1 text-left"
                      >
                        <div className="flex items-center gap-2">
                          <span className="font-medium">{sq.name}</span>
                          <Badge variant="outline" className="text-[10px]">v{sq.version}</Badge>
                          <Badge variant={sq.visibility === 'shared' ? 'default' : 'secondary'} className="text-[10px]">
                            {sq.visibility}
                          </Badge>
                          {!mine && (
                            <Badge variant="outline" className="text-[10px]">
                              {t('workspace.historySaved.otherUser')}
                            </Badge>
                          )}
                        </div>
                        {sq.description && (
                          <div className="text-xs text-muted-foreground">{sq.description}</div>
                        )}
                        <pre className="mt-1 line-clamp-2 whitespace-pre-wrap text-xs">{sq.sql_text}</pre>
                      </button>
                      {mine && (
                        <Button
                          variant="ghost"
                          size="icon"
                          className="h-7 w-7 text-destructive"
                          onClick={() => setPendingDelete({ id: sq.id, name: sq.name })}
                          aria-label={t('workspace.historySaved.delete')}
                        >
                          <Trash2 className="h-3.5 w-3.5" />
                        </Button>
                      )}
                    </div>
                    <Separator className="mt-2" />
                  </li>
                );
              })}
            </ul>
          )}
        </ScrollArea>
        <div className="border-t pt-2 text-right">
          {/* The full, searchable history page had no entry point. */}
          <Link
            to="/workspace/history"
            onClick={() => onOpenChange(false)}
            className="text-xs text-primary hover:underline"
          >
            {t('workspace.historySaved.openFullHistory', 'Xem toàn bộ lịch sử →')}
          </Link>
        </div>
      </DialogContent>

      <AlertDialog
        open={pendingDelete !== null}
        onOpenChange={(o) => !o && setPendingDelete(null)}
      >
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>{t('workspace.historySaved.confirmDeleteTitle')}</AlertDialogTitle>
            <AlertDialogDescription>
              <strong>"{pendingDelete?.name}"</strong> — {t('workspace.historySaved.confirmDeleteDesc')}
            </AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel>{t('workspace.historySaved.cancel')}</AlertDialogCancel>
            <AlertDialogAction
              onClick={(e) => {
                e.preventDefault();
                void doDelete();
              }}
              disabled={del.isPending}
              className="bg-destructive text-destructive-foreground hover:bg-destructive/90"
            >
              {del.isPending && <Loader2 className="mr-2 h-4 w-4 animate-spin" />}
              {t('workspace.historySaved.delete')}
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
    </Dialog>
  );
}
