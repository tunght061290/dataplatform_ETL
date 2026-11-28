import { useEffect, useMemo, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { toast } from 'sonner';
import { useQueryClient } from '@tanstack/react-query';
import {
  AlertTriangle,
  Database,
  Loader2,
  MoreVertical,
  RefreshCw,
} from 'lucide-react';
import { formatDistanceToNow } from 'date-fns';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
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
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import {
  useCatalogRuns,
  useCatalogSchemas,
  useTriggerCatalogRefresh,
} from '@/hooks/useCatalog';
import { useConnection } from '@/hooks/useConnections';
import type { CatalogCrawlRun } from '@/types/catalog';
import { toastApiError } from '@/lib/apiError';

interface Props {
  connectionId: string;
  // Hours threshold to show "stale" warning. Default 24h. Crawl is NEVER
  // triggered automatically — only schedule (6h/nightly) + explicit user click.
  staleHours?: number;
}

// [D-038 / 2026-06-17] CatalogStatusWidget — reusable inline panel showing:
//   "1,234 tables · last crawled 2h ago" + kebab menu (Quét lại) + stale warn.
//
// [2026-06-17] Bỏ auto-trigger crawl khi mount (root cause "wizard quay lâu" +
// touch nguồn nặng mỗi lần đổi connection). Cache cũ vẫn dùng được; user thấy
// stale badge + bấm Quét lại với consent rõ ràng. Heavy source (auto_crawl_-
// disabled=true) phải qua confirm dialog trước khi crawl.
//
// Auto-refresh path: background schedule (6h cho nguồn nhẹ, 20:00 cho heavy)
// + post test_connection (1 lần khi tạo connection). Wizard chỉ ĐỌC cache.
export default function CatalogStatusWidget({
  connectionId,
  staleHours = 24,
}: Props) {
  const { t } = useTranslation();
  const qc = useQueryClient();
  const trigger = useTriggerCatalogRefresh();
  const schemasQ = useCatalogSchemas(connectionId);
  const connQ = useConnection(connectionId);
  const [confirmOpen, setConfirmOpen] = useState(false);

  // Adaptive poll: 1s khi đang `active` (cắt 0–2s lag detect cuối job), 3s
  // khi idle. React Query gọi function này mỗi tick + sau mỗi data update,
  // nên status đổi active→idle thì interval tự dãn về 3s ngay.
  const runsQ = useCatalogRuns(connectionId, {
    refetchInterval: (q) => {
      // Poll fast only while a crawl runs; idle it was a request every 3 s
      // forever per open widget. 60 s idle still picks up a scheduled crawl.
      const s = q.state.data?.items?.[0]?.status;
      return s === 'pending' || s === 'running' ? 1000 : 60_000;
    },
  });

  const total = schemasQ.data?.cache_total ?? 0;
  const latest: CatalogCrawlRun | undefined = runsQ.data?.items?.[0];
  const active =
    !!latest && (latest.status === 'pending' || latest.status === 'running');
  const lastTs =
    latest?.finished_at ?? latest?.started_at ?? latest?.created_at ?? null;
  const isHeavy = connQ.data?.crawl_filter?.auto_crawl_disabled === true;

  const { lastLabel, isStale } = useMemo(() => {
    if (!lastTs) {
      return {
        lastLabel: t('catalog.widget.neverCrawled'),
        isStale: total === 0,
      };
    }
    const d = new Date(lastTs);
    const diffH = (Date.now() - d.getTime()) / 36e5;
    return {
      lastLabel: t('catalog.widget.lastCrawled', {
        rel: formatDistanceToNow(d, { addSuffix: true }),
      }),
      isStale: diffH > staleHours,
    };
  }, [lastTs, total, staleHours, t]);

  // ── Invalidate schemas/tables khi run vừa kết thúc ───────────────────────
  // Hook `useTriggerCatalogRefresh.onSuccess` chỉ invalidate `runs`; nếu không
  // refresh schemas+tables thì cache_total + bảng giữ giá trị cũ (gây 37 vs 88).
  // Watcher chạy đúng 1 lần per (run-id, status) transition.
  const lastSeenRef = useRef<string | null>(null);
  useEffect(() => {
    if (!latest) return;
    const key = `${latest.id}:${latest.status}`;
    if (lastSeenRef.current === key) return;
    lastSeenRef.current = key;
    if (latest.status === 'success' || latest.status === 'failed') {
      qc.invalidateQueries({ queryKey: ['catalog', connectionId, 'schemas'] });
      qc.invalidateQueries({ queryKey: ['catalog', connectionId, 'tables'] });
    }
  }, [latest, qc, connectionId]);

  const doRefresh = async () => {
    try {
      const res = await trigger.mutateAsync(connectionId);
      if (res.status === 'failed') {
        toast.error(res.error_message || t('errors.serverError'));
      } else {
        toast.success(t('catalog.refreshTriggered'));
      }
      // Pick the new run up now (idle polling is slow).
      void runsQ.refetch();
    } catch (e: unknown) {
      toastApiError(e, t('catalog.refreshFailed', 'Refresh catalog thất bại'));
    }
  };

  const onManualRefresh = () => {
    if (isHeavy) {
      setConfirmOpen(true);
    } else {
      void doRefresh();
    }
  };

  const onConfirmHeavy = async () => {
    await doRefresh();
    setConfirmOpen(false);
  };

  const busy = active || trigger.isPending;

  return (
    <div className="rounded-md border bg-muted/30 p-3 space-y-2">
      <div className="flex items-center gap-2 flex-wrap">
        <Database className="h-4 w-4 text-muted-foreground" />
        <span className="text-sm font-medium">
          {t('catalog.widget.tableCount', { count: total })}
        </span>
        <span className="text-xs text-muted-foreground">·</span>
        <span className="text-xs text-muted-foreground">{lastLabel}</span>
        {isHeavy && (
          <Badge variant="outline" className="text-[10px] uppercase tracking-wide">
            {t('catalog.widget.heavy', 'Nguồn nặng')}
          </Badge>
        )}
        {busy && (
          <Badge variant="secondary" className="gap-1">
            <Loader2 className="h-3 w-3 animate-spin" />
            {t(`catalog.status.${latest?.status ?? 'pending'}`)}
          </Badge>
        )}
        <div className="ml-auto">
          <DropdownMenu>
            <DropdownMenuTrigger asChild>
              <Button
                size="icon"
                variant="ghost"
                className="h-7 w-7"
                aria-label={t('catalog.refresh')}
              >
                <MoreVertical className="h-4 w-4" />
              </Button>
            </DropdownMenuTrigger>
            <DropdownMenuContent align="end" className="w-48">
              <DropdownMenuItem disabled={busy} onClick={onManualRefresh}>
                <RefreshCw className="mr-2 h-4 w-4" />
                {t('catalog.refresh')}
              </DropdownMenuItem>
            </DropdownMenuContent>
          </DropdownMenu>
        </div>
      </div>

      {/* Empty state: chưa từng crawl → CTA explicit, không tự fire. */}
      {total === 0 && !busy && !schemasQ.isLoading && (
        <div className="flex items-center justify-between gap-2 rounded-md border border-dashed bg-background/60 px-3 py-2">
          <div className="text-xs text-muted-foreground">
            {t(
              'catalog.widget.emptyHint',
              'Chưa có dữ liệu catalog. Quét lần đầu sẽ đọc danh sách bảng từ nguồn.',
            )}
          </div>
          <Button size="sm" variant="default" disabled={busy} onClick={onManualRefresh}>
            <RefreshCw className="mr-2 h-3.5 w-3.5" />
            {t('catalog.widget.firstCrawl', 'Quét lần đầu')}
          </Button>
        </div>
      )}

      {isStale && total > 0 && !busy && (
        <div className="flex items-start gap-2 rounded-md border border-warning/40 bg-warning/10 px-2 py-1.5 text-xs text-warning">
          <AlertTriangle className="h-3.5 w-3.5 mt-0.5 shrink-0" />
          <span>{t('catalog.widget.stale', { hours: staleHours })}</span>
        </div>
      )}

      <AlertDialog open={confirmOpen} onOpenChange={setConfirmOpen}>
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>
              {t('catalog.widget.heavyConfirmTitle', 'Quét nguồn nặng?')}
            </AlertDialogTitle>
            <AlertDialogDescription>
              {t(
                'catalog.widget.heavyConfirmDesc',
                'Nguồn này có lượng bảng rất lớn. Quét tay sẽ đọc metadata trực tiếp từ DB và có thể ảnh hưởng performance vài phút. Schedule tự động chạy off-peak lúc 20:00 hằng ngày — bạn có thể đợi nếu không cần ngay.',
              )}
            </AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel disabled={trigger.isPending}>{t('common.cancel')}</AlertDialogCancel>
            <AlertDialogAction
              disabled={trigger.isPending}
              onClick={(e) => {
                e.preventDefault();
                void onConfirmHeavy();
              }}
            >
              {trigger.isPending && <Loader2 className="mr-1.5 h-3.5 w-3.5 animate-spin" />}
              {t('catalog.widget.heavyConfirmAction', 'Quét ngay')}
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
    </div>
  );
}
