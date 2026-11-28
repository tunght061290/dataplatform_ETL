// S5 — Query History DOCKED panel (Snowsight pattern).
//
// Dock ở dưới Results panel, có 2 tab: "Current file" / "All files".
// - Current file: lọc history theo SQL khớp với SQL của tab hiện tại
//   (heuristic — vì backend không track file_id). Match bằng substring đầu 60
//   ký tự normalize whitespace.
// - All files: toàn bộ history của user
//
// Khi `open=false` chỉ render thanh header thu nhỏ để user mở lại.
import { useMemo, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { format } from 'date-fns';
import {
  CheckCircle2,
  ChevronDown,
  ChevronUp,
  Clock,
  Copy,
  Play,
  XCircle,
} from 'lucide-react';
import { toast } from 'sonner';
import { Button } from '@/components/ui/button';
import { ScrollArea } from '@/components/ui/scroll-area';
import { Skeleton } from '@/components/ui/skeleton';
import { cn, safeClipboardWrite } from '@/lib/utils';
import { useQueryHistory } from '@/hooks/useQuery';

interface Props {
  open: boolean;
  onToggle: () => void;
  /** SQL của tab hiện tại — dùng để filter "Current file" */
  currentSql: string;
  /** Load SQL vào editor */
  onLoadSql: (sql: string) => void;
}

type Tab = 'current' | 'all';

/** Normalize SQL để so sánh "thuộc cùng file": lowercase, gộp whitespace. */
function normalizeForMatch(sql: string): string {
  return sql.trim().toLowerCase().replace(/\s+/g, ' ').slice(0, 80);
}

export default function QueryHistoryDock({ open, onToggle, currentSql, onLoadSql }: Props) {
  const { t } = useTranslation();
  const [tab, setTab] = useState<Tab>('current');
  // Chỉ fetch khi mở để tiết kiệm. Khi đóng → React Query disabled.
  const history = useQueryHistory(1, 50);

  const items = useMemo(
    () => history.data?.items ?? [],
    [history.data?.items],
  );

  const filtered = useMemo(() => {
    if (tab === 'all') return items;
    const target = normalizeForMatch(currentSql);
    if (!target) return items;
    // Substring 2-way: hit nếu hist nằm trong current HOẶC current nằm trong hist
    return items.filter((it) => {
      const n = normalizeForMatch(it.sql_text);
      return n && (n.includes(target) || target.includes(n));
    });
  }, [items, tab, currentSql]);

  // Closed state: 1 thanh header thu nhỏ
  if (!open) {
    return (
      <button
        type="button"
        onClick={onToggle}
        className="flex w-full items-center gap-2 border-t bg-muted/40 px-3 py-1.5 text-xs hover:bg-muted/60 transition-colors"
      >
        <Clock className="h-3.5 w-3.5" />
        <span className="font-medium">Query History</span>
        <span className="text-muted-foreground">
          {items.length > 0 ? t('workspace.historyDock.recentCount', { count: items.length }) : t('workspace.historyDock.clickToOpen')}
        </span>
        <ChevronUp className="ml-auto h-3.5 w-3.5" />
      </button>
    );
  }

  return (
    <div className="flex h-full flex-col border-t bg-card">
      {/* Header với tabs */}
      <div className="flex shrink-0 items-center gap-2 border-b bg-muted/30 px-2 py-1">
        <Clock className="h-3.5 w-3.5" />
        <span className="text-xs font-medium">Query History</span>
        <div className="ml-2 flex items-center gap-1">
          <button
            type="button"
            onClick={() => setTab('current')}
            className={cn(
              'rounded px-2 py-0.5 text-[11px]',
              tab === 'current'
                ? 'bg-background border'
                : 'text-muted-foreground hover:bg-muted',
            )}
          >
            {t('workspace.historyDock.currentFile')}
          </button>
          <button
            type="button"
            onClick={() => setTab('all')}
            className={cn(
              'rounded px-2 py-0.5 text-[11px]',
              tab === 'all' ? 'bg-background border' : 'text-muted-foreground hover:bg-muted',
            )}
          >
            {t('workspace.historyDock.allFiles', { count: items.length })}
          </button>
        </div>
        <Button
          variant="ghost"
          size="icon"
          className="ml-auto h-6 w-6"
          onClick={onToggle}
          aria-label={t('workspace.historyDock.closeHistory')}
        >
          <ChevronDown className="h-3.5 w-3.5" />
        </Button>
      </div>

      {/* List */}
      <ScrollArea className="flex-1">
        {history.isPending ? (
          <div className="space-y-2 p-2">
            <Skeleton className="h-4 w-3/4" />
            <Skeleton className="h-4 w-2/3" />
            <Skeleton className="h-4 w-1/2" />
          </div>
        ) : filtered.length === 0 ? (
          <div className="p-3 text-xs text-muted-foreground">
            {tab === 'current'
              ? t('workspace.historyDock.noMatchCurrent')
              : t('workspace.historyDock.noHistory')}
          </div>
        ) : (
          <table className="w-full text-xs">
            <thead className="sticky top-0 z-10 bg-muted/80 backdrop-blur">
              <tr>
                <th className="border-b px-2 py-1 text-left w-6"></th>
                <th className="border-b px-2 py-1 text-left w-40">{t('workspace.historyDock.colTime')}</th>
                <th className="border-b px-2 py-1 text-right w-20">Duration</th>
                <th className="border-b px-2 py-1 text-right w-16">Rows</th>
                <th className="border-b px-2 py-1 text-left">SQL</th>
                <th className="border-b px-2 py-1 text-left w-20">Actions</th>
              </tr>
            </thead>
            <tbody>
              {filtered.map((h) => (
                <tr key={h.id} className="hover:bg-accent/40">
                  <td className="border-b px-2 py-1">
                    {h.status === 'success' ? (
                      <CheckCircle2 className="h-3.5 w-3.5 text-emerald-600" />
                    ) : (
                      <XCircle className="h-3.5 w-3.5 text-destructive" />
                    )}
                  </td>
                  <td className="border-b px-2 py-1 tabular-nums text-muted-foreground">
                    {format(new Date(h.created_at), 'yyyy-MM-dd HH:mm:ss')}
                  </td>
                  <td className="border-b px-2 py-1 tabular-nums text-right">
                    {h.duration_ms != null ? `${h.duration_ms}ms` : '—'}
                  </td>
                  <td className="border-b px-2 py-1 tabular-nums text-right">
                    {h.row_count != null ? h.row_count.toLocaleString() : '—'}
                  </td>
                  <td className="border-b px-2 py-1">
                    <span className="line-clamp-1 font-mono">{h.sql_text}</span>
                  </td>
                  <td className="border-b px-2 py-1">
                    <div className="flex items-center gap-0.5">
                      <Button
                        variant="ghost"
                        size="icon"
                        className="h-6 w-6"
                        onClick={() => onLoadSql(h.sql_text)}
                        title={t('workspace.historyDock.loadToEditor')} aria-label={t('workspace.historyDock.loadToEditor')}
                      >
                        <Play className="h-3 w-3" />
                      </Button>
                      <Button
                        variant="ghost"
                        size="icon"
                        className="h-6 w-6"
                        onClick={async () => {
                          if (await safeClipboardWrite(h.sql_text)) {
                            toast.success(t('workspace.historyDock.sqlCopied'));
                          } else {
                            toast.error(t('common.copyFailed', 'Không sao chép được'));
                          }
                        }}
                        title={t('workspace.historyDock.copySql')} aria-label={t('workspace.historyDock.copySql')}
                      >
                        <Copy className="h-3 w-3" />
                      </Button>
                    </div>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </ScrollArea>
    </div>
  );
}
