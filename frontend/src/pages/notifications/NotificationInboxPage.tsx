// NotificationInboxPage — full inbox list with filters + pagination.
import { useRef, useState } from 'react';
import GuidanceLightbulb from '@/guidance/GuidanceLightbulb';
import { Link } from 'react-router-dom';
import { useTranslation } from 'react-i18next';
import { useQueryClient } from '@tanstack/react-query';
import { toast } from 'sonner';
import { formatDistanceToNow } from 'date-fns';
import { vi, enUS } from 'date-fns/locale';
import { CheckCheck, Inbox, Trash2 } from 'lucide-react';
import {
  Card,
  CardContent,
  CardHeader,
  CardTitle,
} from '@/components/ui/card';
import { Button } from '@/components/ui/button';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { Switch } from '@/components/ui/switch';
import { Label } from '@/components/ui/label';
import { Skeleton } from '@/components/ui/skeleton';
import { EmptyState } from '@/components/ui/empty-state';
import {
  useDismiss,
  useInbox,
  useMarkAllRead,
  useMarkRead,
} from '@/hooks/useNotifications';
import { useUIStore } from '@/stores/uiStore';
import { EventTypeBadge } from '@/components/notifications/EventTypeBadge';
import { tryInterceptInlineKind } from '@/components/notifications/NotificationBell';
import { useAddNewTablesStore } from '@/stores/addNewTablesStore';
import { useSchemaChangeReviewStore } from '@/stores/schemaChangeReviewStore';
import { QueryErrorState } from '@/components/common/QueryErrorState';

/* [M9-C2 audit round 3] Severity chip color map — critical/error/warning/info */
const SEVERITY_CHIP_STYLES: Record<string, string> = {
  critical: 'bg-red-100 text-red-800 dark:bg-red-900/40 dark:text-red-300',
  error: 'bg-orange-100 text-orange-800 dark:bg-orange-900/40 dark:text-orange-300',
  warning: 'bg-yellow-100 text-yellow-800 dark:bg-yellow-900/40 dark:text-yellow-300',
  info: 'bg-blue-100 text-blue-700 dark:bg-blue-900/40 dark:text-blue-300',
};
// i18n key per severity level — labels live in en.json/vi.json.
const SEVERITY_LABEL_KEYS: Record<string, string> = {
  critical: 'notifications.severity.critical',
  error: 'notifications.severity.error',
  warning: 'notifications.severity.warning',
  info: 'notifications.severity.info',
};

// Filter options carry an i18n key resolved at render (module scope has no `t`).
const EVENT_TYPES = [
  { value: 'all', labelKey: 'notifications.filterAll' },
  { value: 'ALERT_FIRING', labelKey: 'notifications.eventType.ALERT_FIRING' },
  { value: 'ALERT_RESOLVED', labelKey: 'notifications.eventType.ALERT_RESOLVED' },
  { value: 'PIPELINE_FAILED', labelKey: 'notifications.eventType.PIPELINE_FAILED' },
  { value: 'PIPELINE_SUCCESS', labelKey: 'notifications.eventType.PIPELINE_SUCCESS' },
  { value: 'DQ_FAILED', labelKey: 'notifications.eventType.DQ_FAILED' },
  { value: 'TRANSFORM_FAILED', labelKey: 'notifications.eventType.TRANSFORM_FAILED' },
  { value: 'SCHEMA_CHANGE', labelKey: 'notifications.eventType.SCHEMA_CHANGE' },
];

const SEVERITIES = [
  { value: 'all', labelKey: 'notifications.filterAll' },
  { value: 'critical', labelKey: 'notifications.severity.critical' },
  { value: 'error', labelKey: 'notifications.severity.error' },
  { value: 'warning', labelKey: 'notifications.severity.warning' },
  { value: 'info', labelKey: 'notifications.severity.info' },
];

export default function NotificationInboxPage() {
  const { t } = useTranslation();
  const locale = useUIStore((s) => s.locale);
  const dateLocale = locale === 'vi' ? vi : enUS;

  const [unreadOnly, setUnreadOnly] = useState(false);
  const [eventType, setEventType] = useState<string>('all');
  const [severity, setSeverity] = useState<string>('all');
  const [page, setPage] = useState(1);
  const size = 20;

  const { data, isLoading, isError, error, refetch, isFetching } = useInbox({
    unread_only: unreadOnly,
    event_type: eventType === 'all' ? undefined : eventType,
    severity: severity === 'all' ? undefined : severity,
    page,
    size,
  });

  const markRead = useMarkRead();
  const markAll = useMarkAllRead();
  const dismiss = useDismiss();
  const qc = useQueryClient();
  // Pending dismiss timers keyed by notification id so we can cancel on Undo.
  const pendingDismiss = useRef<Map<string, ReturnType<typeof setTimeout>>>(new Map());

  const handleDismiss = (id: string, title: string) => {
    // ISS-32: setQueriesData with a queryKey prefix only matches when the
    // cached key is exactly that prefix. Iterate every cache entry whose key
    // starts with ['notifications','inbox'] and patch each so optimistic
    // hides apply to all filter / page variants.
    const matches = qc
      .getQueryCache()
      .findAll({ queryKey: ['notifications', 'inbox'] });
    for (const q of matches) {
      qc.setQueryData<typeof data>(q.queryKey, (old) => {
        if (!old) return old;
        return {
          ...old,
          data: old.data.filter((x) => x.id !== id),
          total: Math.max(0, old.total - 1),
        };
      });
    }

    // [M9-M2 audit round 3] Increased undo window from 5s to 8s so oncall has
    // more time to react. sonner 1.x doesn't natively pause-on-hover; the extra
    // 3s compensates. Consider upgrading to sonner 2.x for built-in hover-pause.
    const UNDO_DURATION_MS = 8000;

    const timer = setTimeout(() => {
      pendingDismiss.current.delete(id);
      dismiss.mutate(id);
    }, UNDO_DURATION_MS);
    pendingDismiss.current.set(id, timer);

    toast(t('notifications.dismissed', { title }), {
      action: {
        label: t('common.undo', 'Hoàn tác'),
        onClick: () => {
          const timer = pendingDismiss.current.get(id);
          if (timer) {
            clearTimeout(timer);
            pendingDismiss.current.delete(id);
          }
          qc.invalidateQueries({ queryKey: ['notifications'] });
        },
      },
      duration: UNDO_DURATION_MS,
    });
  };

  // Rows dismissed but still inside the undo window stay hidden even when a
  // background poll returns them again (they used to reappear).
  const items = (data?.data ?? []).filter((x) => !pendingDismiss.current.has(x.id));
  const total = data?.total ?? 0;
  const unread = data?.unread ?? 0;
  const pages = Math.max(1, Math.ceil(total / size));

  // [2026-05-28 / 2026-06-04] Reuse the SAME intercept function the
  // NotificationBell uses — single source of truth for "which kind opens
  // which inline dialog" (new_tables_detected, schema_columns_changed, …).
  const openAddNewTables = useAddNewTablesStore((s) => s.openWith);
  const openSchemaChangeReview = useSchemaChangeReviewStore((s) => s.openWith);
  const tryInterceptInline = (n: {
    event_metadata?: Record<string, unknown> | null;
  }) =>
    tryInterceptInlineKind(n, { openAddNewTables, openSchemaChangeReview });

  return (
    <div className="space-y-4 p-6">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-2xl font-semibold flex items-center gap-2">{t('notifications.title', 'Thông báo')}<GuidanceLightbulb /></h1>
          <p className="text-sm text-muted-foreground">
            {t('notifications.countSummary', { total, unread })}
          </p>
        </div>
        <Button
          variant="outline"
          size="sm"
          onClick={() => markAll.mutate()}
          disabled={markAll.isPending || unread === 0}
        >
          <CheckCheck className="mr-2 h-4 w-4" />
          {t('notifications.markAllRead', 'Đánh dấu đọc tất cả')}
        </Button>
      </div>

      <Card>
        <CardHeader>
          <CardTitle className="text-sm">{t('notifications.filters')}</CardTitle>
        </CardHeader>
        <CardContent className="flex flex-wrap items-center gap-4">
          <div className="flex items-center gap-2">
            <Switch
              id="unread-only"
              checked={unreadOnly}
              onCheckedChange={(v) => {
                setUnreadOnly(v);
                setPage(1);
              }}
            />
            <Label htmlFor="unread-only" className="cursor-pointer">
              {t('notifications.unreadOnly')}
            </Label>
          </div>

          <div className="flex items-center gap-2">
            <Label className="text-sm">{t('notifications.typeLabel')}</Label>
            <Select
              value={eventType}
              onValueChange={(v) => {
                setEventType(v);
                setPage(1);
              }}
            >
              <SelectTrigger className="w-48">
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                {EVENT_TYPES.map((e) => (
                  <SelectItem key={e.value} value={e.value}>
                    {t(e.labelKey)}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>

          <div className="flex items-center gap-2">
            <Label className="text-sm">{t('notifications.severityLabel')}</Label>
            <Select
              value={severity}
              onValueChange={(v) => {
                setSeverity(v);
                setPage(1);
              }}
            >
              <SelectTrigger className="w-40">
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                {SEVERITIES.map((s) => (
                  <SelectItem key={s.value} value={s.value}>
                    {t(s.labelKey)}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>
        </CardContent>
      </Card>

      <Card>
        <CardContent className="p-0">
          {isLoading && (
            <div className="space-y-2 p-6">
              <Skeleton className="h-16" />
              <Skeleton className="h-16" />
              <Skeleton className="h-16" />
            </div>
          )}
          {!isLoading && isError && !data && (
            <QueryErrorState
              error={error}
              onRetry={() => void refetch()}
              retrying={isFetching}
              title={t('notifications.loadFailed', 'Không tải được thông báo')}
            />
          )}
          {!isLoading && !(isError && !data) && items.length === 0 && (
            <EmptyState
              icon={Inbox}
              title={t('notifications.emptyTitle')}
              description={t('notifications.emptyDesc')}
            />
          )}
          {items.map((n) => {
            const isUnread = n.read_at === null;
            const titleContent = (
              <div className="flex items-start justify-between gap-3">
                <div className="flex-1">
                  <div className="mb-1 flex items-center gap-2">
                    <span className={`text-sm ${isUnread ? 'font-semibold' : 'font-normal'}`}>
                      {n.title}
                    </span>
                    <EventTypeBadge eventType={n.event_type} className="text-[10px]" />
                    {/* [M9-C2 audit round 3] Severity chip so user can distinguish urgent from info at a glance */}
                    {n.severity && (
                      <span
                        className={`inline-flex items-center rounded-full px-1.5 py-0.5 text-[10px] font-medium ${SEVERITY_CHIP_STYLES[n.severity] ?? SEVERITY_CHIP_STYLES.info}`}
                      >
                        {SEVERITY_LABEL_KEYS[n.severity] ? t(SEVERITY_LABEL_KEYS[n.severity]) : n.severity}
                      </span>
                    )}
                    {isUnread && (
                      <span className="ml-auto inline-block h-2 w-2 rounded-full bg-blue-500" />
                    )}
                  </div>
                  {/* [M9-M1 audit round 3] break-all prevents long URLs from overflowing */}
                  {n.body && (
                    <p className="line-clamp-2 break-all text-xs text-muted-foreground">{n.body}</p>
                  )}
                  {n.resource_name && (
                    <p className="mt-1 text-[10px] text-muted-foreground">
                      {n.resource_type}: {n.resource_name}
                    </p>
                  )}
                  <p className="mt-1 text-[10px] text-muted-foreground">
                    {formatDistanceToNow(new Date(n.created_at), {
                      addSuffix: true,
                      locale: dateLocale,
                    })}
                  </p>
                </div>
                <div className="pointer-events-auto relative z-10 flex shrink-0 gap-1">
                  {isUnread && (
                    <Button
                      variant="ghost"
                      size="icon"
                      className="h-7 w-7"
                      disabled={markRead.isPending && markRead.variables === n.id}
                      onClick={(e) => {
                        e.preventDefault();
                        e.stopPropagation();
                        if (markRead.isPending && markRead.variables === n.id) return;
                        markRead.mutate(n.id);
                      }}
                      aria-label={t('notifications.markRead')}
                    >
                      <CheckCheck className="h-4 w-4" />
                    </Button>
                  )}
                  <Button
                    variant="ghost"
                    size="icon"
                    className="h-7 w-7"
                    onClick={(e) => {
                      e.preventDefault();
                      e.stopPropagation();
                      handleDismiss(n.id, n.title);
                    }}
                    aria-label={t('common.delete')}
                  >
                    <Trash2 className="h-4 w-4" />
                  </Button>
                </div>
              </div>
            );

            const rowCls = `border-b px-4 py-3 hover:bg-muted/40 transition ${
              isUnread ? 'bg-blue-50/30 dark:bg-blue-900/10' : ''
            }`;
            // [2026-05-28] Intercept inline-kind notifications (e.g.
            // new_tables_detected) so the same dialog opens from the full
            // inbox page as from the NotificationBell dropdown.
            const handleRowClick = (e?: React.MouseEvent) => {
              const intercepted = tryInterceptInline(n);
              if (intercepted) e?.preventDefault?.();
              if (isUnread) markRead.mutate(n.id);
            };
            const INLINE_KINDS = new Set([
              'new_tables_detected',
              'schema_columns_changed',
            ]);
            const isInline =
              !!n.event_metadata &&
              typeof n.event_metadata === 'object' &&
              INLINE_KINDS.has(
                String(
                  (n.event_metadata as Record<string, unknown>).kind ?? '',
                ),
              );
            // The link is an overlay sibling, not a wrapper: the row's action
            // buttons used to sit INSIDE the <a> (nested interactive content).
            return n.action_url && !isInline ? (
              <div key={n.id} className={`relative ${rowCls}`}>
                <Link
                  to={n.action_url}
                  onClick={handleRowClick}
                  aria-label={n.title}
                  className="absolute inset-0 rounded-sm focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring"
                />
                <div className="pointer-events-none relative">{titleContent}</div>
              </div>
            ) : (
              <div
                key={n.id}
                onClick={handleRowClick}
                role={isInline ? 'button' : undefined}
                tabIndex={isInline ? 0 : undefined}
                onKeyDown={isInline ? (e) => {
                  if (e.target !== e.currentTarget) return;
                  if (e.key === 'Enter' || e.key === ' ') {
                    e.preventDefault();
                    handleRowClick();
                  }
                } : undefined}
                className={`${rowCls} ${isInline ? 'cursor-pointer focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring' : ''}`}
              >
                {titleContent}
              </div>
            );
          })}
        </CardContent>
      </Card>

      {pages > 1 && (
        <div className="flex items-center justify-center gap-2">
          <Button
            variant="outline"
            size="sm"
            disabled={page <= 1}
            onClick={() => setPage((p) => Math.max(1, p - 1))}
          >
            ← {t('common.pagination.prev', 'Trang trước')}
          </Button>
          <span className="text-sm text-muted-foreground">
            {t('notifications.pageOf', { page, pages })}
          </span>
          <Button
            variant="outline"
            size="sm"
            disabled={page >= pages}
            onClick={() => setPage((p) => Math.min(pages, p + 1))}
          >
            {t('common.next')} →
          </Button>
        </div>
      )}
    </div>
  );
}
