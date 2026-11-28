// NotificationBell — header dropdown with the latest 5 unread events; the
// badge counts unread notifications and the footer links to the inbox page.
import { useState, type MouseEvent } from 'react';
import { Link } from 'react-router-dom';
import { useTranslation } from 'react-i18next';
import type { TFunction } from 'i18next';
import { formatDistanceToNow } from 'date-fns';
import { vi, enUS } from 'date-fns/locale';
import { Bell, CheckCheck } from 'lucide-react';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { Badge } from '@/components/ui/badge';
import { useInbox, useMarkAllRead, useMarkRead } from '@/hooks/useNotifications';
import { useUIStore } from '@/stores/uiStore';
import {
  useAddNewTablesStore,
  type NewTableEntry,
} from '@/stores/addNewTablesStore';
import {
  useSchemaChangeReviewStore,
  type ColumnSnapshot,
  type ColumnModified,
  type TableSchemaChange,
} from '@/stores/schemaChangeReviewStore';
import { EventTypeBadge } from './EventTypeBadge';

export function NotificationBell() {
  const { t } = useTranslation();
  const locale = useUIStore((s) => s.locale);

  // The notifications WebSocket is opened once in AppLayout — this bell is
  // mounted in several places (header, mobile bar, workspace sidebar) and
  // each instance used to open its own socket.
  const { data: inboxData, isLoading: inboxLoading } = useInbox({
    unread_only: true,
    size: 5,
  });
  const markAll = useMarkAllRead();
  const markRead = useMarkRead();
  const [open, setOpen] = useState(false);

  const unread = inboxData?.unread ?? 0;
  const items = inboxData?.data ?? [];
  const dateLocale = locale === 'vi' ? vi : enUS;

  return (
    <DropdownMenu open={open} onOpenChange={setOpen}>
      <DropdownMenuTrigger asChild>
        <Button
          variant="ghost"
          size="icon"
          aria-label={t('header.notifications')}
          className="relative"
        >
          <Bell className="h-4 w-4" />
          {unread > 0 && (
            <Badge
              variant="destructive"
              className="absolute -right-1 -top-1 h-4 min-w-[16px] px-1 text-[10px] leading-none"
            >
              {unread > 99 ? '99+' : unread}
            </Badge>
          )}
        </Button>
      </DropdownMenuTrigger>
      <DropdownMenuContent
        align="end"
        className="w-[440px] max-w-[calc(100vw-1rem)] p-0"
      >
        <div className="flex items-center justify-between border-b px-4 py-3">
          <h3 className="font-semibold">{t('notifications.title', 'Thông báo')}</h3>
          {unread > 0 && (
            <Button
              variant="ghost"
              size="sm"
              className="h-7 shrink-0 gap-1.5 text-xs"
              onClick={(e) => {
                e.preventDefault();
                markAll.mutate();
              }}
              disabled={markAll.isPending}
              title={t('notifications.markAllRead', 'Đánh dấu đọc tất cả')}
            >
              <CheckCheck className="h-3.5 w-3.5" />
              {t('notifications.markAllReadShort', 'Đọc hết')}
            </Button>
          )}
        </div>
        <NotifList
          isLoading={inboxLoading}
          items={items}
          dateLocale={dateLocale}
          onMarkRead={(id) => markRead.mutate(id)}
          onItemClick={() => setOpen(false)}
          t={t}
        />
        <div className="border-t px-4 py-2 text-center">
          <Link to="/notifications" className="text-xs text-primary hover:underline" onClick={() => setOpen(false)}>
            {t('notifications.viewAll', 'Xem tất cả')}
          </Link>
        </div>
      </DropdownMenuContent>
    </DropdownMenu>
  );
}

// ── Sub-lists ────────────────────────────────────────────────────────────

type InboxItem = {
  id: string;
  title: string;
  body?: string | null;
  event_type: string;
  action_url?: string | null;
  // [2026-05-28] event_metadata is now consumed by the bell — items with
  // metadata.kind="new_tables_detected" open AddNewTablesDialog INLINE instead
  // of navigating. Field shape matches backend NotificationOut.event_metadata.
  event_metadata?: Record<string, unknown> | null;
  read_at: string | null;
  created_at: string;
};

// [2026-05-28] Notification kinds that open an INLINE dialog instead of
// navigating via action_url. Adding a new kind here is a 2-step operation:
//   1. Backend emits NotificationEvent with event_metadata.kind=<kind>
//   2. FE registers a handler below + mounts the dialog in AppLayout.
//
// [2026-06-04] Exported so NotificationInboxPage shares the exact same
// intercept matrix — single source of truth for "which kind opens which
// dialog". Adding a new kind only requires editing this function.
export function tryInterceptInlineKind(
  n: { event_metadata?: Record<string, unknown> | null },
  handlers: {
    openAddNewTables: ReturnType<typeof useAddNewTablesStore.getState>['openWith'];
    openSchemaChangeReview: ReturnType<
      typeof useSchemaChangeReviewStore.getState
    >['openWith'];
  },
): boolean {
  const meta = n.event_metadata;
  if (!meta || typeof meta !== 'object') return false;
  const m = meta as Record<string, unknown>;
  const kind = m.kind;
  if (kind === 'new_tables_detected') {
    const connectionId = String(m.connection_id ?? '');
    const connectionName = String(m.connection_name ?? connectionId);
    const raw = m.new_tables;
    const newTables: NewTableEntry[] = Array.isArray(raw)
      ? raw
          .filter(
            (x): x is { schema: string; table: string; object_type?: string } =>
              !!x && typeof x === 'object' && 'schema' in x && 'table' in x,
          )
          .map((x) => ({
            schema: String(x.schema),
            table: String(x.table),
            object_type: x.object_type === 'VIEW' ? ('VIEW' as const) : ('TABLE' as const),
          }))
      : [];
    if (connectionId && newTables.length > 0) {
      handlers.openAddNewTables({
        connectionId,
        connectionName,
        newTables,
        crawlRunId: m.crawl_run_id != null ? String(m.crawl_run_id) : null,
      });
      return true;
    }
  }
  if (kind === 'schema_columns_changed') {
    const connectionId = String(m.connection_id ?? '');
    const connectionName = String(m.connection_name ?? connectionId);
    const rawChanges = m.changes;
    const totals =
      (m.totals as { added?: number; removed?: number; modified?: number }) ??
      {};
    if (!connectionId || !Array.isArray(rawChanges) || rawChanges.length === 0)
      return false;
    const changes: TableSchemaChange[] = rawChanges
      .filter((x): x is Record<string, unknown> => !!x && typeof x === 'object')
      .map((x) => ({
        schema: String(x.schema ?? ''),
        table: String(x.table ?? ''),
        added: parseColumnList(x.added),
        removed: parseColumnList(x.removed),
        modified: parseModifiedList(x.modified),
      }))
      .filter((c) => c.schema && c.table);
    if (changes.length === 0) return false;
    handlers.openSchemaChangeReview({
      connectionId,
      connectionName,
      crawlRunId: m.crawl_run_id != null ? String(m.crawl_run_id) : null,
      totals: {
        added: Number(totals.added ?? 0),
        removed: Number(totals.removed ?? 0),
        modified: Number(totals.modified ?? 0),
      },
      changes,
    });
    return true;
  }
  return false;
}

function parseColumnList(raw: unknown): ColumnSnapshot[] {
  if (!Array.isArray(raw)) return [];
  return raw
    .filter((x): x is Record<string, unknown> => !!x && typeof x === 'object')
    .map((x) => ({
      name: String(x.name ?? ''),
      data_type: String(x.data_type ?? ''),
      nullable: Boolean(x.nullable ?? false),
      is_primary_key: Boolean(x.is_primary_key ?? false),
    }));
}

function parseModifiedList(raw: unknown): ColumnModified[] {
  if (!Array.isArray(raw)) return [];
  return raw
    .filter((x): x is Record<string, unknown> => !!x && typeof x === 'object')
    .map((x) => {
      // [AUDIT 2026-06-04] Yêu cầu cả `old` và `new` phải là object — nếu
      // payload malformed (vd backend version mismatch) thì bỏ qua thay vì
      // hiển thị "PK: no → no" gây hiểu nhầm.
      const old = x.old;
      const next = x.new;
      if (
        !old || typeof old !== 'object' ||
        !next || typeof next !== 'object'
      ) {
        return null;
      }
      const oldObj = old as Record<string, unknown>;
      const newObj = next as Record<string, unknown>;
      return {
        name: String(x.name ?? ''),
        old: {
          name: String(oldObj.name ?? x.name ?? ''),
          data_type: String(oldObj.data_type ?? ''),
          nullable: Boolean(oldObj.nullable ?? false),
          is_primary_key: Boolean(oldObj.is_primary_key ?? false),
        },
        new: {
          name: String(newObj.name ?? x.name ?? ''),
          data_type: String(newObj.data_type ?? ''),
          nullable: Boolean(newObj.nullable ?? false),
          is_primary_key: Boolean(newObj.is_primary_key ?? false),
        },
      };
    })
    .filter((x): x is ColumnModified => x !== null);
}

function NotifList({
  isLoading,
  items,
  dateLocale,
  onMarkRead,
  onItemClick,
  t,
}: {
  isLoading: boolean;
  items: InboxItem[];
  dateLocale: Locale;
  onMarkRead: (id: string) => void;
  /** Close the dropdown after a click (it stayed open over the new page). */
  onItemClick?: () => void;
  t: TFunction;
}) {
  const openAddNewTables = useAddNewTablesStore((s) => s.openWith);
  const openSchemaChangeReview = useSchemaChangeReviewStore(
    (s) => s.openWith,
  );
  return (
    <div className="max-h-[520px] overflow-y-auto">
      {isLoading && (
        <div className="px-4 py-6 text-center text-sm text-muted-foreground">
          {t('common.loading', 'Đang tải…')}
        </div>
      )}
      {!isLoading && items.length === 0 && (
        <div className="px-4 py-8 text-center text-sm text-muted-foreground">
          {t('notifications.empty', 'Không có thông báo chưa đọc')}
        </div>
      )}
      {items.map((n) => {
        const isUnread = n.read_at === null;
        // Unread items get a subtle left accent + slightly warmer background
        // so scanning through a long inbox surfaces new stuff without adding
        // an extra badge column.
        const inner = (
          <div
            className={`border-b px-4 py-3.5 hover:bg-muted/60 cursor-pointer transition-colors ${
              isUnread ? 'bg-muted/25' : ''
            }`}
          >
            <div className="mb-1 flex items-start justify-between gap-2">
              <span
                className="text-sm font-medium leading-snug break-words"
                title={n.title}
              >
                {n.title}
              </span>
              <EventTypeBadge eventType={n.event_type} className="shrink-0 text-[10px]" />
            </div>
            {n.body && (
              <p
                className="line-clamp-2 text-[13px] leading-relaxed text-muted-foreground break-words"
                title={n.body}
              >
                {n.body}
              </p>
            )}
            <p className="mt-1.5 text-[11px] text-muted-foreground">
              {formatDistanceToNow(new Date(n.created_at), { addSuffix: true, locale: dateLocale })}
            </p>
          </div>
        );
        // Intercept-aware click: inline-kind notifications open a dialog,
        // others fall back to navigate-via-Link OR plain mark-as-read.
        const handleClick = (e?: MouseEvent) => {
          const intercepted = tryInterceptInlineKind(n, {
            openAddNewTables,
            openSchemaChangeReview,
          });
          if (intercepted) {
            // Prevent the surrounding Link from navigating when present —
            // dialog should open in-place. (Inline kinds normally have
            // action_url=null but guard against accidental misconfiguration.)
            e?.preventDefault?.();
          }
          if (isUnread) onMarkRead(n.id);
          onItemClick?.();
        };
        return n.action_url ? (
          <Link key={n.id} to={n.action_url} onClick={handleClick}>
            {inner}
          </Link>
        ) : (
          <div key={n.id} onClick={handleClick}>
            {inner}
          </div>
        );
      })}
    </div>
  );
}

type Locale = typeof vi;
