import { useCallback, useEffect, useMemo, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useSearchParams } from 'react-router-dom';
import { toast } from 'sonner';
import { extractApiError } from '@/lib/apiError';
import { AlertTriangle, CheckCircle2, Pencil, Plus, Send, Trash2, XCircle } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { Switch } from '@/components/ui/switch';
import { Skeleton } from '@/components/ui/skeleton';
import { Badge } from '@/components/ui/badge';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { ConfirmDialog } from '@/components/ui/confirm-dialog';
import BrandingAssetUpload from '@/components/settings/BrandingAssetUpload';
import {
  useAllSettings,
  useTestEndpoint,
  useUpdateSection,
} from '@/hooks/useSettings';
import { useUnsavedChanges } from '@/hooks/useUnsavedChanges';
import type { SectionOut, TestResult } from '@/types/settings';

// 2026-05-18 cleanup: bỏ 3 tab dead config (security/data/i18n) — JWT/rate
// limit/query limit đều đọc từ ENV trong code (config.py), tab cũ chỉ "lừa"
// admin Save xong không có tác dụng. Language tab có 1 field trùng chức năng
// với header toggle nên cũng bỏ. Để wire lại DB-driven phải có lazy-cache
// trong middleware — defer v1.1.
const SECTION_KEYS = [
  'branding',
  'smtp',
  'telegram',
  'ldap',
] as const;

type SectionKey = (typeof SECTION_KEYS)[number];

// [S3] Required fields per section. Validated locally BEFORE the Test request
// fires so the operator sees "Thiếu host, user" instead of an opaque
// "Connection refused" error from the backend probe.
const REQUIRED_FIELDS: Partial<Record<SectionKey, string[]>> = {
  smtp: ['host', 'port', 'from'],
  telegram: ['bot_token', 'ops_chat_id'],
  ldap: ['uri', 'bind_dn', 'user_base_dn'],
};

export default function SystemSettingsPage() {
  const { t } = useTranslation();
  const [searchParams, setSearchParams] = useSearchParams();
  const { data, isLoading } = useAllSettings();

  // [S2] Controlled Tabs + per-section dirty tracking. shadcn Tabs unmount
  // inactive TabsContent, so an in-progress edit is destroyed silently on
  // tab switch. We hoist dirty state up and prompt before swapping tabs.
  const requestedSub = searchParams.get('sub');
  const initialTab = SECTION_KEYS.includes(requestedSub as SectionKey)
    ? (requestedSub as SectionKey)
    : 'branding';
  const [activeTab, setActiveTab] = useState<SectionKey>(initialTab);
  const [dirtyMap, setDirtyMap] = useState<Record<string, boolean>>({});
  const [pendingTab, setPendingTab] = useState<SectionKey | null>(null);

  const setDirty = useCallback((section: string, dirty: boolean) => {
    setDirtyMap((cur) => {
      if ((cur[section] ?? false) === dirty) return cur;
      return { ...cur, [section]: dirty };
    });
  }, []);

  const requestSwitch = (next: string) => {
    const target = next as SectionKey;
    if (target === activeTab) return;
    if (dirtyMap[activeTab]) {
      setPendingTab(target);
    } else {
      setActiveTab(target);
      const next = new URLSearchParams(searchParams);
      next.set('sub', target);
      setSearchParams(next, { replace: true });
    }
  };

  const confirmSwitch = () => {
    if (!pendingTab) return;
    // Switching unmounts the dirty editor → its local items state is lost.
    // Clear our dirty flag for the leaving section to match reality.
    setDirty(activeTab, false);
    setActiveTab(pendingTab);
    const next = new URLSearchParams(searchParams);
    next.set('sub', pendingTab);
    setSearchParams(next, { replace: true });
    setPendingTab(null);
  };

  return (
    <div className="space-y-4">
      <h2 className="text-xl font-semibold">{t('settings.system.title')}</h2>
      {isLoading && (
        <div className="space-y-2">
          <Skeleton className="h-9 w-full max-w-md" />
          <Skeleton className="h-64 w-full" />
        </div>
      )}
      {data && (
        <Tabs value={activeTab} onValueChange={requestSwitch}>
          <div className="-mx-1 overflow-x-auto px-1">
            <TabsList className="w-max">
              {SECTION_KEYS.map((k) => (
                <TabsTrigger key={k} value={k}>
                  <span className="flex items-center gap-1.5">
                    {t(`settings.system.section.${k}`)}
                    {dirtyMap[k] && (
                      <span
                        className="inline-block h-1.5 w-1.5 rounded-full bg-warning"
                        aria-label={t('settings.system.dirty')}
                      />
                    )}
                  </span>
                </TabsTrigger>
              ))}
            </TabsList>
          </div>
          {SECTION_KEYS.map((k) => (
            <TabsContent key={k} value={k}>
              {k === 'telegram' ? (
                <TelegramSettingsEditor
                  initial={data[k]}
                  onDirtyChange={(d) => setDirty(k, d)}
                />
              ) : (
                <SectionEditor
                  section={k}
                  initial={data[k]}
                  onDirtyChange={(d) => setDirty(k, d)}
                />
              )}
            </TabsContent>
          ))}
        </Tabs>
      )}

      <ConfirmDialog
        open={pendingTab !== null}
        onOpenChange={(o) => !o && setPendingTab(null)}
        tone="warning"
        title={t('settings.system.switchTabTitle')}
        description={t('settings.system.switchTabDesc', {
          label: t(`settings.system.section.${activeTab}`),
        })}
        confirmLabel={t('settings.system.leave')}
        cancelLabel={t('settings.system.stay')}
        onConfirm={confirmSwitch}
      />
    </div>
  );
}

interface TelegramDestinationForm {
  id: string;
  name: string;
  chat_id: string;
  enabled: boolean;
  verified_fingerprint?: string;
  verified_at?: string;
}

type RouteOutcome = 'success' | 'failure';
type GroupOutcomes = Record<string, Record<RouteOutcome, boolean>>;

interface TelegramRouteForm {
  destination_ids: string[];
  success: boolean;
  failure: boolean;
  // [2026-10-09] Per group, like dbt Cloud's per-channel job notifications:
  // pick a group, tick what it receives. The route-wide fields above are
  // derived from it so workers that predate `outcomes` keep working.
  outcomes: GroupOutcomes;
}

function deriveRoute(outcomes: GroupOutcomes): TelegramRouteForm {
  const ids = Object.keys(outcomes).filter((id) => outcomes[id].success || outcomes[id].failure);
  return {
    destination_ids: ids,
    success: ids.some((id) => outcomes[id].success),
    failure: ids.some((id) => outcomes[id].failure),
    outcomes,
  };
}

const TELEGRAM_ROUTE_LABELS: Record<string, { title: string; hint: string }> = {
  snapshot_ssh: {
    title: 'Thư mục snapshot',
    hint: 'Kết quả nạp và đối soát của các nguồn thư mục snapshot.',
  },
  batch: {
    title: 'ETL Batch',
    hint: 'Thông báo pipeline batch thành công, lỗi hoặc chỉ thành công một phần.',
  },
  drift: {
    title: 'Thay đổi cấu trúc nguồn',
    hint: 'Bảng đang đồng bộ bị nguồn đổi cột/kiểu dữ liệu khiến pipeline bị chặn hoặc phải nâng version bảng đích.',
  },
  catalog: {
    title: 'Crawler: bảng mới',
    hint: 'Crawler phát hiện bảng mới ở nguồn (chưa được thêm vào pipeline nào).',
  },
  reconcile: {
    title: 'Đối soát',
    hint: 'Số dòng nguồn và đích lệch quá ngưỡng, hoặc truy vấn đối soát lỗi.',
  },
  infra: {
    title: 'Hạ tầng',
    hint: 'Dịch vụ nền tảng chết, tiến trình bị OOM-kill hoặc sắp hết bộ nhớ. Nên bật cả tin báo phục hồi.',
  },
};

function normalizeTelegram(items: Record<string, unknown>) {
  const raw = Array.isArray(items.destinations) ? items.destinations : [];
  let destinations = raw
    .filter((item): item is Record<string, unknown> => Boolean(item && typeof item === 'object'))
    .map((item, index) => ({
      id: String(item.id || `telegram-${index + 1}`),
      name: String(item.name || `Nhóm Telegram ${index + 1}`),
      chat_id: String(item.chat_id || ''),
      enabled: item.enabled !== false,
      verified_fingerprint: item.verified_fingerprint
        ? String(item.verified_fingerprint)
        : undefined,
      verified_at: item.verified_at ? String(item.verified_at) : undefined,
    }));
  if (destinations.length === 0 && (items.ops_chat_id || items.test_chat_id)) {
    destinations = [{
      id: 'operations',
      name: 'Vận hành',
      chat_id: String(items.ops_chat_id || items.test_chat_id),
      enabled: true,
      verified_fingerprint: items.verified_fingerprint
        ? String(items.verified_fingerprint)
        : undefined,
      verified_at: items.verified_at ? String(items.verified_at) : undefined,
    }];
  }
  const rawRouting = items.routing && typeof items.routing === 'object'
    ? items.routing as Record<string, unknown>
    : {};
  const firstId = destinations[0]?.id;
  const firstFallback = firstId ? [firstId] : [];
  const route = (key: string, defaults: Partial<TelegramRouteForm>): TelegramRouteForm => {
    const value = rawRouting[key] && typeof rawRouting[key] === 'object'
      ? rawRouting[key] as Record<string, unknown>
      : {};
    const ids = Array.isArray(value.destination_ids)
      ? value.destination_ids.map(String)
      : defaults.destination_ids ?? [];
    const success = typeof value.success === 'boolean' ? value.success : defaults.success ?? false;
    const failure = typeof value.failure === 'boolean' ? value.failure : defaults.failure ?? true;
    const saved = value.outcomes && typeof value.outcomes === 'object'
      ? value.outcomes as Record<string, unknown>
      : {};
    return deriveRoute(Object.fromEntries(destinations.map((row) => {
      const own = saved[row.id];
      if (own && typeof own === 'object') {
        const flags = own as Record<string, unknown>;
        return [row.id, { success: flags.success === true, failure: flags.failure === true }];
      }
      // Saved before per-group outcomes: every listed group shared the route's flags.
      const listed = ids.includes(row.id);
      return [row.id, { success: listed && success, failure: listed && failure }];
    })));
  };
  return {
    botToken: String(items.bot_token || ''),
    destinations,
    routing: {
      snapshot_ssh: route('snapshot_ssh', {
        destination_ids: firstId ? [firstId] : [], success: true, failure: true,
      }),
      batch: route('batch', { destination_ids: [], success: false, failure: true }),
      // Routes added 2026-09-09. Defaulting to the first destination mirrors
      // what the backend resolver already does for an unconfigured route, so
      // opening this page and saving cannot quietly turn an alert off — an
      // explicitly empty list is the only way to mean "nobody".
      drift: route('drift', { destination_ids: firstFallback, success: false, failure: true }),
      catalog: route('catalog', { destination_ids: firstFallback, success: false, failure: true }),
      reconcile: route('reconcile', {
        destination_ids: firstFallback, success: false, failure: true,
      }),
      // Infra recovery notices default on: whoever was paged for a dead
      // service needs the all-clear without opening the app.
      infra: route('infra', { destination_ids: firstFallback, success: true, failure: true }),
    } as Record<string, TelegramRouteForm>,
  };
}

function TelegramSettingsEditor({
  initial,
  onDirtyChange,
}: {
  initial: SectionOut;
  onDirtyChange: (dirty: boolean) => void;
}) {
  const { t } = useTranslation();
  const initialForm = useMemo(() => normalizeTelegram(initial?.items ?? {}), [initial]);
  const [botToken, setBotToken] = useState(initialForm.botToken);
  const [destinations, setDestinations] = useState<TelegramDestinationForm[]>(initialForm.destinations);
  const [routing, setRouting] = useState(initialForm.routing);
  const [testingId, setTestingId] = useState<string | null>(null);
  const [editingId, setEditingId] = useState<string | null>(null);
  const [editingBaseline, setEditingBaseline] = useState<TelegramDestinationForm | null>(null);
  const [deleteTarget, setDeleteTarget] = useState<TelegramDestinationForm | null>(null);
  const [routeGroupId, setRouteGroupId] = useState<string | null>(null);
  const update = useUpdateSection();
  const tester = useTestEndpoint<{ bot_token: string; chat_id: string }>('telegram');

  useEffect(() => {
    setBotToken(initialForm.botToken);
    setDestinations(initialForm.destinations);
    setRouting(initialForm.routing);
    setEditingId(null);
    setEditingBaseline(null);
    setDeleteTarget(null);
  }, [initialForm]);

  const current = useMemo(
    () => ({ botToken, destinations, routing }),
    [botToken, destinations, routing],
  );
  const dirty = JSON.stringify(current) !== JSON.stringify(initialForm);
  useEffect(() => onDirtyChange(dirty), [dirty, onDirtyChange]);
  // The blocker MUST be rendered: an unanswered blocker silently swallowed
  // every navigation (menu, links) while the Telegram form was dirty.
  const blocker = useUnsavedChanges(dirty, { watchParams: ['tab'] });

  const patchDestination = (id: string, patch: Partial<TelegramDestinationForm>) => {
    setDestinations((rows) => rows.map((row) => {
      if (row.id !== id) return row;
      const next = { ...row, ...patch };
      if ('chat_id' in patch && patch.chat_id !== row.chat_id) {
        delete next.verified_at;
        delete next.verified_fingerprint;
      }
      return next;
    }));
  };

  const addDestination = () => {
    const id = typeof crypto !== 'undefined' && 'randomUUID' in crypto
      ? crypto.randomUUID()
      : `telegram-${Date.now()}`;
    const row = {
      id,
      name: `Nhóm Telegram ${destinations.length + 1}`,
      chat_id: '',
      enabled: true,
    };
    setDestinations((rows) => [...rows, row]);
    setEditingBaseline(null);
    setEditingId(id);
  };

  const removeDestination = (id: string) => {
    setDestinations((rows) => rows.filter((row) => row.id !== id));
    setRouting((routes) => Object.fromEntries(
      Object.entries(routes).map(([key, value]) => [
        key,
        deriveRoute(Object.fromEntries(
          Object.entries(value.outcomes).filter(([groupId]) => groupId !== id),
        )),
      ]),
    ));
  };

  const setOutcome = (key: string, groupId: string, outcome: RouteOutcome, on: boolean) => {
    setRouting((routes) => {
      const own = routes[key].outcomes[groupId] ?? { success: false, failure: false };
      return {
        ...routes,
        [key]: deriveRoute({ ...routes[key].outcomes, [groupId]: { ...own, [outcome]: on } }),
      };
    });
  };

  const routesOf = (groupId: string) => Object.entries(TELEGRAM_ROUTE_LABELS)
    .filter(([key]) => routing[key]?.destination_ids.includes(groupId))
    .map(([, labels]) => labels.title);
  const routeGroup = destinations.find((row) => row.id === routeGroupId) ?? destinations[0];

  const startEditing = (row: TelegramDestinationForm) => {
    setEditingBaseline({ ...row });
    setEditingId(row.id);
  };

  const cancelEditing = () => {
    if (!editingId) return;
    if (editingBaseline) {
      setDestinations((rows) => rows.map((row) =>
        row.id === editingId ? editingBaseline : row,
      ));
    } else {
      removeDestination(editingId);
    }
    setEditingId(null);
    setEditingBaseline(null);
  };

  const finishEditing = () => {
    const row = destinations.find((item) => item.id === editingId);
    if (!row) return;
    if (!row.name.trim()) {
      toast.error('Hãy nhập tên nhóm');
      return;
    }
    if (!row.chat_id.trim()) {
      toast.error('Hãy nhập Chat ID của nhóm');
      return;
    }
    patchDestination(row.id, {
      name: row.name.trim(),
      chat_id: row.chat_id.trim(),
    });
    setEditingId(null);
    setEditingBaseline(null);
  };

  const save = async () => {
    const activeSnapshotRoutes = routing.snapshot_ssh.destination_ids.filter((id) =>
      destinations.some((row) => row.id === id && row.enabled && row.chat_id.trim()),
    );
    const legacyChatId = activeSnapshotRoutes[0] ?? destinations.find((row) => row.enabled)?.id;
    if (!botToken.trim()) {
      toast.error('Hãy nhập Bot token');
      return;
    }
    if (editingId) {
      toast.error('Hãy bấm Xong để hoàn tất nhóm đang sửa');
      return;
    }
    const incomplete = destinations.find((row) => !row.name.trim() || !row.chat_id.trim());
    if (incomplete) {
      toast.error(`Nhóm “${incomplete.name || 'chưa đặt tên'}” chưa đủ tên hoặc Chat ID`);
      return;
    }
    const chatIds = destinations.map((row) => row.chat_id.trim());
    if (new Set(chatIds).size !== chatIds.length) {
      toast.error('Mỗi Chat ID chỉ nên khai báo một lần');
      return;
    }
    try {
      // [2026-10-09] thư mục snapshot used to be locked on (always a group, both
      // outcomes): HRM results were treated as a run gate. Admins who split
      // ops alerts into their own group need to silence HRM like any route;
      // the backend now only refuses runs for a group that was never test-sent.
      await update.mutateAsync({
        section: 'telegram',
        items: {
          bot_token: botToken,
          destinations,
          routing,
          // Keep rolling compatibility until every worker uses destinations.
          ops_chat_id: destinations.find((row) => row.id === legacyChatId)?.chat_id ?? '',
        },
      });
      toast.success('Đã lưu nhóm và phân luồng Telegram');
    } catch (error) {
      toast.error(extractApiError(error));
    }
  };

  const testDestination = async (row: TelegramDestinationForm) => {
    if (dirty) {
      toast.error('Hãy lưu thay đổi trước khi gửi thử');
      return;
    }
    setTestingId(row.id);
    try {
      const result = await tester.mutateAsync({ bot_token: botToken, chat_id: row.chat_id });
      if (result.ok) toast.success(`Đã gửi tin nhắn thử tới ${row.name}`);
      else toast.error(result.message);
    } catch (error) {
      toast.error(extractApiError(error));
    } finally {
      setTestingId(null);
    }
  };

  return (
    <div className="space-y-4">
      <Card>
        <CardHeader>
          <CardTitle className="text-base">Kết nối Telegram Bot</CardTitle>
        </CardHeader>
        <CardContent className="space-y-2">
          <Label htmlFor="telegram-bot-token">Bot token</Label>
          <Input
            id="telegram-bot-token"
            type="password"
            value={botToken}
            onChange={(event) => {
              const nextToken = event.target.value;
              if (nextToken !== botToken) {
                setDestinations((rows) => rows.map((row) => {
                  const next = { ...row };
                  delete next.verified_at;
                  delete next.verified_fingerprint;
                  return next;
                }));
              }
              setBotToken(nextToken);
            }}
            placeholder="123456:ABC..."
          />
          <p className="text-xs text-muted-foreground">
            Chỉ cấu hình một bot. Bot này có thể gửi tới nhiều nhóm vận hành.
          </p>
        </CardContent>
      </Card>

      <Card>
        <CardHeader className="flex-row items-center justify-between space-y-0">
          <div>
            <CardTitle className="text-base">Nhóm nhận thông báo</CardTitle>
            <p className="mt-1 text-sm text-muted-foreground">
              Thêm bot vào nhóm Telegram, nhập Chat ID rồi lưu và gửi thử.
            </p>
          </div>
          <Button type="button" variant="outline" size="sm" onClick={addDestination}>
            <Plus className="mr-1 h-4 w-4" /> Thêm nhóm
          </Button>
        </CardHeader>
        <CardContent className="space-y-3">
          {destinations.length === 0 && (
            <div className="rounded-md border border-dashed p-6 text-center text-sm text-muted-foreground">
              Chưa có nhóm nhận thông báo.
            </div>
          )}
          {destinations.map((row) => {
            const isEditing = editingId === row.id;
            return (
              <div
                key={row.id}
                className={isEditing
                  ? 'rounded-md border border-primary/40 bg-primary/5 p-4'
                  : 'rounded-md border p-4'}
              >
                {isEditing ? (
                  <div className="space-y-4">
                    <div className="grid gap-3 md:grid-cols-2">
                      <div className="space-y-1.5">
                        <Label htmlFor={`telegram-name-${row.id}`}>Tên nhóm</Label>
                        <Input
                          id={`telegram-name-${row.id}`}
                          autoFocus
                          value={row.name}
                          onChange={(event) => patchDestination(row.id, { name: event.target.value })}
                          placeholder="Ví dụ: Vận hành ETL"
                        />
                      </div>
                      <div className="space-y-1.5">
                        <Label htmlFor={`telegram-chat-${row.id}`}>Chat ID</Label>
                        <Input
                          id={`telegram-chat-${row.id}`}
                          className="font-mono"
                          value={row.chat_id}
                          onChange={(event) => patchDestination(row.id, { chat_id: event.target.value })}
                          placeholder="-100..."
                        />
                      </div>
                    </div>
                    <div className="flex flex-wrap items-center gap-3">
                      <label className="flex items-center gap-2 text-sm">
                        <Switch
                          checked={row.enabled}
                          onCheckedChange={(enabled) => patchDestination(row.id, { enabled })}
                        />
                        Cho phép nhận thông báo
                      </label>
                      <div className="ml-auto flex gap-2">
                        <Button type="button" variant="ghost" size="sm" onClick={cancelEditing}>
                          Hủy
                        </Button>
                        <Button type="button" size="sm" onClick={finishEditing}>
                          Xong
                        </Button>
                      </div>
                    </div>
                    <p className="text-xs text-muted-foreground">
                      Bấm Xong để áp dụng vào bản nháp, sau đó bấm Lưu thay đổi ở cuối trang.
                    </p>
                  </div>
                ) : (
                  <div className="flex flex-col gap-3 md:flex-row md:items-center">
                    <div className="min-w-0 flex-1">
                      <div className="flex flex-wrap items-center gap-2">
                        <span className="font-medium">{row.name || 'Chưa đặt tên'}</span>
                        <Badge variant={row.enabled ? 'success' : 'secondary'}>
                          {row.enabled ? 'Đang bật' : 'Đã tắt'}
                        </Badge>
                      </div>
                      <div className="mt-1 font-mono text-sm text-muted-foreground">
                        Chat ID: {row.chat_id || 'Chưa nhập'}
                      </div>
                      <div className="mt-1 text-xs text-muted-foreground">
                        {!row.enabled ? (
                          'Nhóm đang tắt và sẽ không nhận thông báo'
                        ) : row.verified_at ? (
                          <span className="inline-flex items-center gap-1 text-emerald-700">
                            <CheckCircle2 className="h-3.5 w-3.5" /> Đã gửi thử thành công
                          </span>
                        ) : (
                          'Chưa xác minh bằng tin nhắn thử'
                        )}
                      </div>
                      <div className="mt-1 text-xs text-muted-foreground">
                        {routesOf(row.id).length
                          ? `Nhận: ${routesOf(row.id).join(', ')}`
                          : 'Chưa nhận loại thông báo nào'}
                      </div>
                    </div>
                    <div className="flex flex-wrap gap-2">
                      <Button
                        type="button"
                        variant="outline"
                        size="sm"
                        disabled={!row.enabled || !row.chat_id || dirty || testingId !== null || editingId !== null}
                        title={dirty ? 'Lưu thay đổi trước khi gửi thử' : undefined}
                        onClick={() => void testDestination(row)}
                      >
                        <Send className="mr-1 h-3.5 w-3.5" />
                        {testingId === row.id ? 'Đang gửi…' : 'Gửi thử'}
                      </Button>
                      <Button
                        type="button"
                        variant="outline"
                        size="sm"
                        disabled={editingId !== null}
                        onClick={() => startEditing(row)}
                      >
                        <Pencil className="mr-1 h-3.5 w-3.5" /> Sửa
                      </Button>
                      <Button
                        type="button"
                        variant="outline"
                        size="sm"
                        className="text-destructive hover:text-destructive"
                        disabled={editingId !== null}
                        onClick={() => setDeleteTarget(row)}
                      >
                        <Trash2 className="mr-1 h-3.5 w-3.5" /> Xóa
                      </Button>
                    </div>
                  </div>
                )}
              </div>
            );
          })}
        </CardContent>
      </Card>

      <Card>
        <CardHeader>
          <CardTitle className="text-base">Phân luồng thông báo</CardTitle>
          <p className="mt-1 text-sm text-muted-foreground">
            Chọn nhóm, rồi bật những loại thông báo nhóm đó nhận. Một loại có thể gửi tới nhiều nhóm.
          </p>
        </CardHeader>
        <CardContent>
          {!routeGroup ? (
            <div className="rounded-md border border-dashed p-6 text-center text-sm text-muted-foreground">
              Thêm nhóm nhận thông báo trước.
            </div>
          ) : (
            <Tabs value={routeGroup.id} onValueChange={setRouteGroupId}>
              <TabsList className="h-auto max-w-full flex-wrap">
                {destinations.map((row) => (
                  <TabsTrigger key={row.id} value={row.id}>
                    {row.name || 'Chưa đặt tên'}
                    <span className="ml-2 rounded-full bg-muted px-1.5 text-xs text-muted-foreground">
                      {routesOf(row.id).length}
                    </span>
                  </TabsTrigger>
                ))}
              </TabsList>
              {destinations.map((group) => (
                <TabsContent key={group.id} value={group.id} className="space-y-3">
                  {(!group.enabled || !group.verified_at) && (
                    <div className="flex items-start gap-2 rounded-md border border-amber-300 bg-amber-50 p-3 text-sm text-amber-800 dark:bg-amber-950/20 dark:text-amber-300">
                      <AlertTriangle className="mt-0.5 h-4 w-4 shrink-0" />
                      <span>
                        {!group.enabled
                          ? 'Nhóm đang tắt nên sẽ không nhận thông báo nào.'
                          : 'Nhóm chưa gửi thử thành công nên chưa nhận được thông báo. Lưu rồi bấm Gửi thử ở mục Nhóm nhận thông báo.'}
                      </span>
                    </div>
                  )}
                  {Object.entries(TELEGRAM_ROUTE_LABELS).map(([key, labels]) => {
                    const own = routing[key].outcomes[group.id] ?? { success: false, failure: false };
                    const others = destinations
                      .filter((row) => row.id !== group.id && routing[key].destination_ids.includes(row.id))
                      .map((row) => row.name);
                    return (
                      <div
                        key={key}
                        className="grid gap-3 rounded-md border p-3 md:grid-cols-[1fr_auto_auto] md:items-center"
                      >
                        <div>
                          <div className="font-medium">{labels.title}</div>
                          <div className="text-xs text-muted-foreground">{labels.hint}</div>
                          {others.length > 0 && (
                            <div className="mt-1 text-xs text-muted-foreground">
                              Cũng gửi tới: {others.join(', ')}
                            </div>
                          )}
                        </div>
                        <label className="flex items-center gap-2 text-sm">
                          <Switch
                            checked={own.failure}
                            aria-label={`${group.name} - ${labels.title} - khi lỗi`}
                            onCheckedChange={(on) => setOutcome(key, group.id, 'failure', on)}
                          /> Khi lỗi
                        </label>
                        <label className="flex items-center gap-2 text-sm">
                          <Switch
                            checked={own.success}
                            aria-label={`${group.name} - ${labels.title} - khi thành công`}
                            onCheckedChange={(on) => setOutcome(key, group.id, 'success', on)}
                          /> Khi thành công
                        </label>
                      </div>
                    );
                  })}
                </TabsContent>
              ))}
            </Tabs>
          )}
        </CardContent>
      </Card>

      <div className="flex flex-col gap-3 rounded-md border bg-muted/30 p-4 sm:flex-row sm:items-center">
        <div className="flex-1 text-sm">
          {editingId
            ? 'Hoàn tất nhóm đang sửa để có thể lưu.'
            : dirty
              ? 'Bạn có thay đổi chưa lưu.'
              : 'Cấu hình Telegram đã được lưu.'}
        </div>
        <Button onClick={() => void save()} disabled={!dirty || update.isPending || editingId !== null}>
          {update.isPending ? 'Đang lưu…' : 'Lưu thay đổi'}
        </Button>
      </div>

      <ConfirmDialog
        open={Boolean(deleteTarget)}
        onOpenChange={(open) => !open && setDeleteTarget(null)}
        title={`Xóa nhóm “${deleteTarget?.name || ''}”?`}
        description="Nhóm sẽ được gỡ khỏi các luồng đang dùng. Thay đổi chỉ có hiệu lực sau khi bạn bấm Lưu thay đổi."
        confirmLabel="Xóa nhóm"
        tone="danger"
        onConfirm={() => {
          if (deleteTarget) removeDestination(deleteTarget.id);
          setDeleteTarget(null);
        }}
      />
      <ConfirmDialog
        open={blocker.state === 'blocked'}
        onOpenChange={(o) => {
          if (!o && blocker.state === 'blocked') blocker.reset?.();
        }}
        tone="warning"
        title={t('common.unsavedChanges', 'Rời trang khi chưa lưu?')}
        description={t('settings.system.switchTabDesc', { label: 'Telegram' })}
        confirmLabel={t('settings.system.leave')}
        cancelLabel={t('settings.system.stay')}
        onConfirm={() => blocker.proceed?.()}
      />
    </div>
  );
}

type FieldType =
  | 'text'
  | 'password'
  | 'number'
  | 'bool'
  | 'textarea'
  | 'color'
  | 'asset_logo'
  | 'asset_favicon';

const FIELD_SCHEMA: Record<
  string,
  { key: string; label: string; labelKey?: string; type?: FieldType }[]
> = {
  branding: [
    { key: 'app_name', label: 'Tên ứng dụng', labelKey: 'admin.systemSettings.field.appName' },
    { key: 'logo_url', label: 'Logo', type: 'asset_logo' },
    { key: 'favicon_url', label: 'Favicon', type: 'asset_favicon' },
    { key: 'primary_color', label: 'Màu chủ đạo', labelKey: 'admin.systemSettings.field.primaryColor', type: 'color' },
  ],
  smtp: [
    { key: 'host', label: 'Host' },
    { key: 'port', label: 'Port', type: 'number' },
    { key: 'user', label: 'Username' },
    { key: 'password', label: 'Password', type: 'password' },
    { key: 'from', label: 'From address' },
    { key: 'use_tls', label: 'Dùng TLS', labelKey: 'admin.systemSettings.field.useTls', type: 'bool' },
  ],
  telegram: [
    { key: 'bot_token', label: 'Bot token', type: 'password' },
    { key: 'ops_chat_id', label: 'Chat ID nhận kết quả vận hành' },
  ],
  ldap: [
    { key: 'enabled', label: 'Bật LDAP', labelKey: 'admin.systemSettings.field.ldapEnabled', type: 'bool' },
    { key: 'uri', label: 'LDAP URI (ldap://host:389)' },
    { key: 'bind_dn', label: 'Bind DN' },
    { key: 'bind_password', label: 'Bind password', type: 'password' },
    { key: 'user_base_dn', label: 'User base DN' },
    { key: 'user_filter', label: 'User filter' },
    { key: 'use_tls', label: 'Dùng TLS', labelKey: 'admin.systemSettings.field.useTls', type: 'bool' },
    { key: 'cert_policy', label: 'TLS certificate policy (demand/allow/never)' },
    { key: 'default_roles', label: 'Role mặc định (CSV)', labelKey: 'admin.systemSettings.field.defaultRoles' },
  ],
};


// [P1-6 audit 2026-05-19] Balanced-paren check for LDAP filter expressions.
// RFC 4515 filters are paren-nested booleans like `(&(uid={username})(cn=*))`.
// Most operator typos are an unbalanced `(` — surface that BEFORE save so we
// don't ship a filter that crashes user logins at runtime. Stack-counter is
// sufficient; full RFC 4515 parsing isn't worth the bytes pre-tag.
function isBalancedParens(s: string): boolean {
  let depth = 0;
  for (const ch of s) {
    if (ch === '(') depth += 1;
    else if (ch === ')') {
      depth -= 1;
      if (depth < 0) return false;
    }
  }
  return depth === 0;
}

function isEqualShallow(a: Record<string, unknown>, b: Record<string, unknown>): boolean {
  const ak = Object.keys(a);
  const bk = Object.keys(b);
  if (ak.length !== bk.length) return false;
  for (const k of ak) {
    if (a[k] !== b[k]) return false;
  }
  return true;
}

// [audit 2026-05-31] Seed mọi field định nghĩa trong schema vào items với
// giá trị mặc định nếu thiếu (bool→false). Lý do: bool field (vd use_tls) chưa
// được toggle thì KHÔNG nằm trong items → save bỏ sót → DB thiếu key → backend
// resolve_smtp fallback default True → STARTTLS fail dù UI toggle hiển thị Tắt
// ("Test pass nhưng alert thật không gửi"). Seed cả baseline + items để không
// gây dirty giả. Giữ value đã có; chỉ điền field còn thiếu.
function _seedSchemaDefaults(
  section: string,
  src: Record<string, unknown>,
): Record<string, unknown> {
  const schema = FIELD_SCHEMA[section] ?? [];
  const out: Record<string, unknown> = { ...src };
  if (section === 'telegram' && !out.ops_chat_id && out.test_chat_id) {
    out.ops_chat_id = out.test_chat_id;
  }
  for (const f of schema) {
    if (!(f.key in out)) {
      out[f.key] = f.type === 'bool' ? false : '';
    }
  }
  return out;
}

function SectionEditor({
  section,
  initial,
  onDirtyChange,
}: {
  section: string;
  initial: SectionOut;
  onDirtyChange: (dirty: boolean) => void;
}) {
  const { t } = useTranslation();
  const sectionLabel = t(`settings.system.section.${section}`, section.toUpperCase());
  const [baseline, setBaseline] = useState<Record<string, unknown>>(
    () => _seedSchemaDefaults(section, initial?.items ?? {}),
  );
  const [items, setItems] = useState<Record<string, unknown>>(
    () => _seedSchemaDefaults(section, initial?.items ?? {}),
  );
  useEffect(() => {
    const seeded = _seedSchemaDefaults(section, initial?.items ?? {});
    setBaseline(seeded);
    setItems(seeded);
  }, [initial, section]);
  const update = useUpdateSection();

  const schema = FIELD_SCHEMA[section] ?? [];
  const dirty = !isEqualShallow(items, baseline);

  // Propagate dirty up so the page can prompt before tab/route switches.
  useEffect(() => {
    onDirtyChange(dirty);
  }, [dirty, onDirtyChange]);

  const blocker = useUnsavedChanges(dirty, { watchParams: ['tab'] });

  const onSave = async () => {
    // [P1-6 audit 2026-05-19] Block save when LDAP `user_filter` has
    // unbalanced parens. Without this the operator only finds out at LDAP
    // test time (or worse, when a real user fails to log in).
    if (section === 'ldap') {
      const filter = String(items.user_filter ?? '');
      if (filter && !isBalancedParens(filter)) {
        toast.error(t('admin.ldap.filterSyntaxError'));
        return;
      }
    }
    try {
      await update.mutateAsync({ section, items });
      setBaseline(items);
      onDirtyChange(false);
      toast.success(t('settings.system.saved'));
    } catch {
      toast.error(t('settings.system.saveFailed'));
    }
  };

  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-base flex items-center gap-2">
          {sectionLabel}
          {dirty && <Badge variant="warning">{t('settings.system.dirty')}</Badge>}
        </CardTitle>
      </CardHeader>
      <CardContent className="space-y-4">
        {section === 'telegram' && (
          <div className="rounded-md border border-sky-300/60 bg-sky-50 p-3 text-sm dark:bg-sky-950/20">
            Kênh này nhận kết quả đồng bộ thư mục snapshot sau khi đối soát, gồm cả thành công và thất bại.
            Hãy lưu cấu hình trước, sau đó bấm Kiểm tra; nút Kiểm tra sẽ gửi một tin nhắn thật
            và xác minh kênh cho các lần chạy sau.
          </div>
        )}
        <div className="grid grid-cols-2 gap-4">
          {schema.map((f) => (
            <FieldRow
              key={f.key}
              label={f.labelKey ? t(f.labelKey, f.label) : f.label}
              type={f.type ?? 'text'}
              value={items[f.key]}
              onChange={(v) => setItems((cur) => ({ ...cur, [f.key]: v }))}
            />
          ))}
        </div>
        <div className="flex justify-between">
          <SectionTester section={section} items={items} unsaved={dirty} />
          <div className="flex items-center gap-2">
            {dirty && (
              <Button
                variant="ghost"
                onClick={() => setItems(baseline)}
                disabled={update.isPending}
              >
                {t('settings.system.discard')}
              </Button>
            )}
            <Button onClick={onSave} disabled={update.isPending || !dirty}>
              {t('settings.system.save')}
            </Button>
          </div>
        </div>
      </CardContent>

      <ConfirmDialog
        open={blocker.state === 'blocked'}
        onOpenChange={(o) => {
          if (!o && blocker.state === 'blocked') blocker.reset?.();
        }}
        tone="warning"
        title={t('common.unsavedChanges', 'Rời trang khi chưa lưu?')}
        description={t('settings.system.switchTabDesc', { label: sectionLabel })}
        confirmLabel={t('settings.system.leave')}
        cancelLabel={t('settings.system.stay')}
        onConfirm={() => blocker.proceed?.()}
      />
    </Card>
  );
}

function FieldRow({
  label,
  type,
  value,
  onChange,
}: {
  label: string;
  type: FieldType;
  value: unknown;
  onChange: (v: unknown) => void;
}) {
  const { t } = useTranslation();
  // Branding asset uploads — file picker + preview thumbnail. Trả URL public
  // sau upload và auto-fill cùng field URL như paste tay.
  if (type === 'asset_logo' || type === 'asset_favicon') {
    return (
      <BrandingAssetUpload
        kind={type === 'asset_logo' ? 'logo' : 'favicon'}
        label={label}
        value={typeof value === 'string' ? value : ''}
        onChange={onChange}
      />
    );
  }
  return (
    <div className="space-y-1">
      <Label>{label}</Label>
      {type === 'bool' ? (
        <div className="flex items-center gap-2">
          <Switch checked={Boolean(value)} onCheckedChange={onChange} />
          <span className="text-sm text-muted-foreground">{value ? t('admin.systemSettings.on') : t('admin.systemSettings.off')}</span>
        </div>
      ) : type === 'color' ? (
        <div className="flex items-center gap-2">
          <Input
            type="color"
            className="h-9 w-14 cursor-pointer p-1"
            value={typeof value === 'string' && /^#[0-9a-f]{6}$/i.test(value) ? value : '#000000'}
            onChange={(e) => onChange(e.target.value)}
          />
          <Input
            type="text"
            className="flex-1 font-mono"
            placeholder="#000000"
            value={value === null || value === undefined ? '' : String(value)}
            onChange={(e) => onChange(e.target.value)}
          />
        </div>
      ) : (
        <Input
          type={type === 'password' ? 'password' : type === 'number' ? 'number' : 'text'}
          value={value === null || value === undefined ? '' : String(value)}
          onChange={(e) => {
            const v = e.target.value;
            if (type === 'number') onChange(v === '' ? null : Number(v));
            else onChange(v);
          }}
        />
      )}
    </div>
  );
}

function SectionTester({
  section,
  items,
  unsaved,
}: {
  section: string;
  items: Record<string, unknown>;
  unsaved: boolean;
}) {
  const { t } = useTranslation();
  const [result, setResult] = useState<TestResult | null>(null);
  const tester = useTestEndpoint<Record<string, unknown>>(
    (section === 'smtp' || section === 'telegram' || section === 'ldap')
      ? section
      : 'smtp',
  );

  // [S3] Pre-flight required-field check. The set is intentionally small —
  // BE will validate the rest; we just want to give the operator a
  // pointed reason for failure (missing host vs unreachable host).
  const required = REQUIRED_FIELDS[section as SectionKey] ?? [];
  const missing = required.filter((k) => {
    const v = items[k];
    return v === undefined || v === null || (typeof v === 'string' && !v.trim());
  });

  const payload = useMemo(() => {
    if (section === 'smtp') {
      return {
        host: items.host,
        port: Number(items.port) || 587,
        user: items.user,
        password: items.password,
        use_tls: Boolean(items.use_tls),
        from_addr: items.from,
        to_addr: items.from,
      };
    }
    if (section === 'telegram') {
      return {
        bot_token: items.bot_token,
        chat_id: items.ops_chat_id,
      };
    }
    return {
      uri: items.uri,
      bind_dn: items.bind_dn,
      bind_password: items.bind_password,
      user_base_dn: items.user_base_dn,
      user_filter: items.user_filter || '(uid={username})',
      use_tls: Boolean(items.use_tls),
    };
  }, [section, items]);

  // After every hook: an early return above useMemo broke the Rules of Hooks.
  if (!['smtp', 'telegram', 'ldap'].includes(section)) return <div />;

  const run = async () => {
    // [S3] Block the request if required inputs are blank — surface a
    // localized error listing which fields are missing.
    if (missing.length > 0) {
      const msg = t('settings.system.validateMissing', {
        fields: missing.join(', '),
      });
      toast.error(msg);
      setResult({ ok: false, message: msg });
      return;
    }
    try {
      const r = await tester.mutateAsync(payload);
      setResult(r);
      if (r.ok) toast.success(r.message || t('settings.system.testResultOk'));
      else toast.error(r.message);
    } catch (e) {
      setResult({ ok: false, message: extractApiError(e) });
    }
  };

  return (
    <div className="flex flex-1 items-start gap-3">
      <Button
        variant="outline"
        onClick={run}
        disabled={tester.isPending || (section === 'telegram' && unsaved)}
        className="shrink-0"
      >
        {t('settings.system.test')}
      </Button>
      {result && (
        // [S3] Full error visible inline (not just toast). Operator can
        // copy the SMTP/LDAP/Telegram error and paste it into a ticket.
        <div
          className={
            'flex flex-1 items-start gap-2 rounded-md border px-3 py-2 text-sm ' +
            (result.ok
              ? 'border-success/30 bg-success/10 text-success'
              : 'border-destructive/30 bg-destructive/10 text-destructive')
          }
        >
          {result.ok ? (
            <CheckCircle2 className="mt-0.5 h-4 w-4 shrink-0" />
          ) : (
            <XCircle className="mt-0.5 h-4 w-4 shrink-0" />
          )}
          <pre className="whitespace-pre-wrap break-words font-mono text-xs leading-snug">
            {result.message}
          </pre>
        </div>
      )}
      {!result && missing.length > 0 && (
        <div className="flex items-center gap-1.5 text-xs text-muted-foreground">
          <AlertTriangle className="h-3.5 w-3.5" />
          {t('settings.system.validateMissing', { fields: missing.join(', ') })}
        </div>
      )}
      {section === 'telegram' && unsaved && missing.length === 0 && (
        <div className="flex items-center gap-1.5 text-xs text-muted-foreground">
          <AlertTriangle className="h-3.5 w-3.5" />
          Lưu thay đổi trước khi gửi tin nhắn kiểm tra.
        </div>
      )}
    </div>
  );
}
