// NotificationsTab — Telegram setup + watch list + pause toggle.
import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { toast } from 'sonner';
import { toastApiError } from '@/lib/apiError';
import { CheckCircle2, CircleSlash, Trash2 } from 'lucide-react';
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from '@/components/ui/card';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { Switch } from '@/components/ui/switch';
import { Badge } from '@/components/ui/badge';
import { Skeleton } from '@/components/ui/skeleton';
import { ConfirmDialog } from '@/components/ui/confirm-dialog';
import {
  useMute,
  useNotificationChannels,
  useRequestTelegramVerify,
  useSubscription,
  useUnmute,
  useUnwatch,
  useUpdateSubscription,
  useVerifyTelegram,
  useWatch,
} from '@/hooks/useNotifications';
import { Link } from 'react-router-dom';
import { useAuthStore } from '@/stores/authStore';
import { hasRole } from '@/lib/roles';

export function NotificationsTab() {
  const { t } = useTranslation();
  const { data: sub, isLoading } = useSubscription();
  const { data: channels } = useNotificationChannels();
  const user = useAuthStore((st) => st.user);
  const isAdmin = hasRole(user, 'admin');
  const updateSub = useUpdateSubscription();
  const requestVerify = useRequestTelegramVerify();
  const verify = useVerifyTelegram();
  const unwatch = useUnwatch();
  const unmute = useUnmute();
  // UX_EVALUATION fix #10 — re-add hooks for Undo toast actions
  const watch = useWatch();
  const mute = useMute();

  const [chatId, setChatId] = useState('');
  const [code, setCode] = useState('');
  // Pending pause toggle awaiting confirmation; null = no pending change.
  const [pendingPause, setPendingPause] = useState<boolean | null>(null);

  if (isLoading || !sub) {
    return (
      <Card>
        <CardContent className="space-y-3 p-6">
          <Skeleton className="h-5 w-1/3" />
          <Skeleton className="h-4 w-full" />
          <Skeleton className="h-4 w-3/4" />
          <Skeleton className="h-9 w-32" />
        </CardContent>
      </Card>
    );
  }

  const saveChatId = () => {
    if (!chatId.trim()) return;
    updateSub.mutate(
      { telegram_chat_id: chatId.trim() },
      {
        onSuccess: () => toast.success(t('settings.notif.chatIdSaved')),
        onError: (e: unknown) =>
          toastApiError(e, t('settings.notif.chatIdSaveFailed', 'Lưu Telegram chat ID thất bại')),
      },
    );
  };

  const sendCode = () => {
    requestVerify.mutate(undefined, {
      onSuccess: () => toast.success(t('settings.notif.codeSent')),
      onError: (e: unknown) =>
        toastApiError(e, t('settings.notif.sendCodeFailed', 'Gửi mã xác thực thất bại')),
    });
  };

  const submitCode = () => {
    if (!code.trim()) return;
    verify.mutate(code.trim(), {
      onSuccess: (r) => {
        if (r.verified) {
          toast.success(t('settings.notif.verified'));
          setCode('');
        } else {
          toast.error(r.error || t('settings.notif.invalidCode'));
        }
      },
      onError: (e: unknown) =>
        toastApiError(e, t('settings.notif.verifyFailed', 'Xác thực Telegram thất bại')),
    });
  };

  const togglePause = (paused: boolean) => {
    setPendingPause(paused);
  };

  return (
    <div className="space-y-4">
      {/* Admin: the platform-wide subscription matrix (who gets which event)
          lived at /admin/notifications/matrix with no link to it. */}
      {isAdmin && (
        <Link to="/admin/notifications/matrix" className="inline-block text-xs text-primary hover:underline">
          {t('settings.notifications.openMatrix', 'Ma trận đăng ký thông báo toàn hệ thống →')}
        </Link>
      )}
      {/* Where alerts actually arrive. A channel the platform has no server
          for used to fail silently on every alert (2026-12-02), so say it. */}
      <Card>
        <CardHeader className="pb-3">
          <CardTitle>{t('settings.notif.channelsTitle')}</CardTitle>
        </CardHeader>
        <CardContent>
          <ul className="divide-y text-sm">
            <ChannelRow
              label={t('settings.notif.channelInApp')}
              ok
              detail={t('settings.notif.channelAlwaysOn')}
            />
            <ChannelRow
              label={t('settings.notif.channelEmail')}
              ok={!!channels?.email}
              loading={!channels}
              detail={
                channels?.email
                  ? user?.email ?? ''
                  : t('settings.notif.channelNoSmtp')
              }
              fixLink={isAdmin && channels && !channels.email ? '/settings?tab=system&sub=smtp' : undefined}
            />
            <ChannelRow
              label={t('settings.notif.telegram')}
              ok={!!channels?.telegram && sub.telegram_verified}
              loading={!channels}
              detail={
                !channels?.telegram
                  ? t('settings.notif.channelNoBot')
                  : sub.telegram_verified
                    ? sub.telegram_chat_id ?? ''
                    : t('settings.notif.channelNotVerified')
              }
              fixLink={isAdmin && channels && !channels.telegram ? '/settings?tab=system&sub=telegram' : undefined}
            />
          </ul>
        </CardContent>
      </Card>

      {/* Pause */}
      <Card>
        <CardHeader>
          <CardTitle>{t('settings.notif.pauseTitle')}</CardTitle>
          <CardDescription>{t('settings.notif.pauseDesc')}</CardDescription>
        </CardHeader>
        <CardContent className="flex items-center gap-3">
          <Switch checked={sub.paused} onCheckedChange={togglePause} />
          <span className="text-sm">
            {sub.paused ? t('settings.notif.paused') : t('settings.notif.active')}
          </span>
        </CardContent>
      </Card>

      {/* Telegram */}
      <Card>
        <CardHeader>
          <CardTitle className="flex items-center gap-2">
            {t('settings.notif.telegram')}
            {sub.telegram_verified && (
              <Badge variant="outline" className="bg-emerald-100 text-emerald-700 dark:bg-emerald-900/30 dark:text-emerald-300 border-0">
                <CheckCircle2 className="mr-1 h-3 w-3" /> {t('settings.notif.telegramVerified')}
              </Badge>
            )}
          </CardTitle>
          <CardDescription>{t('settings.notif.telegramDesc')}</CardDescription>
        </CardHeader>
        <CardContent className="space-y-4">
          <div className="space-y-2">
            <Label htmlFor="chat-id">{t('settings.notif.chatIdLabel')}</Label>
            <div className="flex gap-2">
              <Input
                id="chat-id"
                placeholder={sub.telegram_chat_id || t('settings.notif.chatIdPlaceholder')}
                value={chatId}
                onChange={(e) => setChatId(e.target.value)}
              />
              <Button onClick={saveChatId} disabled={updateSub.isPending}>
                {t('settings.notif.save')}
              </Button>
            </div>
            {sub.telegram_chat_id && (
              <p className="text-xs text-muted-foreground">
                {t('settings.notif.savedAs', { value: sub.telegram_chat_id })}
              </p>
            )}
          </div>

          {sub.telegram_chat_id && !sub.telegram_verified && (
            <div className="space-y-2">
              <Button
                variant="outline"
                size="sm"
                onClick={sendCode}
                disabled={requestVerify.isPending}
              >
                {requestVerify.isPending
                  ? t('settings.notif.sendingCode')
                  : t('settings.notif.sendCode')}
              </Button>
              <div className="flex gap-2">
                <Input
                  placeholder={t('settings.notif.codePlaceholder')}
                  value={code}
                  onChange={(e) => setCode(e.target.value)}
                  inputMode="numeric"
                  maxLength={6}
                />
                <Button onClick={submitCode} disabled={verify.isPending}>
                  {t('settings.notif.verify')}
                </Button>
              </div>
            </div>
          )}
        </CardContent>
      </Card>

      {/* Watch list */}
      <Card>
        <CardHeader>
          <CardTitle>
            {t('settings.notif.watchTitle', { count: sub.watch_list.length })}
          </CardTitle>
          <CardDescription>{t('settings.notif.watchDesc')}</CardDescription>
        </CardHeader>
        <CardContent>
          {sub.watch_list.length === 0 ? (
            <p className="text-sm text-muted-foreground">{t('settings.notif.watchEmpty')}</p>
          ) : (
            <ul className="space-y-1">
              {sub.watch_list.map((w) => (
                <li
                  key={`${w.resource_type}:${w.resource_id}`}
                  className="flex items-center justify-between rounded border px-3 py-2 text-sm"
                >
                  <div>
                    <Badge variant="outline" className="mr-2 text-[10px]">
                      {w.resource_type}
                    </Badge>
                    {w.resource_name || w.resource_id}
                  </div>
                  <Button
                    variant="ghost"
                    size="icon"
                    className="h-7 w-7"
                    onClick={() => {
                      const payload = {
                        resource_type: w.resource_type,
                        resource_id: w.resource_id,
                      };
                      unwatch.mutate(payload, {
                        onSuccess: () =>
                          toast.success(
                            t('settings.notif.unwatched', {
                              name: w.resource_name || w.resource_id,
                            }),
                            {
                              action: {
                                label: t('settings.notif.undo'),
                                onClick: () => watch.mutate(payload),
                              },
                            },
                          ),
                      });
                    }}
                   aria-label={t('common.delete', 'Xóa')}>
                    <Trash2 className="h-4 w-4" />
                  </Button>
                </li>
              ))}
            </ul>
          )}
        </CardContent>
      </Card>

      <ConfirmDialog
        open={pendingPause !== null}
        onOpenChange={(o) => !o && setPendingPause(null)}
        title={t('settings.notif.confirmToggleTitle')}
        description={
          pendingPause
            ? t('settings.notif.confirmPauseDesc')
            : t('settings.notif.confirmResumeDesc')
        }
        confirmLabel={
          pendingPause
            ? t('settings.notif.confirmPauseAction')
            : t('settings.notif.confirmResumeAction')
        }
        tone="default"
        onConfirm={() => {
          if (pendingPause !== null) {
            updateSub.mutate({ paused: pendingPause });
            setPendingPause(null);
          }
        }}
      />

      {/* Mute list */}
      <Card>
        <CardHeader>
          <CardTitle>
            {t('settings.notif.muteTitle', { count: sub.mute_list.length })}
          </CardTitle>
        </CardHeader>
        <CardContent>
          {sub.mute_list.length === 0 ? (
            <p className="text-sm text-muted-foreground">{t('settings.notif.muteEmpty')}</p>
          ) : (
            <ul className="space-y-1">
              {sub.mute_list.map((m) => (
                <li
                  key={`${m.resource_type}:${m.resource_id}`}
                  className="flex items-center justify-between rounded border px-3 py-2 text-sm"
                >
                  <div>
                    <Badge variant="outline" className="mr-2 text-[10px]">
                      {m.resource_type}
                    </Badge>
                    {m.resource_name || m.resource_id}
                  </div>
                  <Button
                    variant="ghost"
                    size="icon"
                    className="h-7 w-7"
                    onClick={() => {
                      const payload = {
                        resource_type: m.resource_type,
                        resource_id: m.resource_id,
                      };
                      unmute.mutate(payload, {
                        onSuccess: () =>
                          toast.success(
                            t('settings.notif.unmuted', {
                              name: m.resource_name || m.resource_id,
                            }),
                            {
                              action: {
                                label: t('settings.notif.undo'),
                                onClick: () => mute.mutate(payload),
                              },
                            },
                          ),
                      });
                    }}
                   aria-label={t('common.delete', 'Xóa')}>
                    <Trash2 className="h-4 w-4" />
                  </Button>
                </li>
              ))}
            </ul>
          )}
        </CardContent>
      </Card>
    </div>
  );
}

function ChannelRow({
  label,
  ok,
  detail,
  loading = false,
  fixLink,
}: {
  label: string;
  ok: boolean;
  detail: string;
  loading?: boolean;
  fixLink?: string;
}) {
  const { t } = useTranslation();
  return (
    <li className="flex items-center gap-2 py-2">
      {loading ? (
        <Skeleton className="h-4 w-4 rounded-full" />
      ) : ok ? (
        <CheckCircle2 className="h-4 w-4 shrink-0 text-success" />
      ) : (
        <CircleSlash className="h-4 w-4 shrink-0 text-muted-foreground" />
      )}
      <span className="w-32 shrink-0 whitespace-nowrap font-medium">{label}</span>
      <span className="min-w-0 flex-1 truncate text-muted-foreground">{loading ? '' : detail}</span>
      {fixLink && (
        <Link to={fixLink} className="shrink-0 text-xs text-primary hover:underline">
          {t('settings.notif.channelConfigure')}
        </Link>
      )}
    </li>
  );
}
