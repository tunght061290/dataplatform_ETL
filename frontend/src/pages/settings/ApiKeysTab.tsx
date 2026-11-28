import { useEffect, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Check, Copy, Key, Loader2, Plus, Trash2 } from 'lucide-react';
import { toastApiError } from '@/lib/apiError';
import { toast } from 'sonner';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import { Skeleton } from '@/components/ui/skeleton';
import { useTokens, useCreateToken, useDeleteToken, type TokenCreatedOut } from '@/hooks/usePat';
import { Checkbox } from '@/components/ui/checkbox';
import { formatDateTime } from '@/lib/formatters';
import { safeClipboardWrite } from '@/lib/utils';

export function ApiKeysTab() {
  const { t } = useTranslation();
  const { data: tokens, isLoading } = useTokens();
  const createMu = useCreateToken();
  const deleteMu = useDeleteToken();

  const [createOpen, setCreateOpen] = useState(false);
  const [newToken, setNewToken] = useState<TokenCreatedOut | null>(null);
  const [deleteId, setDeleteId] = useState<string | null>(null);

  const handleDelete = async () => {
    if (!deleteId) return;
    try {
      await deleteMu.mutateAsync(deleteId);
      toast.success(t('settings.pat.deleted', 'Đã xóa token'));
    } catch {
      toast.error(t('settings.pat.deleteFail', 'Xóa thất bại'));
    }
    setDeleteId(null);
  };

  return (
    <div className="space-y-4">
      <Card>
        <CardHeader className="flex flex-row items-center justify-between space-y-0">
          <div>
            <CardTitle>{t('settings.pat.title', 'API Keys')}</CardTitle>
            <p className="text-sm text-muted-foreground mt-1">
              {t('settings.pat.desc', 'Token xác thực cho CI/CD, scripts, notebooks. Gửi kèm header Authorization: Bearer dp_pat_...')}
            </p>
          </div>
          <Button size="sm" onClick={() => setCreateOpen(true)}>
            <Plus className="mr-1 h-4 w-4" />
            {t('settings.pat.create', 'Tạo token')}
          </Button>
        </CardHeader>
        <CardContent className="p-0">
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>{t('settings.pat.name', 'Tên')}</TableHead>
                <TableHead>{t('settings.pat.prefix', 'Token')}</TableHead>
                <TableHead>{t('settings.pat.expires', 'Hết hạn')}</TableHead>
                <TableHead>{t('settings.pat.lastUsed', 'Dùng lần cuối')}</TableHead>
                <TableHead>{t('settings.pat.created', 'Tạo lúc')}</TableHead>
                <TableHead className="w-10" />
              </TableRow>
            </TableHeader>
            <TableBody>
              {isLoading && (
                <TableRow>
                  <TableCell colSpan={6}>
                    <Skeleton className="h-8 w-full" />
                  </TableCell>
                </TableRow>
              )}
              {!isLoading && tokens?.length === 0 && (
                <TableRow>
                  <TableCell colSpan={6} className="text-center text-muted-foreground py-8">
                    <Key className="h-8 w-8 mx-auto mb-2 opacity-30" />
                    {t('settings.pat.empty', 'Chưa có token nào')}
                  </TableCell>
                </TableRow>
              )}
              {/* [M10-M2 audit round 3] Enhanced token rows: name + prefix + created_at
                  shown together so user can distinguish multiple tokens at a glance */}
              {tokens?.map((tok) => {
                const expired = tok.expires_at && new Date(tok.expires_at) < new Date();
                return (
                  <TableRow key={tok.id}>
                    <TableCell>
                      <div className="font-medium">{tok.name}</div>
                      <div className="text-[10px] text-muted-foreground">
                        {t('settings.pat.createdAtPrefix', 'Tạo')}: {formatDateTime(tok.created_at)}
                      </div>
                    </TableCell>
                    <TableCell className="font-mono text-xs text-muted-foreground">
                      {tok.prefix}...
                    </TableCell>
                    <TableCell className={expired ? 'text-destructive' : ''}>
                      {tok.expires_at
                        ? (expired ? t('settings.pat.expiredPrefix', 'Đã hết hạn · ') : '') + formatDateTime(tok.expires_at)
                        : t('settings.pat.noExpiry', 'Không hết hạn')}
                    </TableCell>
                    <TableCell className="text-muted-foreground">
                      {tok.last_used_at ? formatDateTime(tok.last_used_at) : '—'}
                    </TableCell>
                    <TableCell className="text-muted-foreground">
                      {formatDateTime(tok.created_at)}
                    </TableCell>
                    <TableCell>
                      <Button
                        variant="ghost"
                        size="icon"
                        className="h-7 w-7 text-destructive"
                        onClick={() => setDeleteId(tok.id)}
                       aria-label={t('common.delete', 'Xóa')}>
                        <Trash2 className="h-4 w-4" />
                      </Button>
                    </TableCell>
                  </TableRow>
                );
              })}
            </TableBody>
          </Table>
        </CardContent>
      </Card>

      <CreateTokenDialog
        open={createOpen}
        onOpenChange={setCreateOpen}
        onCreate={async (name, days) => {
          // Errors reported here: the failed create used to surface only as
          // an unhandled promise rejection (dialog stuck, nothing shown).
          try {
            const result = await createMu.mutateAsync({
              name,
              expires_in_days: days,
            });
            setCreateOpen(false);
            setNewToken(result);
          } catch (e: unknown) {
            toastApiError(e, t('settings.pat.createFailed', 'Tạo token thất bại'));
            throw e;
          }
        }}
        loading={createMu.isPending}
      />

      <ShowTokenDialog token={newToken} onClose={() => setNewToken(null)} />

      <Dialog open={deleteId !== null} onOpenChange={(o) => !o && setDeleteId(null)}>
        <DialogContent className="sm:max-w-md">
          <DialogHeader>
            <DialogTitle>{t('settings.pat.confirmDelete', 'Xóa token?')}</DialogTitle>
            <DialogDescription>
              {t('settings.pat.confirmDeleteDesc', 'Token bị xóa sẽ không thể sử dụng nữa. Hành động không thể hoàn tác.')}
            </DialogDescription>
          </DialogHeader>
          <DialogFooter>
            <Button variant="ghost" onClick={() => setDeleteId(null)}>
              {t('common.cancel', 'Hủy')}
            </Button>
            <Button variant="destructive" onClick={handleDelete} disabled={deleteMu.isPending}>
              {deleteMu.isPending ? <Loader2 className="h-4 w-4 animate-spin mr-1" /> : null}
              {t('common.delete', 'Xóa')}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </div>
  );
}

function CreateTokenDialog({
  open,
  onOpenChange,
  onCreate,
  loading,
}: {
  open: boolean;
  onOpenChange: (o: boolean) => void;
  onCreate: (name: string, days: number | null) => Promise<void>;
  loading: boolean;
}) {
  const { t } = useTranslation();
  const [name, setName] = useState('');
  const [expiry, setExpiry] = useState('90');

  // [2026-05-31] Reset form mỗi lần MỞ dialog — robust hơn reset-on-close vì
  // nút "Hủy" gọi thẳng prop onOpenChange(false) (bypass wrapper bên dưới),
  // nên reset-on-close không chạy cho nhánh Hủy → mở lại còn tên cũ.
  useEffect(() => {
    if (open) {
      setName('');
      setExpiry('90');
    }
  }, [open]);

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!name.trim()) {
      toast.error(t('settings.pat.nameRequired', 'Tên token là bắt buộc'));
      return;
    }
    const days = expiry === 'never' ? null : Number(expiry);
    try {
      await onCreate(name.trim(), days);
    } catch {
      return; // already reported; keep the form so the user can retry
    }
    setName('');
    setExpiry('90');
  };

  return (
    <Dialog
      open={open}
      onOpenChange={(o) => {
        // [2026-05-31] Reset form khi đóng (cancel/X) — trước chỉ reset sau khi
        // tạo thành công nên mở lại còn tên cũ.
        if (!o) {
          setName('');
          setExpiry('90');
        }
        onOpenChange(o);
      }}
    >
      <DialogContent className="sm:max-w-md">
        <DialogHeader>
          <DialogTitle>{t('settings.pat.createTitle', 'Tạo API Key')}</DialogTitle>
          <DialogDescription>
            {t('settings.pat.createDesc', 'Token chỉ hiển thị 1 lần sau khi tạo. Hãy copy ngay.')}
          </DialogDescription>
        </DialogHeader>
        <form onSubmit={handleSubmit} className="space-y-3">
          <div className="space-y-1">
            <Label htmlFor="pat-name">{t('settings.pat.name', 'Tên')}</Label>
            <Input
              id="pat-name"
              placeholder="CI/CD pipeline, notebook..."
              value={name}
              onChange={(e) => setName(e.target.value)}
              required
            />
          </div>
          <div className="space-y-1">
            <Label>{t('settings.pat.expiry', 'Thời hạn')}</Label>
            <Select value={expiry} onValueChange={setExpiry}>
              <SelectTrigger>
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value="30">{t('settings.pat.expiryDays', { days: 30, defaultValue: '30 ngày' })}</SelectItem>
                <SelectItem value="90">{t('settings.pat.expiryDays', { days: 90, defaultValue: '90 ngày' })}</SelectItem>
                <SelectItem value="180">{t('settings.pat.expiryDays', { days: 180, defaultValue: '180 ngày' })}</SelectItem>
                <SelectItem value="365">{t('settings.pat.expiryDays', { days: 365, defaultValue: '365 ngày' })}</SelectItem>
                <SelectItem value="never">{t('settings.pat.noExpiry', 'Không hết hạn')}</SelectItem>
              </SelectContent>
            </Select>
          </div>
          <DialogFooter>
            <Button type="button" variant="ghost" onClick={() => onOpenChange(false)}>
              {t('common.cancel', 'Hủy')}
            </Button>
            <Button type="submit" disabled={loading}>
              {loading ? <Loader2 className="h-4 w-4 animate-spin mr-1" /> : null}
              {t('settings.pat.create', 'Tạo token')}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}

// [S4] One-time secrets shouldn't linger in browser memory longer than
// necessary. After the user copies the token (or after 30s, whichever
// comes first), we clear the in-memory copy so closing/reopening the
// dialog can't accidentally re-reveal it. Pattern matches GitHub PAT
// and Linear API key dialogs.
const AUTO_CLEAR_MS = 30_000;

function ShowTokenDialog({
  token,
  onClose,
}: {
  token: TokenCreatedOut | null;
  onClose: () => void;
}) {
  const { t } = useTranslation();
  const [copied, setCopied] = useState(false);
  const [secondsLeft, setSecondsLeft] = useState(AUTO_CLEAR_MS / 1000);
  /* [M10-C3 audit round 3] "Giữ mở" toggle — pause countdown so CI/CD
     users don't lose the token while distracted. They can still close
     the modal manually at any time. */
  const [keepOpen, setKeepOpen] = useState(false);
  const keepOpenRef = useRef(keepOpen);
  keepOpenRef.current = keepOpen;

  // Reset countdown whenever a new token is shown.
  useEffect(() => {
    if (!token) return;
    setCopied(false);
    setKeepOpen(false);
    setSecondsLeft(AUTO_CLEAR_MS / 1000);
  }, [token]);

  // Tick a visible countdown so the user knows the secret is ephemeral.
  // When it hits 0, close the dialog (which clears the token from state).
  // [M10-C3 audit round 3] Skip tick when keepOpen is active.
  useEffect(() => {
    if (!token) return;
    if (keepOpenRef.current) return;
    if (secondsLeft <= 0) {
      toast.message(t('settings.pat.autoCleared'));
      onClose();
      return;
    }
    const id = window.setTimeout(() => setSecondsLeft((s) => s - 1), 1000);
    return () => window.clearTimeout(id);
  }, [token, secondsLeft, keepOpen, onClose, t]);

  const copyToken = async () => {
    if (!token) return;
    // safeClipboardWrite: navigator.clipboard is undefined on plain-HTTP LAN
    // hosts, which threw and lost the one-time secret.
    const ok = await safeClipboardWrite(token.token);
    try {
      if (!ok) throw new Error('clipboard');
      setCopied(true);
      toast.success(t('settings.pat.copied', 'Đã copy token'));
      // Tighten the countdown to 5s once we know the user has the secret
      // safely in their clipboard. Don't close immediately — give them a
      // beat to verify the paste. Skip if keepOpen is active.
      if (!keepOpenRef.current) {
        setSecondsLeft((s) => Math.min(s, 5));
      }
    } catch {
      toast.error(t('settings.pat.copyFailed', 'Copy thất bại'));
    }
  };

  return (
    <Dialog open={token !== null} onOpenChange={(o) => !o && onClose()}>
      {/* The secret is shown once: a stray click outside or Esc must not
          close it — only the explicit close button does. */}
      <DialogContent
        className="sm:max-w-lg"
        onPointerDownOutside={(e) => e.preventDefault()}
        onInteractOutside={(e) => e.preventDefault()}
        onEscapeKeyDown={(e) => e.preventDefault()}
      >
        <DialogHeader>
          <DialogTitle>{t('settings.pat.createdDialogTitle', 'Token đã được tạo')}</DialogTitle>
          <DialogDescription>
            {t('settings.pat.copyWarning', 'Copy token ngay — bạn sẽ không thể xem lại sau khi đóng.')}
          </DialogDescription>
        </DialogHeader>
        {token && (
          <div className="space-y-2">
            <div className="flex items-center gap-2">
              <code className="flex-1 rounded bg-muted px-3 py-2 text-xs font-mono break-all select-all">
                {token.token}
              </code>
              <Button
                variant="outline"
                size="icon"
                onClick={copyToken}
                aria-label={t('common.copy', 'Sao chép')}
                className={copied ? 'text-success' : undefined}
              >
                {copied ? <Check className="h-4 w-4" /> : <Copy className="h-4 w-4" />}
              </Button>
            </div>
            <p className="text-xs text-muted-foreground">
              {/* keepOpen first: with "Giữ mở" on, the countdown text was wrong. */}
              {keepOpen
                ? t('settings.pat.keepOpenActive', 'Đếm ngược tạm dừng — đóng thủ công khi xong.')
                : copied && secondsLeft > 0
                  ? t('settings.pat.copiedCountdown', { seconds: secondsLeft })
                  : copied
                    ? t('settings.pat.autoCleared')
                    : `${t('settings.pat.copyWarning', 'Copy token ngay — bạn sẽ không thể xem lại sau khi đóng.')} (${secondsLeft}s)`}
            </p>
            {/* [M10-C3 audit round 3] Keep-open checkbox */}
            <div className="flex items-center gap-2">
              <Checkbox
                id="keep-open"
                checked={keepOpen}
                onCheckedChange={(v) => setKeepOpen(v === true)}
              />
              <Label htmlFor="keep-open" className="cursor-pointer text-xs">
                {t('settings.pat.keepOpen', 'Giữ mở')}
              </Label>
            </div>
            {/* [P1-7 audit 2026-05-19] Plaintext token remains in DevTools Network
                tab as long as the dialog response stays in browser history. We
                can't strip that — but we can tell the operator not to make it
                worse via screenshots. */}
            <p className="text-xs text-muted-foreground mt-1">
              {t('settings.pat.doNotScreenshot', 'Không chụp màn hình hoặc chia sẻ token này. Chỉ hiển thị một lần.')}
            </p>
          </div>
        )}
        <DialogFooter>
          <Button onClick={onClose}>{t('common.close', 'Đóng')}</Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
