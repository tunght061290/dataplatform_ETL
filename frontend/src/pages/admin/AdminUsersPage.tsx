import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { toast } from 'sonner';
import { toastApiError } from '@/lib/apiError';
import { useSearchParams } from 'react-router-dom';
import { Key, MoreHorizontal, Pencil, Plus, Power, PowerOff, SearchX, Trash2 } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { Badge } from '@/components/ui/badge';
import { Card, CardContent } from '@/components/ui/card';
import { Avatar, AvatarFallback } from '@/components/ui/avatar';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { ConfirmDialog } from '@/components/ui/confirm-dialog';
import { SearchWithSuggestions } from '@/components/ui/search-with-suggestions';
import { TableSkeleton } from '@/components/ui/table-skeleton';
import { useDebounce } from '@/hooks/useDebounce';
import { useDeleteUser, useToggleUserActive, useUsers } from '@/hooks/useUsers';
import { useAuthStore } from '@/stores/authStore';
import { formatRelative } from '@/lib/formatters';
import { cn } from '@/lib/utils';
import type { User } from '@/types/user';
import UserFormDialog from './UserFormDialog';
import ResetPasswordDialog from './ResetPasswordDialog';

// Deterministic avatar tone — stable per username so admins can scan the
// list by color, but tone is decorative (accessibility relies on initials +
// full name text, not color).
const AVATAR_TONES = [
  'bg-blue-100 text-blue-700 dark:bg-blue-900/40 dark:text-blue-200',
  'bg-emerald-100 text-emerald-700 dark:bg-emerald-900/40 dark:text-emerald-200',
  'bg-amber-100 text-amber-700 dark:bg-amber-900/40 dark:text-amber-200',
  'bg-rose-100 text-rose-700 dark:bg-rose-900/40 dark:text-rose-200',
  'bg-violet-100 text-violet-700 dark:bg-violet-900/40 dark:text-violet-200',
  'bg-cyan-100 text-cyan-700 dark:bg-cyan-900/40 dark:text-cyan-200',
  'bg-fuchsia-100 text-fuchsia-700 dark:bg-fuchsia-900/40 dark:text-fuchsia-200',
];
function pickTone(seed: string): string {
  let h = 0;
  for (let i = 0; i < seed.length; i++) h = (h * 31 + seed.charCodeAt(i)) | 0;
  return AVATAR_TONES[Math.abs(h) % AVATAR_TONES.length];
}
function initialsOf(fullName: string, username: string): string {
  const src = (fullName || '').trim();
  if (src) {
    const parts = src.split(/\s+/).filter(Boolean);
    if (parts.length >= 2) {
      return (parts[0][0] + parts[parts.length - 1][0]).toUpperCase();
    }
    return src.slice(0, 2).toUpperCase();
  }
  return (username || '?').slice(0, 2).toUpperCase();
}

// Role → badge tone. Admin/steward are elevated privileges → warmer colors
// so they pop when scanning a page of viewers/analysts.
function roleTone(role: string): 'danger' | 'warning' | 'info' | 'secondary' {
  const r = role.toLowerCase();
  if (r === 'admin' || r === 'superadmin') return 'danger';
  if (r === 'steward' || r === 'de') return 'warning';
  if (r === 'analyst' || r === 'engineer') return 'info';
  return 'secondary';
}

export default function AdminUsersPage() {
  const { t } = useTranslation();
  const me = useAuthStore((s) => s.user);
  // 2026-05-18 Search Audit FE-B1+B3: URL-persisted query + page, debounced
  // 300ms so each keystroke doesn't refetch (server-side `q` filter hits the
  // pg_trgm GIN index from migration 041 — cheap, but no need to be wasteful).
  const [searchParams, setSearchParams] = useSearchParams();
  const urlQ = searchParams.get('q') ?? '';
  const urlPage = Math.max(1, Number(searchParams.get('page') ?? '1') || 1);
  const [query, setQuery] = useState(urlQ);
  const debouncedQuery = useDebounce(query, 300);

  const setUrlState = (next: { q?: string; page?: number }) => {
    const params = new URLSearchParams(searchParams);
    if (next.q !== undefined) {
      if (next.q) params.set('q', next.q);
      else params.delete('q');
    }
    if (next.page !== undefined) {
      if (next.page > 1) params.set('page', String(next.page));
      else params.delete('page');
    }
    setSearchParams(params, { replace: true });
  };

  // Reset page → 1 when user types a new query (avoid landing on an empty
  // page e.g. user was on page 5 with no filter, then filters down to 7 rows).
  const onQueryChange = (next: string) => {
    setQuery(next);
    setUrlState({ q: next, page: 1 });
  };

  const setPage = (next: number) => setUrlState({ page: next });
  const page = urlPage;
  const { data, isLoading } = useUsers(page, 20, debouncedQuery);
  const [editTarget, setEditTarget] = useState<User | null>(null);
  const [dialogOpen, setDialogOpen] = useState(false);
  const [deleteTarget, setDeleteTarget] = useState<User | null>(null);
  const [toggleTarget, setToggleTarget] = useState<User | null>(null);
  const [resetPwdTarget, setResetPwdTarget] = useState<User | null>(null);
  const toggleMut = useToggleUserActive();
  const deleteMut = useDeleteUser();

  const openCreate = () => {
    setEditTarget(null);
    setDialogOpen(true);
  };

  const openEdit = (u: User) => {
    setEditTarget(u);
    setDialogOpen(true);
  };

  const confirmToggle = async () => {
    if (!toggleTarget) return;
    try {
      await toggleMut.mutateAsync({ id: toggleTarget.id, active: !toggleTarget.is_active });
      toast.success(toggleTarget.is_active ? t('admin.users.disabled') : t('admin.users.enabled'));
    } catch (e: unknown) {
      toastApiError(e, t('admin.users.toggleFailed', 'Đổi trạng thái user thất bại'));
      throw e;
    }
  };

  const confirmDelete = async () => {
    if (!deleteTarget) return;
    try {
      await deleteMut.mutateAsync(deleteTarget.id);
      toast.success(t('admin.users.deleted'));
    } catch (e: unknown) {
      toastApiError(e, t('admin.users.deleteFailed', 'Xóa user thất bại'));
      throw e;
    }
  };

  return (
    <div className="space-y-4">
      <div className="flex items-center justify-between">
        <div>
          <h2 className="text-xl font-semibold">{t('admin.users.title')}</h2>
          <p className="text-sm text-muted-foreground">{t('admin.users.subtitle')}</p>
        </div>
        <Button onClick={openCreate}>
          <Plus className="mr-2 h-4 w-4" />
          {t('admin.users.create')}
        </Button>
      </div>

      <Card>
        {/* Toolbar — 1 hàng: search chiếm phần lớn, đếm tổng bên phải.
            Bỏ CardHeader riêng để tiết kiệm 1 dòng dọc; tổng số dời sang
            cạnh phải giúp mắt luôn thấy "context" không phải scroll lên. */}
        <div className="flex flex-col gap-3 border-b px-4 py-3 sm:flex-row sm:items-center">
          <SearchWithSuggestions
            value={query}
            onValueChange={onQueryChange}
            placeholder={t('admin.users.searchPlaceholder', {
              defaultValue: 'Tìm theo username, email hoặc họ tên...',
            })}
            storageKey="search_recent_admin_users"
            className="flex-1 max-w-md"
          />
          <div className="text-sm text-muted-foreground sm:ml-auto">
            {data
              ? t('admin.users.totalCount', { count: data.total })
              : t('common.loading')}
          </div>
        </div>
        <CardContent className="p-0">
          {/* `table-fixed` — cột chiếm đúng width khai báo thay vì auto-nở
              theo email dài (dep vọt sang scroll ngang). Padding cột giảm
              từ p-4 (16px) → px-3 py-2.5 (12/10px) tiết kiệm 40px horizontal
              cho 5 cột. KHÔNG bọc thêm div overflow-x — shadcn `<Table>` đã
              có `overflow-auto` sẵn (table.tsx:17); lồng 2 lớp = 2 scrollbar
              chồng nhau. Sticky-right Actions luôn thấy khi hẹp; body Email
              tự truncate nhờ table-fixed + max-width TD. */}
          <Table
            className="table-fixed [&_td]:px-3 [&_td]:py-2.5 [&_th]:px-3 [&_th]:h-9"
          >
            <TableHeader>
              <TableRow className="bg-muted/30 hover:bg-muted/30">
                <TableHead className="w-[260px] text-[10px] uppercase tracking-wide">
                  {t('admin.users.colUser', 'Người dùng')}
                </TableHead>
                <TableHead className="text-[10px] uppercase tracking-wide">Email</TableHead>
                <TableHead className="w-[160px] text-[10px] uppercase tracking-wide">
                  {t('admin.users.roles')}
                </TableHead>
                <TableHead className="w-[150px] text-[10px] uppercase tracking-wide">
                  {t('admin.users.status')}
                </TableHead>
                <TableHead className="sticky right-0 z-10 bg-muted/30 text-right w-[52px] text-[10px] uppercase tracking-wide shadow-[-4px_0_8px_-4px_hsl(var(--border))]">
                  <span className="sr-only">{t('admin.users.actions')}</span>
                </TableHead>
              </TableRow>
            </TableHeader>
            {isLoading && <TableSkeleton rows={5} cols={5} />}
            <TableBody>
              {!isLoading && data?.items.length === 0 && (
                <TableRow>
                  <TableCell colSpan={5} className="text-center text-muted-foreground py-10">
                    {debouncedQuery.trim() !== '' ? (
                      <div className="flex flex-col items-center gap-2">
                        <SearchX className="h-8 w-8 text-muted-foreground/60" />
                        <div className="font-medium text-foreground">
                          {t('common.noMatchTitle')}
                        </div>
                        <div className="text-xs">{t('common.noMatchHint')}</div>
                        <Button
                          size="sm"
                          variant="outline"
                          onClick={() => onQueryChange('')}
                        >
                          {t('common.clearFilters')}
                        </Button>
                      </div>
                    ) : (
                      t('dashboard.noData')
                    )}
                  </TableCell>
                </TableRow>
              )}
              {data?.items.map((u) => {
                const isSelf = u.id === me?.id;
                // [ISS-42 2026-05-26] Prefer server-wide count
                // `active_admin_count` from /users response. Falls back to
                // page-local count only if BE didn't send it (older BE).
                const activeAdminCount =
                  data?.active_admin_count ??
                  data?.items.filter(
                    (x) => x.is_active && x.roles.includes('admin'),
                  ).length ??
                  0;
                const isLastActiveAdmin =
                  u.is_active &&
                  u.roles.includes('admin') &&
                  activeAdminCount <= 1;
                const authSrc = (u.auth_source || 'local').toLowerCase();
                const lastLoginText = u.last_login_at
                  ? t('admin.users.lastLoginAgo', {
                      when: formatRelative(u.last_login_at),
                      defaultValue: 'Đăng nhập {{when}}',
                    })
                  : t('admin.users.neverLoggedIn', 'Chưa đăng nhập lần nào');
                return (
                  <TableRow key={u.id} className="group">
                    {/* Cột 1 — danh tính: avatar (initials, màu deterministic
                        theo username) + họ tên + @username · nguồn xác thực.
                        Gom 3 cột cũ (username, full_name, auth_source) làm 1
                        để user nhận diện nhanh trong 1 mắt liếc. */}
                    <TableCell>
                      <div className="flex items-center gap-3">
                        <Avatar className={cn('h-9 w-9', pickTone(u.username))}>
                          <AvatarFallback
                            className={cn('text-xs font-semibold', pickTone(u.username))}
                          >
                            {initialsOf(u.full_name, u.username)}
                          </AvatarFallback>
                        </Avatar>
                        <div className="min-w-0 flex-1">
                          <div className="font-medium truncate leading-tight">
                            {u.full_name || (
                              <span className="text-muted-foreground italic">
                                {t('admin.users.noFullName', '(chưa đặt tên)')}
                              </span>
                            )}
                            {isSelf && (
                              <span className="ml-2 text-[10px] font-normal text-muted-foreground">
                                · {t('admin.users.selfBadge')}
                              </span>
                            )}
                          </div>
                          <div className="mt-0.5 flex min-w-0 items-center gap-1.5 text-[11px] text-muted-foreground leading-tight">
                            <span className="truncate min-w-0">@{u.username}</span>
                            <span
                              className={cn(
                                'shrink-0 rounded px-1 py-px text-[9px] font-semibold uppercase tracking-wide',
                                authSrc === 'ldap'
                                  ? 'bg-info-bg text-info-fg'
                                  : 'bg-muted text-muted-foreground',
                              )}
                              title={t('admin.users.authSource', 'Nguồn')}
                            >
                              {authSrc}
                            </span>
                          </div>
                        </div>
                      </div>
                    </TableCell>
                    <TableCell className="text-sm text-muted-foreground">
                      <span className="block truncate" title={u.email}>
                        {u.email}
                      </span>
                    </TableCell>
                    <TableCell>
                      <div className="flex flex-wrap gap-1">
                        {u.roles.length === 0 && (
                          <span className="text-xs text-muted-foreground italic">
                            {t('admin.users.noRole', 'Chưa gán')}
                          </span>
                        )}
                        {u.roles.map((r) => (
                          <Badge
                            key={r}
                            variant={roleTone(r)}
                            className="uppercase text-[10px] px-1.5 py-0"
                          >
                            {r}
                          </Badge>
                        ))}
                      </div>
                    </TableCell>
                    {/* Cột trạng thái 2-dòng — chấm màu + text ở trên, đăng
                        nhập gần nhất ở dưới (muted). Chấm màu quét nhanh
                        hơn Badge full-width. */}
                    <TableCell className="text-sm">
                      <div className="flex items-center gap-1.5 leading-tight">
                        <span
                          aria-hidden
                          className={cn(
                            'inline-block h-2 w-2 rounded-full',
                            u.is_active ? 'bg-emerald-500' : 'bg-muted-foreground/40',
                          )}
                        />
                        <span
                          className={cn(
                            'font-medium',
                            !u.is_active && 'text-muted-foreground',
                          )}
                        >
                          {u.is_active
                            ? t('admin.users.active')
                            : t('admin.users.inactive')}
                        </span>
                      </div>
                      <div
                        className="mt-0.5 text-[11px] text-muted-foreground leading-tight truncate"
                        title={
                          u.last_login_at
                            ? new Date(u.last_login_at).toLocaleString()
                            : undefined
                        }
                      >
                        {lastLoginText}
                      </div>
                    </TableCell>
                    <TableCell className="sticky right-0 bg-background group-hover:bg-muted/50 text-right shadow-[-4px_0_8px_-4px_hsl(var(--border))]">
                      <div className="flex justify-end">
                        <DropdownMenu>
                          <DropdownMenuTrigger asChild>
                            <Button
                              size="icon"
                              variant="ghost"
                              aria-label={t('admin.users.moreActions')}
                              title={t('admin.users.moreActions')}
                            >
                              <MoreHorizontal className="h-4 w-4" />
                            </Button>
                          </DropdownMenuTrigger>
                          <DropdownMenuContent align="end" className="w-56">
                            <DropdownMenuItem onClick={() => openEdit(u)}>
                              <Pencil className="mr-2 h-4 w-4" />
                              <span className="flex-1">
                                {t('common.edit')}
                              </span>
                            </DropdownMenuItem>
                            <DropdownMenuSeparator />
                            <DropdownMenuItem
                              disabled={
                                isSelf ||
                                (!!u.auth_source && u.auth_source !== 'local')
                              }
                              onClick={() => setResetPwdTarget(u)}
                            >
                              <Key className="mr-2 h-4 w-4" />
                              <span className="flex-1">
                                {t('admin.users.resetPassword')}
                              </span>
                              {isSelf && (
                                <span className="ml-2 text-xs text-muted-foreground">
                                  {t('admin.users.selfBadge')}
                                </span>
                              )}
                              {!isSelf &&
                                !!u.auth_source &&
                                u.auth_source !== 'local' && (
                                  <span className="ml-2 text-xs text-muted-foreground uppercase">
                                    {u.auth_source}
                                  </span>
                                )}
                            </DropdownMenuItem>
                            <DropdownMenuItem
                              disabled={isSelf || isLastActiveAdmin}
                              onClick={() => setToggleTarget(u)}
                            >
                              {u.is_active ? (
                                <PowerOff className="mr-2 h-4 w-4" />
                              ) : (
                                <Power className="mr-2 h-4 w-4 text-success" />
                              )}
                              <span className="flex-1">
                                {u.is_active
                                  ? t('admin.users.disable')
                                  : t('admin.users.enable')}
                              </span>
                              {isLastActiveAdmin && (
                                <span className="ml-2 text-xs text-muted-foreground">
                                  {t('admin.users.lastAdminHint', 'Admin cuối cùng')}
                                </span>
                              )}
                            </DropdownMenuItem>
                            <DropdownMenuSeparator />
                            <DropdownMenuItem
                              disabled={isSelf || isLastActiveAdmin}
                              onClick={() => setDeleteTarget(u)}
                              className="text-destructive focus:text-destructive focus:bg-destructive/10"
                            >
                              <Trash2 className="mr-2 h-4 w-4" />
                              <span className="flex-1">
                                {t('admin.users.deletePermanently')}
                              </span>
                              {isLastActiveAdmin && (
                                <span className="ml-2 text-xs text-muted-foreground">
                                  {t('admin.users.lastAdminHint', 'Admin cuối cùng')}
                                </span>
                              )}
                            </DropdownMenuItem>
                          </DropdownMenuContent>
                        </DropdownMenu>
                      </div>
                    </TableCell>
                  </TableRow>
                );
              })}
            </TableBody>
          </Table>

          {data && data.pages > 1 && (
            <div className="flex items-center justify-between text-sm px-4 py-3 border-t">
              <span className="text-muted-foreground">
                {t('admin.users.pageOf', { page: data.page, pages: data.pages })}
              </span>
              <div className="flex gap-2">
                <Button
                  size="sm"
                  variant="outline"
                  disabled={page <= 1}
                  onClick={() => setPage(page - 1)}
                >
                  {t('common.back')}
                </Button>
                <Button
                  size="sm"
                  variant="outline"
                  disabled={page >= data.pages}
                  onClick={() => setPage(page + 1)}
                >
                  {t('common.next')}
                </Button>
              </div>
            </div>
          )}
        </CardContent>
      </Card>

      <UserFormDialog open={dialogOpen} onOpenChange={setDialogOpen} user={editTarget} />

      <ResetPasswordDialog
        open={!!resetPwdTarget}
        onOpenChange={(o) => !o && setResetPwdTarget(null)}
        user={resetPwdTarget}
      />

      <ConfirmDialog
        open={!!deleteTarget}
        onOpenChange={(o) => !o && setDeleteTarget(null)}
        tone="danger"
        title={t('admin.users.deleteConfirmTitle')}
        description={t('admin.users.deleteConfirmDesc', { name: deleteTarget?.username })}
        confirmLabel={t('common.delete')}
        onConfirm={confirmDelete}
      />

      <ConfirmDialog
        open={!!toggleTarget}
        onOpenChange={(o) => !o && setToggleTarget(null)}
        tone={toggleTarget?.is_active ? 'warning' : 'default'}
        title={
          toggleTarget?.is_active
            ? t('admin.users.disableConfirmTitle', 'Vô hiệu hóa người dùng?')
            : t('admin.users.enableConfirmTitle', 'Kích hoạt người dùng?')
        }
        description={
          toggleTarget?.is_active
            ? t('admin.users.disableConfirmDesc', {
                name: toggleTarget?.username,
                defaultValue:
                  'Tài khoản "{{name}}" sẽ không đăng nhập được nữa. Bạn có chắc?',
              })
            : t('admin.users.enableConfirmDesc', {
                name: toggleTarget?.username,
                defaultValue: 'Tài khoản "{{name}}" sẽ được kích hoạt lại.',
              })
        }
        confirmLabel={
          toggleTarget?.is_active ? t('admin.users.disable') : t('admin.users.enable')
        }
        onConfirm={confirmToggle}
      />
    </div>
  );
}
