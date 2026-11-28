import { useState } from 'react';
import { useSearchParams } from 'react-router-dom';
import { useTranslation } from 'react-i18next';
import GuidanceLightbulb from '@/guidance/GuidanceLightbulb';
import { toast } from 'sonner';
import { toastApiError } from '@/lib/apiError';
import { KeyRound } from 'lucide-react';
import { cn } from '@/lib/utils';
import api from '@/lib/api';
import { useAuthStore } from '@/stores/authStore';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { NotificationsTab } from './NotificationsTab';
import { ApiKeysTab } from './ApiKeysTab';
import JobsManagementTab from './JobsManagementTab';
import AdminUsersPage from '@/pages/admin/AdminUsersPage';
import SystemSettingsPage from '@/pages/admin/SystemSettingsPage';
import AuditTab from '@/pages/settings/AuditTab';
import OrganizationsPage from '@/pages/admin/OrganizationsPage';
import RoleAccessTab from '@/pages/settings/RoleAccessTab';
import DroppedTablesPage from '@/pages/admin/DroppedTablesPage';
import { hasRole } from '@/lib/roles';

interface NavItem {
  key: string;
  label: string;
  adminOnly?: boolean;
}

interface NavGroup {
  heading: string;
  items: NavItem[];
}

function useSettingsGroups(): NavGroup[] {
  const { t } = useTranslation();
  return [
    {
      heading: t('settings.groups.account'),
      items: [
        { key: 'profile', label: t('settings.nav.profile') },
        { key: 'notifications', label: t('settings.nav.notifications') },
        { key: 'api-keys', label: t('settings.nav.apiKeys') },
      ],
    },
    {
      heading: t('settings.groups.admin'),
      items: [
        { key: 'users', label: t('settings.nav.users'), adminOnly: true },
        { key: 'role-access', label: t('settings.nav.roleAccess', 'Vai trò & truy cập'), adminOnly: true },
        // Organization tree (HO/REGION/BRANCH/DEPT) that users belong to.
        { key: 'organizations', label: t('settings.nav.organizations', 'Tổ chức'), adminOnly: true },
        // 2026-06-12 — Audit gồm 2 sub-tab: nhật ký hệ thống + truy cập dữ liệu
        // (gộp /admin/access-history vào — cùng theme forensic).
        { key: 'audit', label: t('settings.nav.audit'), adminOnly: true },
      ],
    },
    {
      heading: t('settings.groups.system'),
      items: [
        // 2026-05-21 Settings nav audit: AI was a separate top-level item
        // duplicating the `llm` config tab inside System Settings. Pulled it
        // inside System Settings (see SystemSettingsPage `llm` tab → renders
        // AiSettingsTab) and dropped the standalone entry.
        { key: 'system', label: t('settings.nav.system'), adminOnly: true },
        // Source catalog crawl schedule (the wizard reads tables and columns
        // from that cache).
        { key: 'jobs', label: t('settings.nav.catalogSchedule', 'Quét nguồn'), adminOnly: true },
        // Iceberg trash (UNDROP): its page had a route but no way in.
        { key: 'dropped-tables', label: t('settings.nav.droppedTables', 'Bảng đã xóa'), adminOnly: true },
      ],
    },
  ];
}

export default function SettingsPage() {
  const { t } = useTranslation();
  const GROUPS = useSettingsGroups();
  const [searchParams, setSearchParams] = useSearchParams();
  const user = useAuthStore((s) => s.user);
  const isAdmin = hasRole(user, 'admin');

  const allItems = GROUPS.flatMap((g) => g.items).filter(
    (i) => !i.adminOnly || isAdmin,
  );
  const validKeys = new Set(allItems.map((i) => i.key));
  // 2026-05-21: `ai` used to be a top-level item; keep old bookmarks /
  // notification deep-links working by aliasing to the System tab where AI
  // config now lives (as an internal sub-tab).
  const raw = searchParams.get('tab') || 'profile';
  const active = validKeys.has(raw) ? raw : 'profile';

  const setActive = (key: string) =>
    setSearchParams({ tab: key }, { replace: true });

  return (
    <div className="flex flex-col md:flex-row gap-6">
      {/* Mobile heading + horizontal tab strip — [J-I5 2026-05-16].
          Vertical sidebar on mobile pushes all content below the fold for
          long lists (admin sees 6 items); a horizontal scroll keeps the
          active tab a single tap away. Hidden on md+ in favor of the
          grouped sidebar below. */}
      <div className="md:hidden">
        <h1 className="text-2xl font-semibold mb-3">
          {t('settings.title')}
        </h1>
        <div
          className={cn(
            'flex items-center gap-1 overflow-x-auto whitespace-nowrap',
            // Hide scrollbar visually but keep scroll behavior; users still
            // get swipe + arrow-key scroll without an ugly bar on iOS.
            '[-ms-overflow-style:none] [scrollbar-width:none] [&::-webkit-scrollbar]:hidden',
            'border-b pb-1',
          )}
          role="tablist"
          aria-label={t('settings.title')}
        >
          {allItems.map((item) => (
            <button
              key={item.key}
              role="tab"
              aria-selected={active === item.key}
              type="button"
              onClick={() => setActive(item.key)}
              className={cn(
                'shrink-0 text-sm px-3 py-2 rounded-md transition-colors',
                'hover:bg-accent hover:text-accent-foreground',
                active === item.key &&
                  'bg-accent text-accent-foreground font-medium',
              )}
            >
              {item.label}
            </button>
          ))}
        </div>
      </div>

      {/* Desktop grouped sidebar */}
      <aside className="hidden md:block md:w-56 shrink-0" data-tour="settings-nav">
        <div className="mb-4 flex items-center gap-1.5">
          <h1 className="text-2xl font-semibold">{t('settings.title')}</h1>
          <GuidanceLightbulb />
        </div>
        <nav className="space-y-4">
          {GROUPS.map((group) => {
            const visible = group.items.filter((i) => !i.adminOnly || isAdmin);
            if (visible.length === 0) return null;
            return (
              <div key={group.heading}>
                <div className="text-xs font-medium text-muted-foreground uppercase tracking-wide px-2 mb-1">
                  {group.heading}
                </div>
                <ul className="space-y-0.5">
                  {visible.map((item) => (
                    <li key={item.key}>
                      <button
                        type="button"
                        onClick={() => setActive(item.key)}
                        className={cn(
                          'w-full text-left text-sm px-2 py-1.5 rounded-md transition-colors',
                          'hover:bg-accent hover:text-accent-foreground',
                          active === item.key &&
                            'bg-accent text-accent-foreground font-medium',
                        )}
                      >
                        {item.label}
                      </button>
                    </li>
                  ))}
                </ul>
              </div>
            );
          })}
        </nav>
      </aside>

      {/* Right content */}
      <main className="flex-1 min-w-0">
        {active === 'profile' && <ProfileSection />}
        {active === 'notifications' && <NotificationsTab />}
        {active === 'api-keys' && <ApiKeysTab />}
        {active === 'users' && isAdmin && <AdminUsersPage />}
        {active === 'role-access' && isAdmin && <RoleAccessTab />}
        {active === 'organizations' && isAdmin && <OrganizationsPage />}
        {active === 'audit' && isAdmin && <AuditTab />}
        {active === 'system' && isAdmin && <SystemSettingsPage />}
        {active === 'jobs' && isAdmin && <JobsManagementTab />}
        {active === 'dropped-tables' && isAdmin && <DroppedTablesPage />}
      </main>
    </div>
  );
}

// Business Mode (hide the SQL editor, AI Copilot as the main interface) is
// switched off until a real Text-to-SQL backend exists — it promised a
// workflow the copilot cannot deliver yet. The Preferences tab held only it.

function ProfileSection() {
  const { t } = useTranslation();
  const user = useAuthStore((s) => s.user);
  const [pwOpen, setPwOpen] = useState(false);
  const authSource = (user as { auth_source?: string })?.auth_source || 'local';
  const canChangePassword = authSource === 'local';
  return (
    <>
      <Card>
        <CardHeader className="flex flex-row items-center justify-between space-y-0">
          <CardTitle>{t('settings.profile.title')}</CardTitle>
          {canChangePassword && (
            <Button variant="outline" size="sm" onClick={() => setPwOpen(true)}>
              <KeyRound className="mr-2 h-4 w-4" /> {t('header.changePassword')}
            </Button>
          )}
        </CardHeader>
        <CardContent>
          <div className="grid grid-cols-2 gap-4 text-sm">
            <div>
              <p className="text-muted-foreground">{t('auth.username')}</p>
              <p className="font-medium">{user?.username}</p>
            </div>
            <div>
              <p className="text-muted-foreground">{t('settings.profile.fullName')}</p>
              <p className="font-medium">{user?.full_name}</p>
            </div>
            <div>
              <p className="text-muted-foreground">{t('settings.profile.email')}</p>
              <p className="font-medium">{user?.email}</p>
            </div>
            <div>
              <p className="text-muted-foreground">{t('settings.profile.roles')}</p>
              <p className="font-medium">{(user?.roles || []).join(', ')}</p>
            </div>
            <div>
              <p className="text-muted-foreground">{t('settings.profile.authSource')}</p>
              <p className="font-medium">{authSource}</p>
            </div>
          </div>
        </CardContent>
      </Card>
      <ChangePasswordDialog open={pwOpen} onOpenChange={setPwOpen} />
    </>
  );
}

function ChangePasswordDialog({
  open,
  onOpenChange,
}: {
  open: boolean;
  onOpenChange: (o: boolean) => void;
}) {
  const { t } = useTranslation();
  const [current, setCurrent] = useState('');
  const [next, setNext] = useState('');
  const [confirm, setConfirm] = useState('');
  const [submitting, setSubmitting] = useState(false);

  const reset = () => {
    setCurrent('');
    setNext('');
    setConfirm('');
  };

  const onSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    // [M1-M3 audit round 3] Guard empty/whitespace — HTML required is bypassable
    if (!current.trim() || !next.trim() || !confirm.trim()) return;
    if (next.length < 8) {
      toast.error(t('settings.password.minLength'));
      return;
    }
    // [M1-M1 audit round 3] Prevent silent same-password change
    if (next === current) {
      toast.error(t('settings.password.sameAsCurrent', 'Mật khẩu mới phải khác mật khẩu hiện tại'));
      return;
    }
    if (next !== confirm) {
      toast.error(t('settings.password.mismatch'));
      return;
    }
    setSubmitting(true);
    try {
      await api.put('/users/me/password', {
        current_password: current,
        new_password: next,
      });
      toast.success(t('settings.password.changed'));
      reset();
      onOpenChange(false);
    } catch (err) {
      toastApiError(err, t('settings.password.changeFailed', 'Đổi mật khẩu thất bại'));
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <Dialog
      open={open}
      onOpenChange={(o) => {
        onOpenChange(o);
        if (!o) reset();
      }}
    >
      <DialogContent className="sm:max-w-md">
        <DialogHeader>
          <DialogTitle>{t('header.changePassword')}</DialogTitle>
          <DialogDescription>
            {t('settings.password.minLength')}
          </DialogDescription>
        </DialogHeader>
        <form onSubmit={onSubmit} className="space-y-3">
          <div className="space-y-1">
            <Label htmlFor="cur-pw">{t('settings.password.current')}</Label>
            <Input
              id="cur-pw"
              type="password"
              autoComplete="current-password"
              value={current}
              onChange={(e) => setCurrent(e.target.value)}
              required
            />
          </div>
          <div className="space-y-1">
            <Label htmlFor="new-pw">{t('settings.password.new')}</Label>
            <Input
              id="new-pw"
              type="password"
              autoComplete="new-password"
              value={next}
              onChange={(e) => setNext(e.target.value)}
              required
              minLength={8}
            />
            <p className="text-xs text-muted-foreground">{t('settings.password.minLengthHint', 'Tối thiểu 8 ký tự')}</p>
          </div>
          <div className="space-y-1">
            <Label htmlFor="confirm-pw">{t('settings.password.confirm')}</Label>
            <Input
              id="confirm-pw"
              type="password"
              autoComplete="new-password"
              value={confirm}
              onChange={(e) => setConfirm(e.target.value)}
              required
              minLength={8}
            />
          </div>
          <DialogFooter>
            <Button
              type="button"
              variant="ghost"
              onClick={() => onOpenChange(false)}
              disabled={submitting}
            >
              {t('common.cancel')}
            </Button>
            <Button type="submit" disabled={submitting}>
              {submitting ? t('settings.password.saving') : t('header.changePassword')}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}
