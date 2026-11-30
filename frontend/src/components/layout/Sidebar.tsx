// Sidebar — Snowsight-style: logo, search trigger, nav, bottom user profile
// area (avatar + name + notif + theme). Owns Cmd+K listener + GlobalCommand
// Palette so toolbar shortcut works everywhere (no global Header needed).
import { useLogoutConfirm } from '@/components/auth/useLogoutConfirm';
import { NavLink, useLocation } from 'react-router-dom';
import { useTranslation } from 'react-i18next';
import {
  LayoutDashboard,
  Plug,
  Workflow,
  Terminal,
  Activity,
  Settings,
  PanelLeftClose,
  PanelLeftOpen,
  Search,
  Moon,
  Sun,
  LogOut,
} from 'lucide-react';
import { useUIStore } from '@/stores/uiStore';
import { useAuthStore } from '@/stores/authStore';
import { useCommandPaletteStore } from '@/stores/commandPaletteStore';
import { brandInitials } from '@/lib/brand';
import { cn } from '@/lib/utils';
import { Button } from '@/components/ui/button';
import { Tooltip, TooltipContent, TooltipProvider, TooltipTrigger } from '@/components/ui/tooltip';
import { NotificationBell } from '@/components/notifications/NotificationBell';
import UserMenu from '@/components/layout/UserMenu';
import { type AppModule, useMyModuleAccess } from '@/hooks/useRoleAccess';
import { hasRole } from '@/lib/roles';
import HelpMenu from '@/guidance/HelpMenu';

type NavItem = {
  to: string;
  i18nKey: string;
  icon: typeof LayoutDashboard;
  adminOnly?: boolean;
  roles?: string[];
  module: AppModule;
};

const TOP: NavItem[] = [{ to: '/', i18nKey: 'nav.dashboard', icon: LayoutDashboard, module: 'dashboard' }];

const DATA: NavItem[] = [
  { to: '/connections', i18nKey: 'nav.connections', icon: Plug, roles: ['admin', 'de'], module: 'connections' },
  { to: '/pipelines', i18nKey: 'nav.pipelines', icon: Workflow, roles: ['admin', 'de'], module: 'pipelines' },
  { to: '/workspace', i18nKey: 'nav.workspace', icon: Terminal, module: 'workspace' },
];

const OBSERVE: NavItem[] = [
  { to: '/monitoring', i18nKey: 'nav.monitoring', icon: Activity, roles: ['admin', 'de'], module: 'monitoring' },
];

const BOTTOM: NavItem[] = [{ to: '/settings', i18nKey: 'nav.settings', icon: Settings, module: 'settings' }];

export default function Sidebar({ mobile = false }: { mobile?: boolean }) {
  const { t } = useTranslation();
  const { sidebarCollapsed, toggleSidebar, theme, toggleTheme } = useUIStore();
  const { user } = useAuthStore();
  const moduleAccessQ = useMyModuleAccess(user?.id, Boolean(user));
  const isAdmin = hasRole(user, 'admin');

  // 2026-05-25 — surface Logout in the sidebar (under Settings) to match
  // OpenMetadata's UX. Logout is also available in the avatar dropdown
  // (UserMenu) for the /workspace route which hides the top header.
  const { requestLogout: onLogout, logoutDialog } = useLogoutConfirm();
  // [Module 12 P0-4 2026-05-19] Palette state ở Zustand store + keyboard
  // listener consolidated trong useGlobalKeyboardShortcuts (AppLayout).
  // Sidebar chỉ dispatch open() cho click button.
  // [2026-05-20] Dialog instance đã được hoist lên AppLayout (single mount);
  // Sidebar chỉ giữ setter để mở từ nút Search trong workspace sidebar.
  const setPaletteOpen = useCommandPaletteStore((s) => s.setOpen);
  const { pathname } = useLocation();
  // Search + 3 quick icons (notif/theme/collapse) chỉ hiện trong sidebar khi
  // đang ở /workspace (cần header gọn để dồn không gian cho editor). Các route
  // khác đẩy lên top Header.
  const isWorkspace = pathname.startsWith('/workspace');

  // Effective roles, so a custom role reaches everything its base role can.
  const userRoles = user?.effective_roles?.length ? user.effective_roles : (user?.roles ?? []);
  const visible = (items: NavItem[]) =>
    items.filter((i) => {
      // Rolling-deploy safe: while the new endpoint is unavailable/loading,
      // retain the legacy role filter. Once loaded, the server-owned matrix
      // may further hide modules but never exposes an API-incompatible role.
      if (moduleAccessQ.data && !moduleAccessQ.data.includes(i.module)) return false;
      if (i.adminOnly && !isAdmin) return false;
      if (i.roles && !i.roles.some((r) => userRoles.includes(r))) return false;
      return true;
    });

  return (
    <TooltipProvider delayDuration={0}>
      <aside
        className={cn(
          'flex flex-col bg-card text-card-foreground transition-[width] duration-200',
          mobile ? 'h-full w-full' : 'h-screen border-r',
          !mobile && (sidebarCollapsed ? 'w-16' : 'w-60'),
        )}
      >
        {/* Logo + collapse — Snowsight pattern: logo bên trái, chevron toggle
            bên phải header strip. Luôn hiển thị ở mọi route. */}
        <div className="flex h-14 items-center border-b px-2 shrink-0 gap-2">
          <div className="flex h-8 w-8 shrink-0 items-center justify-center rounded-md bg-primary text-primary-foreground font-bold">
            {brandInitials(t('auth.appName'))}
          </div>
          {(!sidebarCollapsed || mobile) && (
            <span className="font-semibold truncate flex-1">{t('auth.appName')}</span>
          )}
          {!mobile && <Tooltip>
            <TooltipTrigger asChild>
              <Button
                variant="ghost"
                size="icon"
                className={cn('h-7 w-7 text-muted-foreground hover:text-foreground', sidebarCollapsed && 'mx-auto')}
                onClick={toggleSidebar}
                aria-label={sidebarCollapsed ? t('sidebar.expand') : t('sidebar.collapse')}
              >
                {sidebarCollapsed ? (
                  <PanelLeftOpen className="h-4 w-4" />
                ) : (
                  <PanelLeftClose className="h-4 w-4" />
                )}
              </Button>
            </TooltipTrigger>
            <TooltipContent side="right">
              {sidebarCollapsed ? t('sidebar.expand') : t('sidebar.collapse')}
            </TooltipContent>
          </Tooltip>}
        </div>

        {/* Search trigger — chỉ hiện trong sidebar ở route /workspace.
            Các route khác giữ search ở top Header (theo phản hồi user 2026-05-16). */}
        {isWorkspace && (
        <div className="px-2 pt-3 shrink-0">
          {sidebarCollapsed ? (
            <Tooltip>
              <TooltipTrigger asChild>
                <Button
                  variant="ghost"
                  size="icon"
                  className="w-full"
                  onClick={() => setPaletteOpen(true)}
                  aria-label={t('header.search')}
                >
                  <Search className="h-4 w-4" />
                </Button>
              </TooltipTrigger>
              <TooltipContent side="right">
                {t('header.search')} (Ctrl+K)
              </TooltipContent>
            </Tooltip>
          ) : (
            <button
              type="button"
              onClick={() => setPaletteOpen(true)}
              className="flex items-center gap-2 w-full h-8 rounded-md border bg-muted/30 px-3 text-xs text-muted-foreground hover:bg-muted/60 transition-colors"
              aria-label={t('header.search')}
            >
              <Search className="h-3.5 w-3.5 shrink-0" />
              <span className="flex-1 text-left truncate">
                {t('header.searchPlaceholder')}
              </span>
              <kbd className="text-[10px] border rounded px-1 py-0.5 bg-background shrink-0">
                Ctrl+K
              </kbd>
            </button>
          )}
        </div>
        )}
        {/* "+ Tạo mới" mega-menu đã bỏ theo phản hồi 2026-05-16 — không cần. */}

        {/* Nav */}
        <nav className="flex-1 overflow-y-auto py-3">
          <NavGroup items={visible(TOP)} collapsed={mobile ? false : sidebarCollapsed} />

          {visible(DATA).length > 0 && (
            <>
              <SectionLabel collapsed={mobile ? false : sidebarCollapsed} label={t('nav.sectionData')} />
              <NavGroup items={visible(DATA)} collapsed={mobile ? false : sidebarCollapsed} />
            </>
          )}

          {visible(OBSERVE).length > 0 && (
            <>
              <SectionLabel
                collapsed={mobile ? false : sidebarCollapsed}
                label={t('nav.sectionObserve')}
              />
              <NavGroup items={visible(OBSERVE)} collapsed={mobile ? false : sidebarCollapsed} />
            </>
          )}

          {visible(BOTTOM).length > 0 && (
            <>
              <div className="my-3 border-t" />
              <NavGroup items={visible(BOTTOM)} collapsed={mobile ? false : sidebarCollapsed} />
            </>
          )}

          {/* Logout — direct action button (not a NavLink). Mirrors OM UX
              where logout sits under Settings in the left nav. */}
          <ul className="flex flex-col gap-0.5 px-2 mt-0.5">
            <li>
              {sidebarCollapsed && !mobile ? (
                <Tooltip>
                  <TooltipTrigger asChild>
                    <button
                      type="button"
                      onClick={onLogout}
                      className={cn(
                        'flex w-full items-center gap-3 rounded-md px-0 py-2 text-sm transition-colors text-muted-foreground justify-center',
                        'hover:bg-accent hover:text-accent-foreground',
                      )}
                      aria-label={t('auth.logout')}
                    >
                      <LogOut className="h-4 w-4 shrink-0" />
                    </button>
                  </TooltipTrigger>
                  <TooltipContent side="right">{t('auth.logout')}</TooltipContent>
                </Tooltip>
              ) : (
                <button
                  type="button"
                  onClick={onLogout}
                  className={cn(
                    'flex w-full items-center gap-3 rounded-md px-3 py-2 text-sm transition-colors text-muted-foreground text-left',
                    'hover:bg-accent hover:text-accent-foreground',
                  )}
                >
                  <LogOut className="h-4 w-4 shrink-0" />
                  <span className="truncate">{t('auth.logout')}</span>
                </button>
              )}
            </li>
          </ul>
        </nav>
        {logoutDialog}

        {/* Quick actions row — chỉ hiện ở /workspace, các route khác đã đẩy
            lên Header. Nút collapse/expand vẫn cần ở mọi route nhưng đặt
            riêng ngoài block này. */}
        {isWorkspace && (
        <div
          className={cn(
            'flex border-t px-2 py-2 shrink-0',
            sidebarCollapsed ? 'flex-col items-stretch gap-1' : 'items-center gap-1',
          )}
        >
          <Tooltip>
            <TooltipTrigger asChild>
              <div className={sidebarCollapsed ? 'flex justify-center' : ''}>
                <NotificationBell />
              </div>
            </TooltipTrigger>
            <TooltipContent side="right">{t('header.notifications')}</TooltipContent>
          </Tooltip>
          {/* Help too: /workspace hides the Header, where HelpMenu lives. */}
          <div className={sidebarCollapsed ? 'flex justify-center' : ''}>
            <HelpMenu />
          </div>
          <Tooltip>
            <TooltipTrigger asChild>
              <Button
                variant="ghost"
                size="icon"
                onClick={toggleTheme}
                aria-label={theme === 'dark' ? t('header.lightMode') : t('header.darkMode')}
              >
                {theme === 'dark' ? <Sun className="h-4 w-4" /> : <Moon className="h-4 w-4" />}
              </Button>
            </TooltipTrigger>
            <TooltipContent side="right">
              {theme === 'dark' ? t('header.lightMode') : t('header.darkMode')}
            </TooltipContent>
          </Tooltip>
        </div>
        )}

        {/* User profile — chỉ hiện ở bottom sidebar khi đang /workspace.
            Các route khác đã đẩy lên top Header. */}
        {isWorkspace && (
          <div className="border-t p-2 shrink-0">
            <UserMenu variant={sidebarCollapsed ? 'compact' : 'full'} side="top" />
          </div>
        )}
      </aside>
    </TooltipProvider>
  );
}

function SectionLabel({ collapsed, label }: { collapsed: boolean; label: string }) {
  if (collapsed) return <div className="my-2 h-px bg-border mx-3" />;
  return (
    // Caps by CSS only — the label text is sentence case so the breadcrumb,
    // which reuses it, doesn't read "LÀM VIỆC VỚI DỮ LIỆU / Biến đổi…".
    <div className="px-4 pt-4 pb-1 text-xs font-medium uppercase text-muted-foreground tracking-wide">
      {label}
    </div>
  );
}

function NavGroup({ items, collapsed }: { items: NavItem[]; collapsed: boolean }) {
  const { t } = useTranslation();
  return (
    <ul className="flex flex-col gap-0.5 px-2">
      {items.map((item) => {
        const Icon = item.icon;
        const link = (
          <NavLink
            to={item.to}
            end={item.to === '/'}
            className={({ isActive }) =>
              cn(
                'flex items-center gap-3 rounded-md px-3 py-2 text-sm transition-colors text-muted-foreground',
                'hover:bg-accent hover:text-accent-foreground',
                isActive && 'bg-accent !text-accent-foreground font-medium',
                collapsed && 'justify-center px-0',
              )
            }
          >
            <Icon className="h-4 w-4 shrink-0" />
            {!collapsed && <span className="truncate">{t(item.i18nKey)}</span>}
          </NavLink>
        );

        if (!collapsed) return <li key={item.to}>{link}</li>;

        return (
          <li key={item.to}>
            <Tooltip>
              <TooltipTrigger asChild>{link}</TooltipTrigger>
              <TooltipContent side="right">{t(item.i18nKey)}</TooltipContent>
            </Tooltip>
          </li>
        );
      })}
    </ul>
  );
}
