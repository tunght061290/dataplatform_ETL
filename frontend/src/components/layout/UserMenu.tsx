// UserMenu — avatar + name + role + dropdown (profile / language / logout).
// Dùng chung cho Sidebar (chế độ workspace, side="top") và Header (non-workspace
// routes, side="bottom"). Trích từ Sidebar 2026-05-16.
import { useLogoutConfirm } from '@/components/auth/useLogoutConfirm';
import { useTranslation } from 'react-i18next';
import { useNavigate } from 'react-router-dom';
import { Languages, LogOut, User as UserIcon } from 'lucide-react';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuLabel,
  DropdownMenuRadioGroup,
  DropdownMenuRadioItem,
  DropdownMenuSeparator,
  DropdownMenuSub,
  DropdownMenuSubContent,
  DropdownMenuSubTrigger,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { Avatar, AvatarFallback } from '@/components/ui/avatar';
import { useAuthStore } from '@/stores/authStore';
import { useUIStore } from '@/stores/uiStore';
import { cn } from '@/lib/utils';
import { setLocale } from '@/lib/locale';

interface Props {
  /** "full" hiện avatar+name+role (sidebar mở); "compact" chỉ avatar (header / sidebar collapsed). */
  variant?: 'full' | 'compact';
  /** Hướng dropdown popup. Sidebar bottom → "top"; Header → "bottom". */
  side?: 'top' | 'bottom';
}

export default function UserMenu({ variant = 'compact', side = 'bottom' }: Props) {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const { user } = useAuthStore();
  const { locale } = useUIStore();
  const userRoles = user?.roles ?? [];

  const initials = (user?.full_name || user?.username || '?')
    .split(' ')
    .map((s) => s[0])
    .join('')
    .slice(0, 2)
    .toUpperCase();

  const onLocaleChange = (loc: string) => {
    if (loc !== 'vi' && loc !== 'en') return;
    // [Module 12 P1-3 2026-05-19] setLocale() từ lib/locale wraps zustand
    // setter (uiStore) + i18n.changeLanguage() + BroadcastChannel để các
    // tab khác sync.
    setLocale(loc);
  };

  const { requestLogout: onLogout, logoutDialog } = useLogoutConfirm();

  return (
    <>
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <button
          type="button"
          className={cn(
            'flex items-center gap-2 rounded-md hover:bg-accent transition-colors text-left',
            variant === 'full' ? 'w-full px-2 py-1.5' : 'p-0.5',
          )}
        >
          <Avatar className="h-8 w-8 shrink-0">
            <AvatarFallback className="text-xs">{initials}</AvatarFallback>
          </Avatar>
          {variant === 'full' && (
            <div className="flex-1 min-w-0">
              <div className="text-sm font-medium truncate">
                {user?.full_name || user?.username}
              </div>
              <div className="text-xs text-muted-foreground truncate">
                {userRoles.join(', ') || 'user'}
              </div>
            </div>
          )}
        </button>
      </DropdownMenuTrigger>
      <DropdownMenuContent align="end" side={side} className="w-56">
        <DropdownMenuLabel>
          <div className="flex flex-col">
            <span className="font-medium">{user?.full_name || user?.username}</span>
            <span className="text-xs text-muted-foreground">{user?.email}</span>
          </div>
        </DropdownMenuLabel>
        <DropdownMenuSeparator />
        <DropdownMenuItem onClick={() => navigate('/settings?tab=profile')}>
          <UserIcon className="mr-2 h-4 w-4" />
          {t('header.profile')}
        </DropdownMenuItem>
        <DropdownMenuSub>
          <DropdownMenuSubTrigger>
            <Languages className="mr-2 h-4 w-4" />
            {t('header.language')}
          </DropdownMenuSubTrigger>
          <DropdownMenuSubContent>
            <DropdownMenuRadioGroup value={locale} onValueChange={onLocaleChange}>
              <DropdownMenuRadioItem value="vi">Tiếng Việt</DropdownMenuRadioItem>
              <DropdownMenuRadioItem value="en">English</DropdownMenuRadioItem>
            </DropdownMenuRadioGroup>
          </DropdownMenuSubContent>
        </DropdownMenuSub>
        <DropdownMenuSeparator />
        <DropdownMenuItem onClick={onLogout} className="text-destructive">
          <LogOut className="mr-2 h-4 w-4" />
          {t('auth.logout')}
        </DropdownMenuItem>
      </DropdownMenuContent>
    </DropdownMenu>
    {logoutDialog}
    </>
  );
}
