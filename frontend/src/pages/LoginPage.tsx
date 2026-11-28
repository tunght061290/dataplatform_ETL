import { useEffect, useState } from 'react';
import { Navigate, useNavigate } from 'react-router-dom';
import { useForm } from 'react-hook-form';
import { zodResolver } from '@hookform/resolvers/zod';
import { z } from 'zod';
import { useTranslation } from 'react-i18next';
import { Eye, EyeOff, Globe, Loader2 } from 'lucide-react';
import { extractApiError } from '@/lib/apiError';
import { brandInitials } from '@/lib/brand';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import {
  Form,
  FormControl,
  FormField,
  FormItem,
  FormLabel,
  FormMessage,
} from '@/components/ui/form';
import { useAuthStore } from '@/stores/authStore';
import { fetchPublicBranding } from '@/hooks/useSettings';
import type { PublicBranding } from '@/types/settings';
import api from '@/lib/api';
import { setLocale } from '@/lib/locale';
import type { LoginResponse } from '@/types/user';

// [P1-2 audit 2026-05-19] Zod schema không hardcode tiếng Việt — message
// được build trong component qua t('common.required') để follow i18n.
const buildSchema = (required: string) =>
  z.object({
    username: z.string().min(1, required),
    password: z.string().min(1, required),
  });

type FormData = { username: string; password: string };

export default function LoginPage() {
  const { t, i18n } = useTranslation();
  const navigate = useNavigate();
  const { login, isAuthenticated } = useAuthStore();
  const [showPassword, setShowPassword] = useState(false);
  const [submitting, setSubmitting] = useState(false);
  const [mode, setMode] = useState<'local' | 'ldap'>('local');
  const [branding, setBranding] = useState<PublicBranding | null>(null);

  useEffect(() => {
    let active = true;
    fetchPublicBranding()
      .then((b) => {
        if (active) setBranding(b);
      })
      .catch(() => {
        /* fall through to defaults */
      });
    return () => {
      active = false;
    };
  }, []);

  const form = useForm<FormData>({
    resolver: zodResolver(buildSchema(t('common.required'))),
    defaultValues: { username: '', password: '' },
  });

  // One inline message inside the card. A toast used to cover the language
  // switch (top-right) and printed two differently-worded lines.
  const [loginError, setLoginError] = useState<string | null>(null);

  // [M12-M3 + CROSS-3 audit round 3] If already authenticated, redirect to
  // saved return-to URL (from 401 redirect) or fallback to "/". Read during
  // render, clear in an effect: removing it while rendering lost the target
  // under StrictMode's double render.
  useEffect(() => {
    if (!isAuthenticated) return;
    try { sessionStorage.removeItem('postLoginRedirect'); } catch { /* ignore */ }
  }, [isAuthenticated]);
  if (isAuthenticated) {
    let returnTo = '/';
    try {
      returnTo = sessionStorage.getItem('postLoginRedirect') || '/';
    } catch { /* ignore */ }
    return <Navigate to={returnTo} replace />;
  }

  const onSubmit = async (data: FormData) => {
    setSubmitting(true);
    setLoginError(null);
    try {
      if (mode === 'ldap') {
        // [P0-1 audit 2026-05-19] Backend tự set httpOnly cookies — không
        // còn touch localStorage. Sau response, force fetchMe để authStore
        // pick up user profile từ cookie session.
        await api.post<LoginResponse>('/auth/ldap/login', {
          username: data.username,
          password: data.password,
        });
        useAuthStore.setState({ bootstrapped: false });
        await useAuthStore.getState().fetchMe();
        // [M1-M2 audit round 3] fetchMe swallows errors internally — check
        // isAuthenticated before navigating to prevent login-page flash on
        // early tab refresh when /users/me fails after LDAP cookie set.
        if (!useAuthStore.getState().isAuthenticated) {
          setLoginError(t('auth.profileLoadFailed', 'Đăng nhập thành công nhưng không tải được hồ sơ. Vui lòng thử lại.'));
          return;
        }
      } else {
        await login(data.username, data.password);
      }
      // [M12-M3 + CROSS-3 audit round 3] Navigate to saved redirect path
      // (set by 401 interceptor) so user returns to where they were.
      let returnTo = '/';
      try {
        const saved = sessionStorage.getItem('postLoginRedirect');
        if (saved) {
          returnTo = saved;
          sessionStorage.removeItem('postLoginRedirect');
        }
      } catch { /* ignore */ }
      navigate(returnTo, { replace: true });
    } catch (e: unknown) {
      const status = (e as { response?: { status?: number } })?.response?.status;
      setLoginError(
        status === 401
          ? t('auth.loginFailed', 'Sai tên đăng nhập hoặc mật khẩu')
          : extractApiError(e, t('auth.loginUnavailable', 'Không đăng nhập được lúc này. Vui lòng thử lại sau.')),
      );
    } finally {
      setSubmitting(false);
    }
  };

  const appName = branding?.app_name ?? t('auth.appName');
  const logoUrl = branding?.logo_url || null;
  // [P1-3 audit 2026-05-19] Chỉ hiện tab LDAP khi backend báo enabled — tránh
  // user nhập credential vào tab mà ngân hàng chưa cấu hình LDAP.
  const ldapEnabled = branding?.ldap_enabled === true;

  return (
    <div className="min-h-screen flex items-center justify-center bg-gradient-to-br from-background via-background to-primary/10 p-4">
      {/* Language toggle — Snowflake/Linear pattern: top-right access before login */}
      <div className="absolute top-4 right-4">
        <DropdownMenu>
          <DropdownMenuTrigger asChild>
            <Button variant="ghost" size="sm" className="gap-1.5">
              <Globe className="h-4 w-4" />
              <span className="text-sm">{i18n.language.toUpperCase()}</span>
            </Button>
          </DropdownMenuTrigger>
          <DropdownMenuContent align="end">
            {/* [Module 12 P1-3 2026-05-19] setLocale → BroadcastChannel sync
                các tab khác đang mở. */}
            <DropdownMenuItem onClick={() => setLocale('vi')}>
              🇻🇳 Tiếng Việt
            </DropdownMenuItem>
            <DropdownMenuItem onClick={() => setLocale('en')}>
              🇬🇧 English
            </DropdownMenuItem>
          </DropdownMenuContent>
        </DropdownMenu>
      </div>

      <div className="w-full max-w-sm">
        <div className="mb-8 flex flex-col items-center text-center">
          {logoUrl ? (
            <img
              src={logoUrl}
              alt={appName}
              className="mb-4 h-14 w-14 rounded-xl object-cover shadow-sm"
            />
          ) : (
            <div className="mb-4 flex h-14 w-14 items-center justify-center rounded-xl bg-primary text-primary-foreground font-bold text-2xl shadow-sm">
              {brandInitials(appName)}
            </div>
          )}
          <h1 className="text-2xl font-semibold tracking-tight">{appName}</h1>
          <p className="mt-1 text-sm text-muted-foreground">{t('auth.appTagline')}</p>
        </div>

        <Card>
          <CardHeader className="pb-3">
            <CardTitle className="text-lg">{t('auth.login')}</CardTitle>
          </CardHeader>
          <CardContent>
            {ldapEnabled && (
              <Tabs
                value={mode}
                onValueChange={(v) => setMode(v as 'local' | 'ldap')}
                className="mb-4"
              >
                <TabsList className="grid grid-cols-2 w-full">
                  <TabsTrigger value="local">{t('auth.tabLocal', 'Tài khoản nội bộ')}</TabsTrigger>
                  <TabsTrigger value="ldap">{t('auth.tabLdap', 'LDAP / AD')}</TabsTrigger>
                </TabsList>
                <TabsContent value="ldap" className="mt-3">
                  <p className="text-xs text-muted-foreground">
                    {t('auth.ldapHint', 'Dùng tài khoản LDAP/AD của doanh nghiệp.')}
                  </p>
                </TabsContent>
              </Tabs>
            )}

            <Form {...form}>
              <form onSubmit={form.handleSubmit(onSubmit)} className="space-y-4">
                <FormField
                  control={form.control}
                  name="username"
                  render={({ field }) => (
                    <FormItem>
                      <FormLabel>{t('auth.username')}</FormLabel>
                      <FormControl>
                        <Input
                          {...field}
                          autoComplete="username"
                          placeholder={t('auth.usernamePlaceholder')}
                          autoFocus
                        />
                      </FormControl>
                      <FormMessage />
                    </FormItem>
                  )}
                />

                <FormField
                  control={form.control}
                  name="password"
                  render={({ field }) => (
                    <FormItem>
                      <FormLabel>{t('auth.password')}</FormLabel>
                      <FormControl>
                        <div className="relative">
                          <Input
                            {...field}
                            type={showPassword ? 'text' : 'password'}
                            autoComplete="current-password"
                            placeholder={t('auth.passwordPlaceholder')}
                            className="pr-10"
                          />
                          <button
                            type="button"
                            onClick={() => setShowPassword((v) => !v)}
                            className="absolute right-1 top-1/2 -translate-y-1/2 flex h-8 w-8 items-center justify-center rounded text-muted-foreground hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                            aria-label={
                              showPassword ? t('auth.hidePassword') : t('auth.showPassword')
                            }
                            aria-pressed={showPassword}
                          >
                            {showPassword ? (
                              <EyeOff className="h-4 w-4" />
                            ) : (
                              <Eye className="h-4 w-4" />
                            )}
                          </button>
                        </div>
                      </FormControl>
                      <FormMessage />
                    </FormItem>
                  )}
                />

                {loginError && (
                  <p role="alert" className="rounded-md border border-danger-border bg-danger-bg px-3 py-2 text-sm text-danger-fg">
                    {loginError}
                  </p>
                )}
                <Button type="submit" className="w-full" disabled={submitting}>
                  {submitting && <Loader2 className="mr-2 h-4 w-4 animate-spin" />}
                  {submitting ? t('auth.loggingIn') : t('auth.login')}
                </Button>
              </form>
            </Form>
          </CardContent>
        </Card>
      </div>
    </div>
  );
}
