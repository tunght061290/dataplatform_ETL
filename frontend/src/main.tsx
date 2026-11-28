import React from 'react';
import ReactDOM from 'react-dom/client';
import { RouterProvider } from 'react-router-dom';
import { QueryClientProvider } from '@tanstack/react-query';
import { Toaster } from 'sonner';
import { router } from './routes';
import { useUIStore } from '@/stores/uiStore';
import { fetchPublicBranding } from '@/hooks/useSettings';
import { queryClient } from '@/lib/queryClient';
import { SessionExpiredDialog } from '@/components/auth/SessionExpiredDialog';
import { installStaleBuildRecovery } from '@/lib/staleBuild';
import '@/i18n';
import '@/lib/locale';
import '@fontsource/inter/400.css';
import '@fontsource/inter/500.css';
import '@fontsource/inter/600.css';
import '@fontsource/inter/700.css';
import '@fontsource/jetbrains-mono/400.css';
import '@fontsource/jetbrains-mono/500.css';
import './styles.css';

// The backend answers `#0ea5e9` when no colour was ever saved
// (settings/service.py). Treat that as "not set": applying it would repaint
// the whole app sky-blue instead of the design token.
const UNSET_BRAND_COLOR = '#0ea5e9';

function hexToHsl(hex: string): [number, number, number] | null {
  const m = /^#?([0-9a-f]{6})$/i.exec(hex.trim());
  if (!m) return null;
  const n = parseInt(m[1], 16);
  const r = ((n >> 16) & 255) / 255;
  const g = ((n >> 8) & 255) / 255;
  const b = (n & 255) / 255;
  const max = Math.max(r, g, b);
  const min = Math.min(r, g, b);
  const l = (max + min) / 2;
  if (max === min) return [0, 0, Math.round(l * 100)];
  const d = max - min;
  const s = l > 0.5 ? d / (2 - max - min) : d / (max + min);
  let h = max === r ? (g - b) / d + (g < b ? 6 : 0) : max === g ? (b - r) / d + 2 : (r - g) / d + 4;
  h *= 60;
  return [Math.round(h), Math.round(s * 100), Math.round(l * 100)];
}

/** Admin "Màu thương hiệu" drives the primary token (buttons, focus ring). */
function applyBrandColor(color: string | null | undefined) {
  const id = 'brand-color-tokens';
  document.getElementById(id)?.remove();
  if (!color || color.toLowerCase() === UNSET_BRAND_COLOR) return;
  const hsl = hexToHsl(color);
  if (!hsl) return;
  const [h, sat, l] = hsl;
  const dark = Math.min(l + 8, 70);
  const style = document.createElement('style');
  style.id = id;
  style.textContent =
    `:root{--primary:${h} ${sat}% ${l}%;--ring:${h} ${sat}% ${l}%}` +
    `.dark{--primary:${h} ${sat}% ${dark}%;--ring:${h} ${sat}% ${dark}%}`;
  document.head.appendChild(style);
}

function applyBranding(b: {
  app_name: string;
  primary_color: string;
  favicon_url: string | null;
}) {
  if (b.app_name) document.title = b.app_name;
  applyBrandColor(b.primary_color);
  if (b.favicon_url) {
    let link = document.querySelector<HTMLLinkElement>('link[rel="icon"]');
    if (!link) {
      link = document.createElement('link');
      link.rel = 'icon';
      document.head.appendChild(link);
    }
    link.href = b.favicon_url;
  }
}

function Root() {
  const theme = useUIStore((s) => s.theme);
  /* [M12-C2 audit round 3] Wait for Zustand persist hydration before
     toggling the dark class. The inline <script> in index.html sets
     .dark synchronously from localStorage. Without this guard, React's
     first render uses the default theme ('light') and removes .dark,
     causing a 50-100ms white flash (FOUC) before hydration restores it. */
  const [hydrated, setHydrated] = React.useState(() =>
    useUIStore.persist.hasHydrated(),
  );
  React.useEffect(() => {
    if (hydrated) return;
    const unsub = useUIStore.persist.onFinishHydration(() =>
      setHydrated(true),
    );
    return unsub;
  }, [hydrated]);
  React.useEffect(() => {
    if (!hydrated) return;
    document.documentElement.classList.toggle('dark', theme === 'dark');
  }, [theme, hydrated]);

  React.useEffect(() => {
    let active = true;
    fetchPublicBranding()
      .then((b) => {
        if (active) applyBranding(b);
      })
      .catch(() => {
        /* keep defaults */
      });
    return () => {
      active = false;
    };
  }, []);

  return (
    <QueryClientProvider client={queryClient}>
      <React.Suspense
        fallback={
          <div
            className="flex min-h-screen items-center justify-center bg-background"
            role="status"
            aria-live="polite"
            aria-label="Đang tải trang"
          >
            <div className="h-7 w-7 animate-spin rounded-full border-2 border-muted border-t-primary" />
          </div>
        }
      >
        <RouterProvider router={router} />
      </React.Suspense>
      <SessionExpiredDialog />
      <Toaster richColors closeButton position="top-right" theme={theme === 'dark' ? 'dark' : 'light'} />
    </QueryClientProvider>
  );
}

installStaleBuildRecovery();

ReactDOM.createRoot(document.getElementById('root')!).render(
  <React.StrictMode>
    <Root />
  </React.StrictMode>,
);
