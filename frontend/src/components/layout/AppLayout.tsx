import { useEffect, useRef, useState } from 'react';
import { Outlet, useLocation } from 'react-router-dom';
import Sidebar from './Sidebar';
import Header from './Header';
import { RouteErrorBoundary } from './ErrorBoundary';
import { GlobalCommandPalette } from './GlobalCommandPalette';
import WaveDrawerHost from './WaveDrawerHost';
import { AddNewTablesDialog } from '@/components/notifications/AddNewTablesDialog';
import { SchemaChangeReviewDialog } from '@/components/notifications/SchemaChangeReviewDialog';
import GuidedTourHost from '@/guidance/GuidedTourHost';
import GuidanceHint from '@/guidance/GuidanceHint';
import { useGlobalKeyboardShortcuts } from '@/hooks/useGlobalKeyboardShortcuts';
import { useNotificationsWS } from '@/hooks/useNotificationsWS';
import { useAuthStore } from '@/stores/authStore';
import { useCommandPaletteStore } from '@/stores/commandPaletteStore';
import { Sheet, SheetContent } from '@/components/ui/sheet';

// Snowsight-style edge-to-edge pages: workspace SQL editor cần chiều cao
// tối đa cho Monaco — ẩn global Header + remove main padding. Các page
// này tự render breadcrumb + HeaderActions trong toolbar của mình.
const EDGE_TO_EDGE_PREFIXES = ['/workspace'];

export default function AppLayout() {
  const { pathname } = useLocation();
  const [mobileNavigationOpen, setMobileNavigationOpen] = useState(false);
  const mobileNavigationButtonRef = useRef<HTMLButtonElement>(null);
  const edgeToEdge = EDGE_TO_EDGE_PREFIXES.some((p) => pathname.startsWith(p));
  // [Module 12 P0-4 2026-05-19] Single global keyboard shortcut owner —
  // Cmd/Ctrl+K toggle Command Palette. Trước đây bị duplicate giữa Header
  // + Sidebar listener.
  useGlobalKeyboardShortcuts();
  // One notifications socket per tab (was one per mounted NotificationBell).
  useNotificationsWS();
  // [2026-05-20] Command Palette dialog phải mount ở ĐÚNG 1 chỗ. Trước đây
  // Header + Sidebar mỗi nơi render 1 instance cùng đọc store → khi open=true
  // cả 2 dialog cùng mở, Radix focus-trap + overlay xung đột → flash rồi tự
  // đóng. Bây giờ AppLayout owns single instance; Header/Sidebar chỉ dispatch
  // `setOpen(true)` cho nút Search.
  const paletteOpen = useCommandPaletteStore((s) => s.open);
  const setPaletteOpen = useCommandPaletteStore((s) => s.setOpen);

  // [CROSS-2 audit round 3] Refetch /users/me when the tab becomes visible
  // again, so role changes (e.g. admin demote) propagate to the Sidebar
  // without requiring a full page reload. Without this, demoted users still
  // see admin nav items and get 403s on click.
  useEffect(() => {
    const handler = () => {
      if (document.visibilityState === 'visible') {
        void useAuthStore.getState().refetchMe();
      }
    };
    document.addEventListener('visibilitychange', handler);
    return () => document.removeEventListener('visibilitychange', handler);
  }, []);

  // WebSocket is the instant path for role changes. Route navigation and a
  // low-frequency visible-tab poll are the safety net when WS is blocked by a
  // proxy/firewall, so one navigation is sufficient and an idle tab converges
  // without the user repeatedly entering/leaving pages.
  useEffect(() => {
    void useAuthStore.getState().refetchMe();
    setMobileNavigationOpen(false);
  }, [pathname]);

  useEffect(() => {
    const timer = window.setInterval(() => {
      if (document.visibilityState === 'visible') {
        void useAuthStore.getState().refetchMe();
      }
    }, 30_000);
    return () => window.clearInterval(timer);
  }, []);

  return (
    <div className="flex h-screen bg-background text-foreground">
      <div className="hidden shrink-0 md:block">
        <Sidebar />
      </div>
      <Sheet open={mobileNavigationOpen} onOpenChange={setMobileNavigationOpen}>
        <SheetContent
          side="left"
          className="w-72 p-0 md:hidden"
          onCloseAutoFocus={(event) => {
            event.preventDefault();
            mobileNavigationButtonRef.current?.focus();
          }}
        >
          <Sidebar mobile />
        </SheetContent>
      </Sheet>
      <div className="min-w-0 flex flex-1 flex-col overflow-hidden">
        {!edgeToEdge && (
          <Header
            navigationButtonRef={mobileNavigationButtonRef}
            onOpenNavigation={() => setMobileNavigationOpen(true)}
          />
        )}
        <main className={edgeToEdge ? 'flex-1 overflow-hidden' : 'flex-1 overflow-y-auto p-3 sm:p-6'}>
          {/* RouteErrorBoundary key={pathname} reset state khi điều hướng — sau
              khi user click "Thử lại" và đi route khác sẽ không carry over error. */}
          {/* [Guidance] Bong bóng gợi ý hướng dẫn lần đầu — ngữ cảnh theo
              trang, không hiện ở màn edge-to-edge (workspace). */}
          {!edgeToEdge && <GuidanceHint />}
          <RouteErrorBoundary key={pathname}>
            <Outlet />
          </RouteErrorBoundary>
        </main>
      </div>
      <GlobalCommandPalette open={paletteOpen} onOpenChange={setPaletteOpen} />
      <WaveDrawerHost />
      {/* [2026-05-28] Single global instance — opened from NotificationBell
          intercept on event_metadata.kind="new_tables_detected". Mounted
          here so dialog persists after the dropdown closes mid-click. */}
      <AddNewTablesDialog />
      {/* [2026-06-04 Mức 1] Single global instance — opened from
          NotificationBell/Inbox intercept on
          event_metadata.kind="schema_columns_changed". */}
      <SchemaChangeReviewDialog />
      {/* [Guidance 2026-05-31] Tour hướng dẫn in-app — mount 1 instance duy
          nhất ở đây (tránh xung đột overlay/portal Radix). */}
      <GuidedTourHost />
      {/* [Guidance] Drawer "Hỏi trợ lý AI" — mở từ HelpMenu hoặc Ctrl+K. */}
    </div>
  );
}
