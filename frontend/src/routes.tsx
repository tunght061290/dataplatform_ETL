import { lazy, useEffect } from 'react';
import { Loader2 } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { createBrowserRouter, Navigate, Outlet } from 'react-router-dom';
import { Button } from '@/components/ui/button';
import { useAuthStore } from '@/stores/authStore';
import { hasRole } from '@/lib/roles';
import { type AppModule, useMyModuleAccess } from '@/hooks/useRoleAccess';

// Route-level splitting keeps heavy editors, charts and graph libraries out of
// the bootstrap bundle. Login and the authenticated shell are split as well,
// so public login does not download navigation/help/notification features.
// Each page remains cached by the browser after its first visit.
const AppLayout = lazy(() => import('@/components/layout/AppLayout'));
const LoginPage = lazy(() => import('@/pages/LoginPage'));
const DashboardPage = lazy(() => import('@/pages/DashboardPage'));
const ConnectionsPage = lazy(() => import('@/pages/connections/ConnectionsPage'));
const PipelinesPage = lazy(() => import('@/pages/pipelines/PipelinesPage'));
const PipelineDetailPage = lazy(() => import('@/pages/pipelines/PipelineDetailPage'));
const WizardDraftsPage = lazy(() => import('@/pages/pipelines/WizardDraftsPage'));
const SQLWorkspacePage = lazy(() => import('@/pages/workspace/SQLWorkspacePage'));
const WorkspaceHistoryPage = lazy(() => import('@/pages/workspace/WorkspaceHistoryPage'));
const MonitoringPage = lazy(() => import('@/pages/monitoring/MonitoringPage'));
const NotificationInboxPage = lazy(
  () => import('@/pages/notifications/NotificationInboxPage'),
);
const SettingsPage = lazy(() => import('@/pages/settings/SettingsPage'));
const SubscriptionMatrixPage = lazy(
  () => import('@/pages/admin/SubscriptionMatrixPage'),
);
const AuditLogPage = lazy(() => import('@/pages/admin/AuditLogPage'));
const QueryHistoryPage = lazy(() => import('@/pages/admin/QueryHistoryPage'));
const BatchPlannerStatePage = lazy(() => import('@/pages/admin/BatchPlannerStatePage'));
const NotFoundPage = lazy(() => import('@/pages/NotFoundPage'));
const ForbiddenPage = lazy(() => import('@/pages/ForbiddenPage'));

function BootErrorScreen({ onRetry }: { onRetry: () => void }) {
  const { t } = useTranslation();
  return (
    <div className="flex h-screen flex-col items-center justify-center gap-3 p-6 text-center">
      <p className="text-base font-semibold">{t('auth.bootErrorTitle', 'Không kết nối được máy chủ')}</p>
      <p className="max-w-md text-sm text-muted-foreground">
        {t('auth.bootErrorDesc', 'Hệ thống tạm thời không phản hồi. Phiên đăng nhập của bạn vẫn được giữ — hãy thử lại sau ít phút.')}
      </p>
      <Button onClick={onRetry}>{t('common.retry', 'Thử lại')}</Button>
    </div>
  );
}

function ProtectedRoute({ roles, module }: { roles?: string[]; module?: AppModule }) {
  const { isAuthenticated, user, bootstrapped, bootError, fetchMe, retryBoot } = useAuthStore();
  const moduleAccessQ = useMyModuleAccess(
    user?.id,
    Boolean(module && isAuthenticated),
  );

  useEffect(() => {
    if (!bootstrapped) {
      void fetchMe();
    }
  }, [bootstrapped, fetchMe]);

  if (!bootstrapped) {
    return (
      <div className="flex h-screen items-center justify-center">
        <Loader2 className="h-6 w-6 animate-spin text-muted-foreground" />
      </div>
    );
  }

  // Server unreachable (502/503/network) is not "signed out": keep the
  // session and offer a retry instead of bouncing to /login.
  if (bootError) return <BootErrorScreen onRetry={() => void retryBoot()} />;
  if (!isAuthenticated) return <Navigate to="/login" replace />;

  if (module && moduleAccessQ.isLoading) {
    return (
      <div className="flex h-screen items-center justify-center">
        <Loader2 className="h-6 w-6 animate-spin text-muted-foreground" />
      </div>
    );
  }

  // Fail back to the legacy role guard during a rolling deploy where an old
  // API worker may not expose /role-access/me yet. A successful response is
  // authoritative for menu + direct URL entry.
  // Say why instead of silently landing on the dashboard (a typed or
  // bookmarked URL looked like a broken link).
  if (module && moduleAccessQ.data && !moduleAccessQ.data.includes(module)) {
    return <ForbiddenPage />;
  }

  if (roles && roles.length > 0 && !hasRole(user, ...roles)) {
    return <ForbiddenPage />;
  }

  return <Outlet />;
}

export const router = createBrowserRouter([
  { path: '/login', element: <LoginPage /> },
  {
    element: <ProtectedRoute />,
    children: [
      {
        element: <AppLayout />,
        children: [
          { path: '/', element: <DashboardPage /> },
          {
            element: <ProtectedRoute roles={['admin', 'de']} />,
            children: [
              {
                element: <ProtectedRoute module="connections" />,
                children: [{ path: '/connections', element: <ConnectionsPage /> }],
              },
              {
                element: <ProtectedRoute module="pipelines" />,
                children: [
                  { path: '/pipelines', element: <PipelinesPage /> },
                  { path: '/pipelines/drafts', element: <WizardDraftsPage /> },
                  { path: '/pipelines/:id', element: <PipelineDetailPage /> },
                ],
              },
            ],
          },
          {
            element: <ProtectedRoute module="workspace" />,
            children: [
              { path: '/workspace', element: <SQLWorkspacePage /> },
              { path: '/workspace/history', element: <WorkspaceHistoryPage /> },
            ],
          },
          {
            element: <ProtectedRoute roles={['admin', 'de']} module="monitoring" />,
            children: [
              { path: '/monitoring', element: <MonitoringPage /> },
              {
                path: '/monitoring/overview',
                element: <Navigate to="/monitoring?tab=overview" replace />,
              },
              {
                path: '/monitoring/pipelines',
                element: <Navigate to="/monitoring?tab=pipelines" replace />,
              },
              {
                path: '/monitoring/alerts',
                element: <Navigate to="/monitoring?tab=alerts" replace />,
              },
              {
                path: '/monitoring/rules',
                element: <Navigate to="/monitoring?tab=rules" replace />,
              },
              // System Health consolidated as 6th tab inside MonitoringPage; legacy URL redirects.
              {
                path: '/monitoring/system',
                element: <Navigate to="/monitoring?tab=system" replace />,
              },
            ],
          },
          { path: '/notifications', element: <NotificationInboxPage /> },
          { path: '/settings', element: <SettingsPage /> },
          {
            // Account-wide query history — the API allows admin + DE
            // (query_history_admin.py); the route used to be admin-only.
            element: <ProtectedRoute roles={['admin', 'de']} />,
            children: [{ path: '/admin/queries/history', element: <QueryHistoryPage /> }],
          },
          {
            element: <ProtectedRoute roles={['admin']} />,
            children: [
              // Sprint H: admin pages consolidated under /settings tabs
              { path: '/admin', element: <Navigate to="/settings?tab=users" replace /> },
              { path: '/admin/users', element: <Navigate to="/settings?tab=users" replace /> },
              {
                path: '/admin/settings',
                element: <Navigate to="/settings?tab=system" replace />,
              },
              { path: '/admin/notifications/matrix', element: <SubscriptionMatrixPage /> },
              // FINAL_BATCH 18+21+64 observability dashboard
              { path: '/admin/batch-planner-state', element: <BatchPlannerStatePage /> },
              // Audit / Compliance hidden from sidebar Sprint H, URL still accessible
              { path: '/admin/audit/logs', element: <AuditLogPage /> },
              // Old standalone URL → its place in Settings → Kiểm toán.
              { path: '/admin/audit/reports', element: <Navigate to="/settings?tab=audit&sub=reports" replace /> },
              // T1.6 — Iceberg dropped tables (admin): lives in Settings now.
              { path: '/admin/dropped-tables', element: <Navigate to="/settings?tab=dropped-tables" replace /> },
              // 2026-06-12 — Access history gộp vào Settings → Audit (sub=access).
              { path: '/admin/access-history', element: <Navigate to="/settings?tab=audit&sub=access" replace /> },
            ],
          },
          // [Module 12 P1-9 2026-05-19] Custom 404 inside authenticated tree
          // — render NotFoundFallback trong AppLayout (giữ sidebar + header)
          // thay vì silent redirect tới Dashboard.
          { path: '*', element: <NotFoundPage /> },
        ],
      },
    ],
  },
  // Fallback ngoài authenticated tree (chưa login + unknown path) → /login
  // sẽ được hit qua ProtectedRoute redirect.
  { path: '*', element: <Navigate to="/" replace /> },
]);
