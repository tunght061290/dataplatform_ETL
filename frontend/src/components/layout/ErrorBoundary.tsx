// ErrorBoundary — bắt React render error để tránh white-screen.
//
// Dùng ở 2 cấp:
// 1. Route-level (`<RouteErrorBoundary>` trong AppLayout): catch toàn route.
// 2. Component-level: bọc Monaco editor / Lineage graph (3rd-party có risk
//    throw runtime). Fallback gọn hơn để không che hết screen.
//
// React không có built-in Error Boundary hook; phải dùng class component.
import { Component, type ErrorInfo, type ReactNode } from 'react';
import i18next from 'i18next';
import { AlertTriangle, RefreshCw } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { isStaleBuildError, reloadForNewBuild } from '@/lib/staleBuild';

interface Props {
  children: ReactNode;
  /** Tên block để hiển thị/log — vd "Monaco Editor", "Lineage Graph", "Route". */
  label?: string;
  /** "page" full-screen fallback; "block" inline card fallback. */
  variant?: 'page' | 'block';
  /** Custom fallback element (override default UI). */
  fallback?: (error: Error, reset: () => void) => ReactNode;
}

interface State {
  error: Error | null;
  errorId: string | null;
}

// [Module 12 P1-2 2026-05-19] Random error_id helper. crypto.randomUUID
// available trong tất cả modern browser (Chrome 92+, FF 95+, Safari 15.4+).
// Fallback Math.random nếu polyfill thiếu (older test envs).
function genErrorId(): string {
  try {
    if (typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function') {
      return crypto.randomUUID().slice(0, 8);
    }
  } catch {
    // fall through
  }
  return Math.random().toString(36).slice(2, 10);
}

export class ErrorBoundary extends Component<Props, State> {
  state: State = { error: null, errorId: null };

  static getDerivedStateFromError(error: Error): State {
    return { error, errorId: genErrorId() };
  }

  componentDidCatch(error: Error, info: ErrorInfo) {
    // A screen from a build that has since been replaced: its chunk is gone.
    // Not a fault to report — load the current build.
    if (isStaleBuildError(error) && reloadForNewBuild()) return;
    // structlog không khả dụng ở browser; dùng console.error — sẽ được Sentry
    // (nếu cài) bắt qua window.onerror. Không log info.componentStack ra UI
    // vì có thể leak path internal.
    // [Module 12 P1-2 2026-05-19] error.message có thể chứa internal path
    // (vd "Cannot read property 'tables' of /pipelines/abc123") — KHÔNG render
    // ra UI nữa, chỉ hiển thị error_id để user gửi cho support tra log.
    // eslint-disable-next-line no-console
    console.error(
      `[ErrorBoundary${this.props.label ? ` - ${this.props.label}` : ''}] id=${this.state.errorId}`,
      error,
      info.componentStack,
    );
  }

  reset = () => {
    this.setState({ error: null, errorId: null });
  };

  render() {
    const { error, errorId } = this.state;
    if (!error) return this.props.children;

    if (this.props.fallback) {
      return this.props.fallback(error, this.reset);
    }

    const isPage = this.props.variant !== 'block';
    const label = this.props.label ?? 'component';
    const staleBuild = isStaleBuildError(error);

    return (
      <div
        className={
          isPage
            ? 'flex h-full min-h-[400px] w-full items-center justify-center p-6'
            : 'flex h-full min-h-[120px] w-full items-center justify-center rounded-md border border-dashed bg-muted/30 p-4'
        }
      >
        <div className="flex max-w-md flex-col items-center gap-3 text-center">
          <div className="flex h-12 w-12 items-center justify-center rounded-full bg-destructive/10 text-destructive">
            <AlertTriangle className="h-6 w-6" />
          </div>
          <div className="space-y-1">
            <p className="font-semibold">
              {staleBuild
                ? i18next.t('errorBoundary.newVersionTitle')
                : i18next.t('errorBoundary.title')}
            </p>
            <p className="text-sm text-muted-foreground">
              {staleBuild
                ? i18next.t('errorBoundary.newVersionDesc')
                : isPage
                  ? i18next.t('errorBoundary.descPage', { label })
                  : i18next.t('errorBoundary.descBlock', { label })}
            </p>
          </div>
          {/* [Module 12 P1-2 2026-05-19] KHÔNG render error.message ra UI nữa
              — message có thể chứa internal path / state info. Chỉ show
              error_id để user paste vào support ticket; full detail vào
              browser devtools console.error. */}
          {!staleBuild && (
            <p className="text-xs text-muted-foreground tabular">
              {i18next.t('errorBoundary.genericMessage', { errorId: errorId ?? '—' })}
            </p>
          )}
          <div className="flex gap-2">
            {!staleBuild && (
              <Button size="sm" variant="outline" onClick={this.reset}>
                <RefreshCw className="mr-1 h-3.5 w-3.5" />
                {i18next.t('errorBoundary.retry')}
              </Button>
            )}
            {(isPage || staleBuild) && (
              <Button size="sm" onClick={() => window.location.reload()}>
                {i18next.t('errorBoundary.reload')}
              </Button>
            )}
          </div>
        </div>
      </div>
    );
  }
}

/** Route-level wrapper — dùng trong AppLayout để catch toàn route. */
export function RouteErrorBoundary({ children }: { children: ReactNode }) {
  return (
    <ErrorBoundary label="Route" variant="page">
      {children}
    </ErrorBoundary>
  );
}
