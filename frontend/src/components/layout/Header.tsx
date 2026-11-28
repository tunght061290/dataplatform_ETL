import { useEffect, type RefObject } from 'react';
import { Link, useLocation } from 'react-router-dom';
import { useTranslation } from 'react-i18next';
import { Menu, Moon, Search, Sun } from 'lucide-react';
import { usePipeline } from '@/hooks/usePipelines';
import { useUIStore } from '@/stores/uiStore';
import { useCommandPaletteStore } from '@/stores/commandPaletteStore';
import { Button } from '@/components/ui/button';
import {
  Tooltip,
  TooltipContent,
  TooltipProvider,
  TooltipTrigger,
} from '@/components/ui/tooltip';
import { NotificationBell } from '@/components/notifications/NotificationBell';
// 2026-05-26 — ApprovalsBell merged into NotificationBell as a 2nd tab.
import UserMenu from '@/components/layout/UserMenu';
import HelpMenu from '@/guidance/HelpMenu';

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

// [2026-05-21 round 4] Path prefixes that are section/group labels only —
// no React Router route is registered at these paths, so rendering them as
// <Link> 404s. Keep the segment visible (gives context) but render as plain
// text. Sourced from routes.tsx — sweep again when adding/removing routes.
const NON_ROUTABLE_PATHS: ReadonlySet<string> = new Set([
  '/admin/audit',         // only /logs + /reports
  '/admin/queries',       // only /history
  '/admin/notifications', // only /matrix (and /notifications is a separate top-level page)
]);

// [round 4 2026-05-21] Synthetic section crumb so top-level routes show the
// same sidebar grouping as routes whose URL already encodes the section
// (e.g. /governance/lineage already renders "Quản trị dữ liệu / Lineage";
// /dq used to render just "Chất lượng" → inconsistent). Maps URL root
// segment → i18n key for the section label. When the URL already starts
// with a known section path (e.g. `governance`), we skip the synthetic
// prefix to avoid duplicate labels.
const SECTION_OF_ROOT: Record<string, string> = {
  connections: 'nav.sectionData',
  pipelines: 'nav.sectionData',
  workspace: 'nav.sectionData',
  monitoring: 'nav.sectionObserve',
};
// URL roots that already render as a section label themselves — don't
// prepend a second synthetic crumb.
const SELF_SECTION_ROOTS: ReadonlySet<string> = new Set<string>([]);

function useBreadcrumb() {
  const { pathname } = useLocation();
  const { t } = useTranslation();
  const segments = pathname.split('/').filter(Boolean);
  const labels: Record<string, string> = {
    connections: t('nav.connections'),
    pipelines: t('nav.pipelines'),
    workspace: t('nav.workspace'),
    monitoring: t('nav.monitoring'),
    audit: t('nav.audit'),
    admin: t('nav.admin'),
    settings: t('nav.settings'),
    new: t('nav.crumb.new', 'Tạo mới'),
    sql: t('nav.crumb.sql', 'Soạn SQL'),
    edit: t('nav.crumb.edit', 'Chỉnh sửa'),
    runs: t('nav.crumb.runs', 'Lượt chạy'),
    dag: t('nav.crumb.dag', 'Đồ thị phụ thuộc'),
    drafts: t('nav.crumb.drafts', 'Bản nháp'),
    history: t('nav.crumb.history', 'Lịch sử'),
    glossary: t('nav.glossary'),
    'dropped-tables': t('nav.crumb.droppedTables', 'Bảng đã xóa'),
    recognizers: t('nav.crumb.recognizers', 'Nhận diện PII'),
    matrix: t('nav.crumb.matrix', 'Ma trận đăng ký'),
    reports: t('nav.crumb.reports', 'Báo cáo tuân thủ'),
    masking: t('nav.crumb.masking', 'Che dữ liệu'),
    'access-history': t('nav.crumb.accessHistory', 'Lịch sử truy cập'),
    logs: t('nav.crumb.logs', 'Nhật ký'),
    approvals: t('nav.crumb.approvals', 'Phê duyệt'),
    users: t('nav.crumb.users', 'Người dùng'),
    governance: t('nav.sectionGovernance'),
    lineage: t('nav.lineage'),
    // [UI AUDIT 2026-06-11] thiếu key → breadcrumb hiện raw "Metadata-workflows".
    'metadata-workflows': t('nav.metadataWorkflow'),
    // Non-routable group segments get human labels too — otherwise they'd
    // capitalize to "Cdc", "Assets", "Queries" which is ugly even as plain text.
    cdc: 'CDC',
    assets: t('nav.assetsGroup', { defaultValue: 'Tài sản' }),
    queries: t('nav.queriesGroup', { defaultValue: 'Truy vấn' }),
    notifications: t('nav.notifications'),
    'migration-helper': t('nav.migrationHelper', { defaultValue: 'Migration helper' }),
  };

  // Detect entity-detail patterns like /pipelines/<uuid> so we can render the
  // entity name instead of a raw UUID. Only pipelines fetched for now —
  // connections list page already shows names; standalone /connections/<uuid>
  // is unused.
  // CDC detail is /pipelines/cdc/<uuid> — resolve that id too (it showed
  // the raw UUID).
  const pipelineIdIndex =
    segments[0] === 'pipelines' && segments[1] === 'cdc' ? 2 : 1;
  const pipelineId =
    segments[0] === 'pipelines' && segments[pipelineIdIndex] && UUID_RE.test(segments[pipelineIdIndex])
      ? segments[pipelineIdIndex]
      : undefined;
  const { data: pipeline, error: pipelineError } = usePipeline(pipelineId);
  // [Module 12 P0-5 2026-05-19] Phân biệt "đang load" và "404" cho breadcrumb.
  // Trước đây UUID không resolve được → silent truncate "12345678" → user
  // tưởng entity tồn tại mà chỉ render dở. Giờ nếu error → "Không tìm thấy".
  const pipelineStatus = (pipelineError as { response?: { status?: number } } | null)
    ?.response?.status;
  const pipelineNotFound =
    pipelineId != null && pipelineStatus === 404;

  const resolveLabel = (seg: string, index: number): string => {
    if (labels[seg]) return labels[seg];
    if (UUID_RE.test(seg)) {
      if (segments[0] === 'pipelines' && index === pipelineIdIndex) {
        if (pipeline?.name) return pipeline.name;
        if (pipelineNotFound) return t('common.notFound.crumb');
      }
      // Fallback: truncate UUID to first 8 chars to keep breadcrumb readable.
      return seg.slice(0, 8);
    }
    return seg.charAt(0).toUpperCase() + seg.slice(1);
  };

  // Crumb dẫn tới route không tồn tại → render plain text thay vì <Link>:
  // NON_ROUTABLE_PATHS are section/group labels without an index route.
  const isNonClickable = (_seg: string, index: number): boolean => {
    const pathSoFar = '/' + segments.slice(0, index + 1).join('/');
    return NON_ROUTABLE_PATHS.has(pathSoFar);
  };

  if (segments.length === 0) {
    // Root (/) is the Dashboard itself — show its label as a non-clickable
    // current crumb. All other pages drop the Dashboard prefix per UX request
    // 2026-05-14: "Pipelines / Ingestion / <name>" instead of "Dashboard /
    // Pipelines / Ingestion / <name>".
    return [{ label: t('nav.dashboard'), to: '/', nonClickable: false }];
  }

  const crumbs = segments.map((s, i) => ({
    label: resolveLabel(s, i),
    to: '/' + segments.slice(0, i + 1).join('/'),
    nonClickable: isNonClickable(s, i),
  }));

  // [D-053 2026-05-14] Bỏ synthetic crumb "Ingestion" — trỏ về cùng URL
  // /pipelines như crumb "Pipelines" phía trước, gây trùng lặp visual
  // ("Pipelines / Ingestion" cả 2 link cùng đích). Breadcrumb gọn: chỉ
  // "Pipelines / <name>".

  // [round 4 2026-05-21] Prepend synthetic section crumb so /dq, /monitoring,
  // /pipelines etc. show the same sidebar grouping that /governance/lineage
  // gets "for free" because its URL encodes the section. Skip when the URL
  // root already IS a section segment (avoids "Governance / Governance /
  // Lineage" duplication).
  const root = segments[0];
  const sectionKey = root ? SECTION_OF_ROOT[root] : undefined;
  if (sectionKey && !SELF_SECTION_ROOTS.has(root)) {
    crumbs.unshift({
      label: t(sectionKey),
      to: '#',          // never used — section crumb is non-clickable
      nonClickable: true,
    });
  }

  return crumbs;
}

export default function Header({
  navigationButtonRef,
  onOpenNavigation,
}: {
  navigationButtonRef?: RefObject<HTMLButtonElement>;
  onOpenNavigation?: () => void;
}) {
  const crumbs = useBreadcrumb();
  const { t } = useTranslation();
  const { pathname } = useLocation();
  const { theme, toggleTheme } = useUIStore();
  // [Module 12 P0-4 2026-05-19] Palette state moved to Zustand store —
  // useGlobalKeyboardShortcuts() (wired ở AppLayout) là single keyboard
  // owner. Header chỉ dispatch open() cho click handlers.
  // [2026-05-20] Dialog instance đã được hoist lên AppLayout (single mount);
  // Header chỉ giữ setter để mở từ nút Search.
  const setPaletteOpen = useCommandPaletteStore((s) => s.setOpen);

  // Search + quick icons (notif/theme/collapse) hiện trong Header ở MỌI route
  // TRỪ /workspace (workspace có sidebar tự chứa chúng để tối đa không gian
  // editor). Pattern user xác nhận 2026-05-16.
  const showQuickActions = !pathname.startsWith('/workspace');

  // 2026-05-18 Search Audit: bare `/` focuses the page-level search box
  // (any SearchWithSuggestions marked with data-page-search). Mirrors GitHub
  // / Linear / Slack convention. Skipped when the user is already typing
  // inside an editable field so we don't hijack normal text input.
  useEffect(() => {
    const handler = (e: KeyboardEvent) => {
      if (e.key !== '/' || e.metaKey || e.ctrlKey || e.altKey || e.shiftKey) return;
      const t = e.target as HTMLElement | null;
      const tag = t?.tagName;
      if (
        tag === 'INPUT' ||
        tag === 'TEXTAREA' ||
        tag === 'SELECT' ||
        t?.isContentEditable
      ) {
        return;
      }
      const host = document.querySelector<HTMLElement>('[data-page-search]');
      const input = host?.querySelector<HTMLInputElement>('input');
      if (input) {
        e.preventDefault();
        input.focus();
        input.select();
      }
    };
    window.addEventListener('keydown', handler);
    return () => window.removeEventListener('keydown', handler);
  }, []);

  return (
    <TooltipProvider delayDuration={0}>
      <header className="flex h-12 items-center gap-3 border-b bg-background px-4 shrink-0">
        <Button
          ref={navigationButtonRef}
          variant="ghost"
          size="icon"
          className="h-8 w-8 shrink-0 md:hidden"
          onClick={onOpenNavigation}
          aria-label={t('batchWorkflow.navigation')}
        >
          <Menu className="h-4 w-4" />
        </Button>
        <nav className="flex min-w-0 flex-1 items-center gap-1 overflow-hidden whitespace-nowrap text-sm text-muted-foreground"
          aria-label={t('batchWorkflow.navigation')} title={crumbs.map((c) => c.label).join(' / ')}>
          {crumbs.map((c, i) => (
            <span key={`${c.to}-${i}`} className={i === crumbs.length - 1
              ? 'flex min-w-0 items-center gap-1'
              : 'hidden min-w-0 items-center gap-1 md:flex'}>
              {i > 0 && <span className="hidden shrink-0 text-muted-foreground/50 md:inline">/</span>}
              {i === crumbs.length - 1 ? (
                <span className="text-foreground font-medium truncate">{c.label}</span>
              ) : c.nonClickable ? (
                <span className="truncate">{c.label}</span>
              ) : (
                <Link to={c.to} className="truncate hover:text-foreground transition-colors">
                  {c.label}
                </Link>
              )}
            </span>
          ))}
        </nav>

        {showQuickActions && (
          <div className="ml-auto flex items-center gap-2 shrink-0">
            <button
              type="button"
              onClick={() => setPaletteOpen(true)}
              className="hidden md:flex items-center gap-2 h-8 w-64 rounded-md border bg-muted/30 px-3 text-xs text-muted-foreground hover:bg-muted/60 transition-colors"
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
            <Tooltip>
              <TooltipTrigger asChild>
                <Button
                  variant="ghost"
                  size="icon"
                  className="md:hidden h-8 w-8"
                  onClick={() => setPaletteOpen(true)}
                  aria-label={t('header.search')}
                >
                  <Search className="h-4 w-4" />
                </Button>
              </TooltipTrigger>
              <TooltipContent>{t('header.search')} (Ctrl+K)</TooltipContent>
            </Tooltip>
            <Tooltip>
              <TooltipTrigger asChild>
                <div>
                  <HelpMenu />
                </div>
              </TooltipTrigger>
              <TooltipContent>Trợ giúp & hướng dẫn</TooltipContent>
            </Tooltip>
            <Tooltip>
              <TooltipTrigger asChild>
                <div>
                  <NotificationBell />
                </div>
              </TooltipTrigger>
              <TooltipContent>{t('header.notifications')}</TooltipContent>
            </Tooltip>
            <Tooltip>
              <TooltipTrigger asChild>
                <Button
                  variant="ghost"
                  size="icon"
                  className="h-8 w-8"
                  onClick={toggleTheme}
                  aria-label={theme === 'dark' ? t('header.lightMode') : t('header.darkMode')}
                >
                  {theme === 'dark' ? <Sun className="h-4 w-4" /> : <Moon className="h-4 w-4" />}
                </Button>
              </TooltipTrigger>
              <TooltipContent>
                {theme === 'dark' ? t('header.lightMode') : t('header.darkMode')}
              </TooltipContent>
            </Tooltip>
            <UserMenu variant="compact" side="bottom" />
          </div>
        )}
      </header>
    </TooltipProvider>
  );
}
