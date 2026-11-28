// M4 SQL Workspace — 3 panel resizable + multi-tab (max 10) + Monaco editor.
//
// Layout (Snowsight-inspired, 2026-05-16 — gain ~36px editor height):
//   ┌─ Schema (20%) ─┬── Editor + Results (80%) ──────────────────────┐
//   │                │ [Tabs][+]│[Run][Fmt][Save][.sql]│✓rows·ms│[Hist][Prof] │
//   │                │ ┌── Editor (70%) ────────────────────┐         │
//   │                │ │ Monaco                             │         │
//   │                │ └────────────────────────────────────┘         │
//   │                │ ┌── Results (30%) ───────────────────┐         │
//   │                │ │ Table + status bar                 │         │
//   │                │ └────────────────────────────────────┘         │
//   └────────────────┴────────────────────────────────────────────────┘
// Đã GỘP tab bar + toolbar vào 1 hàng (tiết kiệm ~36px). Inline metrics
// (rows · duration · tables) hiển thị giữa toolbar — vẫn thấy được khi
// user thu nhỏ Results panel.
import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import GuidanceLightbulb from '@/guidance/GuidanceLightbulb';
import { useLocation, useNavigate } from 'react-router-dom';
import { useTranslation } from 'react-i18next';
import { Panel, PanelGroup, PanelResizeHandle } from 'react-resizable-panels';
import {
  Activity,
  ChevronRight,
  Download,
  History,
  Keyboard,
  Play,
  Plus,
  Save,
  Square,
  Wand2,
  X,
} from 'lucide-react';
import { toast } from 'sonner';
import { extractApiError, toastApiError } from '@/lib/apiError';
import api from '@/lib/api';
import { Button } from '@/components/ui/button';
import { Tooltip, TooltipContent, TooltipProvider, TooltipTrigger } from '@/components/ui/tooltip';
import { ConfirmDialog } from '@/components/ui/confirm-dialog';
import { cn, safeRandomId } from '@/lib/utils';
import { useQueryExecute, useQueryExport } from '@/hooks/useQuery';
import { useUnsavedChanges } from '@/hooks/useUnsavedChanges';
import type { ExportFormat } from '@/types/query';
import SchemaExplorer from './SchemaExplorer';
import SqlEditor, { formatSqlBasic, type SqlEditorHandle, type SchemaNamespace } from './SqlEditor';
import ResultsPanel, { type ResultEntry } from './ResultsPanel';
import SaveQueryDialog from './SaveQueryDialog';
import HistorySavedDialog from './HistorySavedDialog';
import { ProfileDialog } from './ProfileDialog';
import KeyboardHelp from './KeyboardHelp';
import MyWorkspacePanel from './MyWorkspacePanel';
import QueryHistoryDock from './QueryHistoryDock';
import { MAX_TABS } from './constants';

/** A1 — số ResultEntry tối đa giữ trong 1 tab (sliding window). */
const MAX_RESULTS_PER_TAB = 5;

const LS_KEY = 'sql_workspace_tabs';
const LS_ACTIVE = 'sql_workspace_active';

interface Tab {
  id: string;
  name: string;
  sql: string;
  /** S1 — ID của saved query nếu tab này được mở từ MyWorkspace panel. */
  fileId?: string | null;
  /** [M11-M1 audit round 3] Original SQL snapshot when a saved query is loaded.
   *  Used by isDirty to detect edits on saved queries (was previously skipped). */
  originalSql?: string | null;
  /** A1 — danh sách các lần Run của tab này. Lần mới nhất ở cuối. */
  results: ResultEntry[];
  activeResultId: string | null;
}

const STARTER_SQL = '-- Viết SQL của bạn ở đây\nSELECT 1 AS hello;';

// W4 — inline-rename tab pill. Snowsight: double-click name → editable;
// Enter saves, Esc cancels. Persisted via existing tab patch.
/** Same rule as the page-level guard: real SQL that is not saved as-is. */
function isTabDirty(tab: Tab): boolean {
  const sql = (tab.sql ?? '').trim();
  if (!sql || sql === STARTER_SQL.trim()) return false;
  if (tab.fileId && tab.originalSql != null) return sql !== (tab.originalSql ?? '').trim();
  return !tab.fileId;
}

function TabPill({
  tab,
  active,
  onActivate,
  onClose,
  onRename,
}: {
  tab: Tab;
  active: boolean;
  onActivate: () => void;
  onClose: () => void;
  onRename: (name: string) => void;
}) {
  const dirty = isTabDirty(tab);
  const { t } = useTranslation();
  const [editing, setEditing] = useState(false);
  const [draft, setDraft] = useState(tab.name);

  const commit = () => {
    const next = draft.trim();
    if (next && next !== tab.name) onRename(next);
    else setDraft(tab.name);
    setEditing(false);
  };

  return (
    <div
      onClick={() => !editing && onActivate()}
      onDoubleClick={() => {
        setDraft(tab.name);
        setEditing(true);
      }}
      className={cn(
        'group flex items-center gap-1 rounded-t border border-b-0 px-2 py-1 text-xs cursor-pointer',
        active
          ? 'bg-background border-border'
          : 'border-transparent bg-transparent text-muted-foreground hover:bg-accent',
      )}
    >
      {editing ? (
        <input
          autoFocus
          value={draft}
          onChange={(e) => setDraft(e.target.value)}
          onBlur={commit}
          onKeyDown={(e) => {
            if (e.key === 'Enter') commit();
            else if (e.key === 'Escape') {
              setDraft(tab.name);
              setEditing(false);
            }
          }}
          onClick={(e) => e.stopPropagation()}
          className="max-w-[120px] bg-background border rounded px-1 text-xs"
        />
      ) : (
        <span className="max-w-[120px] truncate" title={t('workspace.page.doubleClickRename')}>
          {tab.name}
        </span>
      )}
      {dirty && (
        <span
          className="h-1.5 w-1.5 shrink-0 rounded-full bg-amber-500"
          title={t('workspace.page.tabUnsaved', 'Chưa lưu')}
          aria-label={t('workspace.page.tabUnsaved', 'Chưa lưu')}
        />
      )}
      <button
        type="button"
        className="rounded-sm opacity-50 hover:opacity-100 focus-visible:opacity-100 focus-visible:outline-none focus-visible:ring-1 focus-visible:ring-ring"
        aria-label={t('workspace.page.closeTab', 'Đóng tab')}
        onClick={(e) => {
          e.stopPropagation();
          onClose();
        }}
      >
        <X className="h-3 w-3" />
      </button>
    </div>
  );
}

const newTab = (n: number, sqlOverride?: string): Tab => ({
  id: safeRandomId(),
  name: `Query ${n}`,
  sql: sqlOverride ?? STARTER_SQL,
  results: [],
  activeResultId: null,
});

/** Restore tabs từ localStorage. Chỉ phục hồi sql/name, KHÔNG phục hồi
 *  result/error vì kết quả phụ thuộc role hiện tại + datalake state. */
function restoreTabs(): { tabs: Tab[]; activeId: string; counter: number } {
  try {
    const raw = localStorage.getItem(LS_KEY);
    if (raw) {
      const parsed = JSON.parse(raw) as Array<Pick<Tab, 'id' | 'name' | 'sql'>>;
      if (Array.isArray(parsed) && parsed.length > 0) {
        const tabs: Tab[] = parsed.map((p) => ({
          id: p.id ?? safeRandomId(),
          name: p.name ?? 'Query',
          sql: p.sql ?? '',
          results: [],
          activeResultId: null,
        }));
        const active = localStorage.getItem(LS_ACTIVE);
        const activeId = active && tabs.some((t) => t.id === active) ? active : tabs[0].id;
        // counter = max số trong name "Query N" (best-effort)
        const counter = tabs.reduce((m, t) => {
          const n = Number(t.name.replace(/^Query\s+/, ''));
          return Number.isFinite(n) ? Math.max(m, n) : m;
        }, 0);
        return { tabs, activeId, counter: counter || tabs.length };
      }
    }
  } catch {
    /* ignore corrupted */
  }
  const tab = newTab(1);
  return { tabs: [tab], activeId: tab.id, counter: 1 };
}

export default function SQLWorkspacePage() {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const location = useLocation();
  const initial = useMemo(restoreTabs, []);
  const [tabs, setTabs] = useState<Tab[]>(initial.tabs);
  const [activeId, setActiveId] = useState<string>(initial.activeId);
  const tabCounter = useRef(initial.counter);
  const editorRef = useRef<SqlEditorHandle | null>(null);

  const [saveOpen, setSaveOpen] = useState(false);
  const [historyOpen, setHistoryOpen] = useState(false);
  const [profileOpen, setProfileOpen] = useState(false);
  const [kbdOpen, setKbdOpen] = useState(false);
  // Module 11 P1-7 audit 2026-05-19: cancelling state cho "Dừng" button.
  // Khi user click → set true → button hiển thị "Đang hủy..." cho đến khi
  // exec.isPending false (StarRocks settle). Tránh impression "đã hủy" trong
  // khi backend còn chạy.
  const [cancelling, setCancelling] = useState(false);
  // S5 — Docked History panel toggle
  const [historyDockOpen, setHistoryDockOpen] = useState(false);
  // A8 — schema tree được SchemaExplorer fetch, lift lên đây để cấp cho
  // SqlEditor làm autocomplete RBAC-aware.
  const [schemaTree, setSchemaTree] = useState<SchemaNamespace[]>([]);

  const exec = useQueryExecute();
  const exp = useQueryExport();

  const activeTab = tabs.find((t) => t.id === activeId) ?? tabs[0];

  // Module 11 P1-6 audit 2026-05-19: block tab close / navigation khi có SQL
  // chưa được save vào saved_queries. Chỉ trigger khi activeTab có nội dung
  // thực (không phải STARTER_SQL trống) và chưa link tới fileId (saved).
  // localStorage auto-save vẫn giữ — đây là defense-in-depth cho user lỡ
  // close hard browser.
  // [M11-M1 audit round 3] Track originalSql for saved queries — compare
  // current editor value against snapshot taken when file was opened. Previously
  // fileId tabs were always "clean", losing unsaved edits on navigation.
  const isDirty = useMemo(() => {
    if (!activeTab) return false;
    const sql = (activeTab.sql ?? '').trim();
    if (!sql || sql === STARTER_SQL.trim()) return false;
    // Saved query: dirty if current SQL differs from the snapshot taken at load time
    if (activeTab.fileId && activeTab.originalSql != null) {
      return sql !== (activeTab.originalSql ?? '').trim();
    }
    // New (unsaved) tab with real content is always dirty
    return !activeTab.fileId;
  }, [activeTab]);
  // 2026-05-20 — capture blocker so SPA nav (sidebar click) surfaces the
  // ConfirmDialog. Previously the return was discarded → useBlocker installed
  // but UI never rendered a prompt, so clicks on other menu items silently
  // halted with no feedback.
  const navBlocker = useUnsavedChanges(isDirty);
  // [2026-05-21] Fix Leave-button stuck: ConfirmDialog gọi onConfirm()
  // (= proceed) → ngay sau đó gọi onOpenChange(false). Tại microtask đó
  // React chưa flush state mới → navBlocker.state vẫn === 'blocked',
  // dẫn tới nhánh reset() chạy → CANCEL chính cái proceed vừa gọi.
  // Track intent qua ref để skip reset khi vừa confirm xong.
  const confirmedLeaveRef = useRef(false);

  // Reset cancelling state khi query settle (success / error / cancel).
  useEffect(() => {
    if (!exec.isPending && cancelling) setCancelling(false);
  }, [exec.isPending, cancelling]);
  const activeResult = useMemo(() => {
    if (!activeTab || activeTab.results.length === 0) return null;
    return (
      activeTab.results.find((r) => r.id === activeTab.activeResultId) ??
      activeTab.results[activeTab.results.length - 1]
    );
  }, [activeTab]);

  // A7 — nếu navigate sang đây với location.state.presetSql (từ WorkspaceHistoryPage)
  // → mở tab mới preload SQL. Chỉ chạy 1 lần, clear state ngay để không re-trigger.
  useEffect(() => {
    const state = location.state as { presetSql?: string } | null;
    const presetSql = state?.presetSql;
    if (!presetSql) return;
    if (tabs.length >= MAX_TABS) {
      toast.warning(t('workspace.page.maxTabsHistory', { max: MAX_TABS }));
      navigate('.', { replace: true, state: null });
      return;
    }
    tabCounter.current += 1;
    const tab = newTab(tabCounter.current, presetSql);
    setTabs((prev) => [...prev, tab]);
    setActiveId(tab.id);
    navigate('.', { replace: true, state: null });
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [location.state]);

  // Auto-save tabs vào localStorage mỗi khi sql/name/order đổi.
  useEffect(() => {
    try {
      const data = tabs.map((t) => ({ id: t.id, name: t.name, sql: t.sql }));
      localStorage.setItem(LS_KEY, JSON.stringify(data));
      localStorage.setItem(LS_ACTIVE, activeId);
    } catch {
      /* quota / private mode → ignore */
    }
  }, [tabs, activeId]);

  const patchTab = useCallback(
    (id: string, patch: Partial<Tab>) => {
      setTabs((prev) => prev.map((t) => (t.id === id ? { ...t, ...patch } : t)));
    },
    [],
  );

  const addTab = () => {
    if (tabs.length >= MAX_TABS) {
      toast.warning(t('workspace.page.maxTabs', { max: MAX_TABS }));
      return;
    }
    tabCounter.current += 1;
    const tab = newTab(tabCounter.current);
    setTabs((prev) => [...prev, tab]);
    setActiveId(tab.id);
  };

  // Closing a tab with unsaved SQL threw it away silently — ask first.
  const [confirmCloseTab, setConfirmCloseTab] = useState<string | null>(null);
  const closeTab = (id: string) => {
    setTabs((prev) => {
      const next = prev.filter((tb) => tb.id !== id);
      if (next.length === 0) {
        tabCounter.current = 1;
        const tab = newTab(1);
        setActiveId(tab.id);
        return [tab];
      }
      if (id === activeId) setActiveId(next[next.length - 1].id);
      return next;
    });
  };

  // A1 — push một ResultEntry mới vào tab, cap sliding window.
  const pushResult = useCallback(
    (tabId: string, entry: ResultEntry) => {
      setTabs((prev) =>
        prev.map((t) => {
          if (t.id !== tabId) return t;
          const merged = [...t.results, entry];
          const capped =
            merged.length > MAX_RESULTS_PER_TAB
              ? merged.slice(merged.length - MAX_RESULTS_PER_TAB)
              : merged;
          return { ...t, results: capped, activeResultId: entry.id };
        }),
      );
    },
    [],
  );

  const runQuery = useCallback(async () => {
    if (!activeTab) return;
    // Ưu tiên đoạn được bôi đen / statement tại cursor (kiểu SQL Developer).
    // Fallback về toàn bộ SQL của tab nếu editor chưa mount.
    const runnable = (editorRef.current?.getRunnableSql() ?? activeTab.sql).trim();
    if (!runnable) {
      toast.error(t('workspace.page.sqlEmpty'));
      return;
    }
    // M11-N1: warn SELECT without LIMIT
    const upperSql = runnable.toUpperCase().trim();
    if (upperSql.startsWith('SELECT') && !upperSql.includes('LIMIT')) {
      toast.warning(t('workspace.page.noLimitWarning'));
    }
    // Label = số thứ tự lần chạy trong tab này.
    const runIndex = activeTab.results.length + 1;
    const baseEntry = {
      id: safeRandomId(),
      sql: runnable,
      ranAt: Date.now(),
      label: `Run ${runIndex}`,
    };
    try {
      const res = await exec.mutateAsync({ sql: runnable, database: 'datalake' });
      pushResult(activeTab.id, { ...baseEntry, result: res, error: null });
    } catch (e: unknown) {
      const err = e as {
        code?: string;
        name?: string;
        response?: { data?: { error?: { message?: string } } };
        message?: string;
      };
      // Bỏ qua khi user chủ động Dừng (AbortController) — không phải lỗi.
      if (err.code === 'ERR_CANCELED' || err.name === 'CanceledError') {
        toast.info(t('workspace.page.queryCancelled'));
        return;
      }
      const msg = extractApiError(e, t('workspace.page.unknownError'));
      pushResult(activeTab.id, { ...baseEntry, result: null, error: msg });
      toast.error(t('workspace.page.queryFailed'), { description: msg });
    }
  }, [activeTab, exec, pushResult, t]);

  // A1 — chuyển giữa các result entry trong tab hiện tại
  const selectResult = useCallback(
    (id: string) => {
      if (!activeTab) return;
      patchTab(activeTab.id, { activeResultId: id });
    },
    [activeTab, patchTab],
  );

  const closeResult = useCallback(
    (id: string) => {
      if (!activeTab) return;
      const next = activeTab.results.filter((r) => r.id !== id);
      patchTab(activeTab.id, {
        results: next,
        activeResultId:
          activeTab.activeResultId === id
            ? next.length > 0
              ? next[next.length - 1].id
              : null
            : activeTab.activeResultId,
      });
    },
    [activeTab, patchTab],
  );

  const downloadAsSqlFile = useCallback(() => {
    if (!activeTab) return;
    const sql = activeTab.sql;
    if (!sql.trim()) {
      toast.error(t('workspace.page.sqlEmpty'));
      return;
    }
    const safeName = activeTab.name.replace(/[^a-zA-Z0-9_-]+/g, '_').toLowerCase() || 'query';
    const ts = new Date().toISOString().replace(/[:.]/g, '-').slice(0, 19);
    const filename = `${safeName}_${ts}.sql`;
    const blob = new Blob([sql], { type: 'text/sql;charset=utf-8' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = filename;
    document.body.appendChild(a);
    a.click();
    a.remove();
    URL.revokeObjectURL(url);
    toast.success(t('workspace.page.downloaded', { filename }));
  }, [activeTab, t]);

  const formatSql = () => {
    if (!activeTab) return;
    patchTab(activeTab.id, { sql: formatSqlBasic(activeTab.sql) });
  };

  const exportResults = async (fmt: ExportFormat) => {
    if (!activeTab) return;
    // Export what is ON SCREEN: the statement behind the visible result, not
    // whatever the editor holds now (it may have been edited or hold several
    // statements). Fall back to the editor only when nothing ran yet.
    const sql = (activeResult?.sql ?? activeTab.sql).trim();
    if (!sql) {
      toast.error(t('workspace.page.sqlEmpty'));
      return;
    }
    try {
      const { blob, filename } = await exp.mutateAsync({ sql, format: fmt, database: 'datalake' });
      const url = URL.createObjectURL(blob);
      const a = document.createElement('a');
      a.href = url;
      a.download = filename;
      document.body.appendChild(a);
      a.click();
      a.remove();
      URL.revokeObjectURL(url);
      toast.success(t('workspace.page.downloaded', { filename }));
    } catch (e: unknown) {
      const err = e as { response?: { data?: unknown; status?: number }; message?: string };
      // Blob error → cần decode
      const data = err.response?.data;
      let msg = err.message ?? t('workspace.page.exportError');
      if (data instanceof Blob) {
        try {
          const text = await data.text();
          const j = JSON.parse(text);
          msg = j?.error?.message ?? msg;
        } catch {
          /* ignore */
        }
      }
      toast.error(t('workspace.page.exportFailed'), { description: msg });
    }
  };

  const insertToEditor = useCallback(
    (snippet: string) => {
      if (!activeTab) return;
      // ISS-36 — chèn tại vị trí con trỏ Monaco (giữ undo stack). Nếu editor
      // chưa mount (vd Business Mode đang ẩn editor) thì fallback append.
      const inserted = editorRef.current?.insertAtCursor(snippet) ?? false;
      if (inserted) return;
      const current = activeTab.sql.trimEnd();
      const sep = current.length === 0 || current.endsWith(';') ? '\n' : ';\n';
      patchTab(activeTab.id, { sql: `${current}${current ? sep : ''}${snippet}` });
    },
    [activeTab, patchTab],
  );

  const loadSql = useCallback(
    (sql: string) => {
      if (!activeTab) return;
      // Reset result list để tránh nhầm kết quả cũ với SQL mới load.
      patchTab(activeTab.id, { sql, results: [], activeResultId: null });
    },
    [activeTab, patchTab],
  );

  // S1 — mở saved query trong tab hiện tại (override SQL + sync tab name).
  // [M11-M1 audit round 3] Store originalSql snapshot for dirty tracking.
  const openFileInCurrent = useCallback(
    (sql: string, name: string, fileId?: string) => {
      if (!activeTab) return;
      patchTab(activeTab.id, {
        sql,
        name,
        fileId: fileId ?? null,
        originalSql: sql,
        results: [],
        activeResultId: null,
      });
    },
    [activeTab, patchTab],
  );

  // S1 — mở saved query trong tab mới (Shift+click hoặc menu).
  // [M11-M1 audit round 3] Store originalSql snapshot for dirty tracking.
  const openFileInNewTab = useCallback(
    (sql: string, name: string, fileId?: string) => {
      if (tabs.length >= MAX_TABS) {
        toast.warning(t('workspace.page.maxTabs', { max: MAX_TABS }));
        return;
      }
      tabCounter.current += 1;
      const tab: Tab = {
        id: safeRandomId(),
        name,
        sql,
        fileId: fileId ?? null,
        originalSql: sql,
        results: [],
        activeResultId: null,
      };
      setTabs((prev) => [...prev, tab]);
      setActiveId(tab.id);
    },
    [tabs.length, t],
  );

  // `/workspace?saved=<id>` (Ctrl+K "Truy vấn đã lưu") opened nothing — the
  // param was never read. Load it into a new tab once, then drop the param.
  useEffect(() => {
    const savedId = new URLSearchParams(location.search).get('saved');
    if (!savedId) return;
    let cancelled = false;
    void api
      .get<{ id: string; name: string; sql_text: string }>(`/query/saved/${savedId}`)
      .then(({ data }) => {
        if (!cancelled) openFileInNewTab(data.sql_text, data.name, data.id);
      })
      .catch((e: unknown) => toastApiError(e, t('workspace.page.savedOpenFailed', 'Không mở được truy vấn đã lưu')))
      .finally(() => {
        if (!cancelled) navigate('/workspace', { replace: true });
      });
    return () => {
      cancelled = true;
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps -- react to the URL only
  }, [location.search]);

  // S1 — "+ Thêm mới" trong MyWorkspace → tạo tab trống, chưa save.
  const addBlankFromWorkspace = useCallback(() => {
    addTab();
  }, []); // eslint-disable-line react-hooks/exhaustive-deps

  // S6 — Dismiss toàn bộ result panel của tab hiện tại.
  const closeAllResults = useCallback(() => {
    if (!activeTab) return;
    patchTab(activeTab.id, { results: [], activeResultId: null });
  }, [activeTab, patchTab]);

  const editorValue = useMemo(() => activeTab?.sql ?? '', [activeTab]);

  return (
    <TooltipProvider delayDuration={300}>
      {/* Edge-to-edge (AppLayout đã ẩn global Header cho /workspace) — chiếm
          toàn bộ chiều cao viewport bên phải Sidebar, sát với address bar
          như Snowsight. */}
      {/* h-full of <main>, not h-screen: on mobile the 48px top bar sits
          above <main>, so 100vh pushed the bottom 48px off screen. */}
      <div className="h-full">
        <PanelGroup direction="horizontal" className="h-full">
          {/* ─── Left column: My Workspace (top) + Schema Explorer (bottom) ─ */}
          <Panel defaultSize={20} minSize={15} maxSize={35}>
            <PanelGroup direction="vertical" className="h-full">
              <Panel defaultSize={45} minSize={20}>
                <MyWorkspacePanel
                  onOpen={openFileInCurrent}
                  onOpenNew={openFileInNewTab}
                  onAddNew={addBlankFromWorkspace}
                  activeFileId={activeTab?.fileId ?? null}
                />
              </Panel>
              <PanelResizeHandle className="h-px bg-border hover:bg-primary/50 transition-colors" />
              <Panel defaultSize={55} minSize={20}>
                <SchemaExplorer onInsertSql={insertToEditor} onSchemaLoad={setSchemaTree} />
              </Panel>
            </PanelGroup>
          </Panel>
          <PanelResizeHandle className="w-px bg-border hover:bg-primary/50 transition-colors" />

          {/* ─── Right column: Tabs row + Toolbar + Editor + Results + HistoryDock ─ */}
          <Panel defaultSize={80} minSize={50}>
            <div className="relative flex h-full flex-col">
              {/* S2 — Row 1: Tab bar TÁCH RIÊNG (Snowsight pattern) */}
              <div className="flex shrink-0 items-center gap-1 border-b bg-muted/30 px-2 py-1 overflow-x-auto">
                {tabs.map((t) => (
                  <TabPill
                    key={t.id}
                    tab={t}
                    active={t.id === activeId}
                    onActivate={() => setActiveId(t.id)}
                    onClose={() => (isTabDirty(t) ? setConfirmCloseTab(t.id) : closeTab(t.id))}
                    onRename={(name) => patchTab(t.id, { name })}
                  />
                ))}
                <Button
                  variant="ghost"
                  size="icon"
                  className="h-6 w-6 shrink-0"
                  onClick={addTab}
                  aria-label={t('workspace.page.newTab')}
                  disabled={tabs.length >= MAX_TABS}
                >
                  <Plus className="h-3.5 w-3.5" />
                </Button>
              </div>

              {/* S3 — Row 2: Breadcrumb + Toolbar. */}
              <div className="flex shrink-0 items-center gap-2 border-b bg-card px-2 py-1 overflow-x-auto">
                {/* Breadcrumb: My Workspace > <active tab name> */}
                <div className="flex items-center gap-1 shrink-0 text-xs text-muted-foreground pr-1">
                  <Activity className="h-3.5 w-3.5 text-primary" />
                  <span>My Workspace</span>
                  <ChevronRight className="h-3 w-3" />
                  <span className="text-foreground font-medium truncate max-w-[180px]">
                    {activeTab?.name ?? '—'}
                    <span className="text-muted-foreground">.sql</span>
                  </span>
                </div>
                <div className="h-5 w-px bg-border shrink-0" />

                {/* Run controls */}
                {exec.isPending ? (
                  <Tooltip>
                    <TooltipTrigger asChild>
                      <Button
                        size="sm"
                        variant="destructive"
                        className="h-7"
                        disabled={cancelling}
                        onClick={() => {
                          setCancelling(true);
                          exec.cancel();
                        }}
                      >
                        <Square className="mr-1 h-3 w-3 fill-current" />
                        {cancelling ? t('workspace.cancelling', 'Đang hủy...') : t('workspace.page.stop')}
                      </Button>
                    </TooltipTrigger>
                    <TooltipContent>{t('workspace.page.cancelRunning')}</TooltipContent>
                  </Tooltip>
                ) : (
                  <Tooltip>
                    <TooltipTrigger asChild>
                      <Button size="sm" className="h-7" onClick={() => void runQuery()}>
                        <Play className="mr-1 h-3.5 w-3.5" />
                        Run
                      </Button>
                    </TooltipTrigger>
                    <TooltipContent>
                      {t('workspace.page.runTooltip')}
                    </TooltipContent>
                  </Tooltip>
                )}
                {/* Segmented group — chung border, vạch phân cách bằng -ml-px */}
                <div className="flex items-center">
                  <Tooltip>
                    <TooltipTrigger asChild>
                      <Button
                        variant="outline"
                        size="sm"
                        className="h-7 rounded-r-none"
                        onClick={formatSql}
                      >
                        <Wand2 className="mr-1 h-3.5 w-3.5" /> Format
                      </Button>
                    </TooltipTrigger>
                    <TooltipContent>{t('workspace.page.formatTooltip')}</TooltipContent>
                  </Tooltip>
                  <Tooltip>
                    <TooltipTrigger asChild>
                      <Button
                        variant="outline"
                        size="sm"
                        className="h-7 rounded-none -ml-px"
                        onClick={() => setSaveOpen(true)}
                      >
                        <Save className="mr-1 h-3.5 w-3.5" /> Save
                      </Button>
                    </TooltipTrigger>
                    <TooltipContent>{t('workspace.page.saveTooltip')}</TooltipContent>
                  </Tooltip>
                  <Tooltip>
                    <TooltipTrigger asChild>
                      <Button
                        variant="outline"
                        size="sm"
                        className="h-7 rounded-l-none -ml-px"
                        onClick={downloadAsSqlFile}
                      >
                        <Download className="mr-1 h-3.5 w-3.5" /> .sql
                      </Button>
                    </TooltipTrigger>
                    <TooltipContent>{t('workspace.page.downloadTooltip')}</TooltipContent>
                  </Tooltip>
                </div>

                {/* Inline metrics */}
                {activeResult?.result && !exec.isPending && (
                  <div className="ml-2 flex items-center gap-2 text-xs text-muted-foreground min-w-0">
                    <span className="text-emerald-600">✓</span>
                    <span className="tabular-nums">
                      <strong className="text-foreground">
                        {activeResult.result.row_count.toLocaleString()}
                      </strong>{' '}
                      rows
                    </span>
                    <span>·</span>
                    <span className="tabular-nums">{activeResult.result.duration_ms}ms</span>
                  </div>
                )}
                {activeResult?.error && !exec.isPending && (
                  <div className="ml-2 flex items-center gap-1 text-xs text-destructive min-w-0">
                    <span>✕</span>
                    <span className="truncate max-w-[240px]" title={activeResult.error}>
                      {activeResult.error}
                    </span>
                  </div>
                )}

                {/* Right-aligned actions — icon-only ghost để giảm noise */}
                <div className="ml-auto flex items-center gap-0.5 shrink-0">
                  <Tooltip>
                    <TooltipTrigger asChild>
                      <Button
                        variant="ghost"
                        size="icon"
                        className="h-7 w-7"
                        onClick={() => setHistoryOpen(true)}
                        aria-label={t('workspace.page.historyAndSaved', 'Lịch sử & truy vấn đã lưu')}
                      >
                        <History className="h-3.5 w-3.5" />
                      </Button>
                    </TooltipTrigger>
                    <TooltipContent>{t('workspace.page.historyAndSaved', 'Lịch sử & truy vấn đã lưu')}</TooltipContent>
                  </Tooltip>
                  <Tooltip>
                    <TooltipTrigger asChild>
                      <Button
                        variant="ghost"
                        size="icon"
                        className="h-7 w-7"
                        onClick={() => setKbdOpen(true)}
                        aria-label={t('workspace.page.shortcuts')}
                      >
                        <Keyboard className="h-3.5 w-3.5" />
                      </Button>
                    </TooltipTrigger>
                    <TooltipContent>{t('workspace.page.shortcutsTooltip')}</TooltipContent>
                  </Tooltip>
                  <GuidanceLightbulb className="h-7 w-7" />
                </div>
              </div>

              {/* Editor + Results — chia chiều dọc, resize tự do. */}
              <PanelGroup direction="vertical" className="flex-1 min-h-0">
                <Panel defaultSize={65} minSize={10}>
                  <div className="h-full min-h-0">
                      <SqlEditor
                        ref={editorRef}
                        value={editorValue}
                        onChange={(v) => activeTab && patchTab(activeTab.id, { sql: v })}
                        onRun={() => void runQuery()}
                        onSave={() => setSaveOpen(true)}
                        schemaTree={schemaTree}
                        path={activeTab ? `workspace-tab-${activeTab.id}.sql` : undefined}
                      />
                  </div>
                </Panel>
                <PanelResizeHandle className="h-px bg-border hover:bg-primary/50 transition-colors" />
                <Panel defaultSize={35} minSize={10}>
                  <ResultsPanel
                    results={activeTab?.results ?? []}
                    activeResultId={activeTab?.activeResultId ?? null}
                    onSelectResult={selectResult}
                    onCloseResult={closeResult}
                    isPending={exec.isPending}
                    onExport={(fmt) => void exportResults(fmt)}
                    exporting={exp.isPending}
                    onCloseAllResults={closeAllResults}
                    onShowProfile={() => setProfileOpen(true)}
                  />
                </Panel>
              </PanelGroup>

              {/* S5 — Docked Query History panel (collapsible) */}
              <div
                className={cn(
                  'shrink-0 overflow-hidden transition-[height] duration-150',
                  historyDockOpen ? 'h-[220px]' : 'h-[28px]',
                )}
              >
                <QueryHistoryDock
                  open={historyDockOpen}
                  onToggle={() => setHistoryDockOpen((v) => !v)}
                  currentSql={activeTab?.sql ?? ''}
                  onLoadSql={loadSql}
                />
              </div>

            </div>
          </Panel>
        </PanelGroup>

        <ConfirmDialog
          open={confirmCloseTab !== null}
          onOpenChange={(o) => !o && setConfirmCloseTab(null)}
          tone="warning"
          title={t('workspace.page.closeTabConfirmTitle', 'Đóng tab chưa lưu?')}
          description={t('workspace.page.closeTabConfirmBody', 'SQL trong tab này chưa được lưu. Đóng tab sẽ mất nội dung đó.')}
          confirmLabel={t('workspace.page.closeTab', 'Đóng tab')}
          onConfirm={() => {
            if (confirmCloseTab) closeTab(confirmCloseTab);
            setConfirmCloseTab(null);
          }}
        />
        <SaveQueryDialog
          open={saveOpen}
          onOpenChange={setSaveOpen}
          sql={activeTab?.sql ?? ''}
          existing={activeTab?.fileId ? { id: activeTab.fileId, name: activeTab.name } : null}
          onSaved={(saved) => {
            // Link the tab to what was saved and clear the dirty mark
            // (an update never cleared it before).
            if (activeTab) patchTab(activeTab.id, { fileId: saved.id, name: saved.name, originalSql: saved.sql });
          }}
        />
        <HistorySavedDialog
          open={historyOpen}
          onOpenChange={setHistoryOpen}
          onLoadSql={loadSql}
        />
        <ProfileDialog
          open={profileOpen}
          onOpenChange={setProfileOpen}
          sql={(editorRef.current?.getRunnableSql() ?? activeTab?.sql ?? '').trim()}
        />
        <KeyboardHelp open={kbdOpen} onOpenChange={setKbdOpen} />

        {/* Unsaved-changes guard for sidebar / in-app navigation. The
            beforeunload prompt covers tab close / reload; this dialog covers
            React-Router transitions which native browser prompts can't see. */}
        <ConfirmDialog
          open={navBlocker.state === 'blocked'}
          onOpenChange={(o) => {
            if (o) return;
            // [2026-05-21] Skip reset nếu user vừa bấm Leave — proceed()
            // đã được gọi, nhưng React chưa flush nên state vẫn 'blocked'.
            if (confirmedLeaveRef.current) {
              confirmedLeaveRef.current = false;
              return;
            }
            if (navBlocker.state === 'blocked') navBlocker.reset?.();
          }}
          tone="warning"
          title={t('common.unsavedChanges', 'Rời trang khi chưa lưu?')}
          description={t(
            'settings.system.switchTabDesc',
            { label: activeTab?.name ?? 'Query' },
          )}
          confirmLabel={t('settings.system.leave', 'Rời đi')}
          cancelLabel={t('settings.system.stay', 'Ở lại')}
          onConfirm={() => {
            confirmedLeaveRef.current = true;
            navBlocker.proceed?.();
          }}
        />
      </div>
    </TooltipProvider>
  );
}
