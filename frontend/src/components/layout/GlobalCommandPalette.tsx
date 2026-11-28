import { useEffect, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useNavigate } from 'react-router-dom';
import {
  BookOpen,
  Clock,
  Code2,
  Database,
  FileCode2,
  Loader2,
  Plug,
  Plus,
  Settings,
  Terminal,
  Workflow,
} from 'lucide-react';
import {
  CommandDialog,
  CommandEmpty,
  CommandGroup,
  CommandInput,
  CommandItem,
  CommandList,
  CommandSeparator,
  CommandShortcut,
} from '@/components/ui/command';
import { useGlobalSearch } from '@/hooks/useGlobalSearch';
import { useAuthStore } from '@/stores/authStore';
import { hasRole } from '@/lib/roles';

interface Props {
  open: boolean;
  onOpenChange: (open: boolean) => void;
}

// 2026-05-18 Search Audit: cut `column` and `user` — both routed to nowhere
// (no dedicated table-detail or user-profile page yet). Re-add when those
// pages land. Recent items written before this change with kind=column/user
// still load via the catch-all fallback in KIND_ICON.
type RecentItemKind =
  | 'asset'
  | 'pipeline'
  | 'connection'
  | 'transform'
  | 'saved_query'
  | 'glossary'
  | 'action';
interface RecentItem {
  kind: RecentItemKind;
  label: string;
  hint?: string;
  path: string;
  ts: number;
}

const RECENT_STORAGE_KEY = 'cmdk:recent';
const RECENT_MAX = 6;

function loadRecents(): RecentItem[] {
  try {
    const raw = localStorage.getItem(RECENT_STORAGE_KEY);
    if (!raw) return [];
    const parsed = JSON.parse(raw);
    return Array.isArray(parsed) ? parsed.slice(0, RECENT_MAX) : [];
  } catch {
    return [];
  }
}

function pushRecent(item: Omit<RecentItem, 'ts'>) {
  try {
    const list = loadRecents().filter((r) => r.path !== item.path);
    list.unshift({ ...item, ts: Date.now() });
    localStorage.setItem(RECENT_STORAGE_KEY, JSON.stringify(list.slice(0, RECENT_MAX)));
  } catch {
    // ignore quota / privacy mode
  }
}

const KIND_ICON: Record<RecentItemKind, typeof Database> = {
  asset: Database,
  pipeline: Workflow,
  connection: Plug,
  transform: Code2,
  saved_query: FileCode2,
  glossary: BookOpen,
  action: Terminal,
};


export function GlobalCommandPalette({ open, onOpenChange }: Props) {
  const { t: tr } = useTranslation();
  const navigate = useNavigate();
  // 2026-05-25 — Column Bulk moved to full page; Semantic Search removed
  // from UI. Wave drawer store no longer drives palette actions here.
  const [query, setQuery] = useState('');
  const [recents, setRecents] = useState<RecentItem[]>(() => loadRecents());
  const trimmed = query.trim();
  const { data, isLoading } = useGlobalSearch(trimmed);

  // Refresh recents from storage each time palette opens
  useEffect(() => {
    if (open) setRecents(loadRecents());
    else setQuery('');
  }, [open]);

  // Offer only what the role can open (routes.tsx gates): a viewer used to
  // see "Tạo pipeline" and land on the Forbidden page / home.
  const user = useAuthStore((s) => s.user);
  const canBuild = hasRole(user, 'admin', 'de');
  const go = (path: string, recent?: Omit<RecentItem, 'ts' | 'path'>) => {
    if (recent) pushRecent({ ...recent, path });
    onOpenChange(false);
    navigate(path);
  };

  return (
    // shouldFilter={false}: results are ranked server-side by /search/global.
    // Letting cmdk re-filter by item `value` (the FQN) hid valid backend hits
    // matched on description/displayName (the "can't find table by
    // description" bug). [2026-05-29]
    <CommandDialog open={open} onOpenChange={onOpenChange} shouldFilter={false}>
      <CommandInput
        placeholder={tr('layout.commandPalette.inputPlaceholder')}
        value={query}
        onValueChange={setQuery}
      />
      <CommandList>
        {trimmed.length === 0 ? (
          <>
            {recents.length > 0 && (
              <>
                <CommandGroup heading={tr('layout.commandPalette.recentHeading')}>
                  {recents.map((r) => {
                    const Icon = KIND_ICON[r.kind] ?? Clock;
                    return (
                      <CommandItem
                        key={`recent-${r.path}`}
                        value={`recent-${r.path}`}
                        onSelect={() => go(r.path)}
                      >
                        <Icon />
                        <div className="flex flex-col">
                          <span>{r.label}</span>
                          {r.hint && (
                            <span className="text-xs text-muted-foreground">{r.hint}</span>
                          )}
                        </div>
                      </CommandItem>
                    );
                  })}
                </CommandGroup>
                <CommandSeparator />
              </>
            )}
            <CommandGroup heading={tr('layout.commandPalette.quickActionsHeading')}>
              {canBuild && (
                <CommandItem onSelect={() => go('/pipelines')}>
                  <Workflow />
                  <span>{tr('layout.commandPalette.goPipelines')}</span>
                </CommandItem>
              )}
              {canBuild && (
                <CommandItem onSelect={() => go('/connections')}>
                  <Plug />
                  <span>{tr('layout.commandPalette.goConnections')}</span>
                </CommandItem>
              )}
              <CommandItem onSelect={() => go('/workspace')}>
                <Terminal />
                <span>{tr('layout.commandPalette.sqlWorkspace')}</span>
              </CommandItem>
              <CommandItem onSelect={() => go('/settings')}>
                <Settings />
                <span>{tr('layout.commandPalette.settings')}</span>
              </CommandItem>
            </CommandGroup>
            {canBuild && <CommandSeparator />}
            {canBuild && (
              <CommandGroup heading={tr('layout.commandPalette.createHeading')}>
                <CommandItem onSelect={() => go('/pipelines?new=1')}>
                  <Plus />
                  <span>{tr('layout.commandPalette.createPipeline')}</span>
                </CommandItem>
                <CommandItem onSelect={() => go('/connections?new=1')}>
                  <Plus />
                  <span>{tr('layout.commandPalette.createConnection')}</span>
                </CommandItem>
              </CommandGroup>
            )}
          </>
        ) : (
          <>
            {/* Loading: visible spinner row, not CommandEmpty (which suppresses other groups). */}
            {isLoading && !data && (
              <CommandGroup heading={tr('layout.commandPalette.loadingHeading')}>
                <CommandItem disabled>
                  <Loader2 className="animate-spin" />
                  <span className="text-muted-foreground">{tr('layout.commandPalette.searching', { query: trimmed })}</span>
                </CommandItem>
              </CommandGroup>
            )}
            {/* [2026-05-31] Backend có ngưỡng 2 ký tự — gõ 1 ký tự trả rỗng.
                Hiện "gõ tiếp" thay vì "Không tìm thấy" (gây hiểu nhầm là không
                có kết quả). */}
            {trimmed.length < 2 ? (
              <CommandEmpty>
                {tr('layout.commandPalette.keepTyping')}
              </CommandEmpty>
            ) : (
              !isLoading &&
              !data?.assets.length &&
              !data?.pipelines.length &&
              !data?.connections.length &&
              !data?.saved_queries?.length && (
                <CommandEmpty>{tr('layout.commandPalette.noResults', { query: trimmed })}</CommandEmpty>
              )
            )}

            {canBuild && data?.pipelines && data.pipelines.length > 0 && (
              <CommandGroup heading={tr('layout.commandPalette.group.pipelines', 'Pipeline')}>
                {data.pipelines.map((p) => (
                  <CommandItem
                    key={p.id}
                    value={`pipeline-${p.id}`}
                    onSelect={() =>
                      go(`/pipelines/${p.id}`, {
                        kind: 'pipeline',
                        label: p.name,
                        hint: p.sink_table ? `→ ${p.sink_table}` : undefined,
                      })
                    }
                  >
                    <Workflow />
                    <div className="flex flex-col">
                      <span>{p.name}</span>
                      {/* A table hit says which table matched — that is
                          the question ("which pipeline loads X?"). */}
                      {p.matched_tables && p.matched_tables.length > 0 ? (
                        <span className="text-xs text-primary">
                          {tr('layout.commandPalette.matchedTable', 'Khớp bảng: {{tables}}', {
                            tables:
                              p.matched_tables.slice(0, 2).join(', ') +
                              (p.matched_tables.length > 2 ? ` +${p.matched_tables.length - 2}` : ''),
                          })}
                        </span>
                      ) : (
                        p.sink_table && (
                          <span className="text-xs text-muted-foreground">→ {p.sink_table}</span>
                        )
                      )}
                    </div>
                    {p.status && <CommandShortcut>{p.status}</CommandShortcut>}
                  </CommandItem>
                ))}
              </CommandGroup>
            )}

            {canBuild && data?.connections && data.connections.length > 0 && (
              <CommandGroup heading={tr('layout.commandPalette.group.connections', 'Kết nối')}>
                {data.connections.map((c) => (
                  <CommandItem
                    key={c.id}
                    value={`connection-${c.id}`}
                    onSelect={() =>
                      go('/connections', {
                        kind: 'connection',
                        label: c.name,
                        hint: c.db_type,
                      })
                    }
                  >
                    <Plug />
                    <div className="flex flex-col">
                      <span>{c.name}</span>
                      <span className="text-xs text-muted-foreground">{c.db_type}</span>
                    </div>
                  </CommandItem>
                ))}
              </CommandGroup>
            )}

            {data?.saved_queries && data.saved_queries.length > 0 && (
              <CommandGroup heading={tr('layout.commandPalette.group.savedQueries', 'Truy vấn đã lưu')}>
                {data.saved_queries.map((s) => (
                  <CommandItem
                    key={s.id}
                    value={`saved-${s.id}`}
                    onSelect={() =>
                      go(`/workspace?saved=${s.id}`, {
                        kind: 'saved_query',
                        label: s.name,
                        hint: s.description ?? undefined,
                      })
                    }
                  >
                    <FileCode2 />
                    <div className="flex flex-col">
                      <span>{s.name}</span>
                      {s.description && (
                        <span className="text-xs text-muted-foreground">{s.description}</span>
                      )}
                    </div>
                  </CommandItem>
                ))}
              </CommandGroup>
            )}

            {/* 2026-05-18 Search Audit: Columns + Users groups removed —
                both routed nowhere. Re-add when dedicated table-detail and
                user-profile pages exist. BE still serves the data (other
                callers may consume), FE just doesn't render here. */}
          </>
        )}

      </CommandList>
      {/* [2026-05-31] Footer gợi ý phím tắt (Linear/Raycast) — điều hướng đã
          chạy native nhưng cần hiện cho user biết. */}
      <div className="flex items-center gap-4 border-t px-3 py-2 text-[11px] text-muted-foreground">
        <span className="flex items-center gap-1">
          <kbd className="rounded border bg-muted px-1">↑</kbd>
          <kbd className="rounded border bg-muted px-1">↓</kbd>
          {tr('layout.commandPalette.hintNavigate')}
        </span>
        <span className="flex items-center gap-1">
          <kbd className="rounded border bg-muted px-1">↵</kbd>
          {tr('layout.commandPalette.hintSelect')}
        </span>
        <span className="flex items-center gap-1">
          <kbd className="rounded border bg-muted px-1">esc</kbd>
          {tr('layout.commandPalette.hintClose')}
        </span>
      </div>
    </CommandDialog>
  );
}
