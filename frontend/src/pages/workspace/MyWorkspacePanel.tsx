// S1 — "My Workspace" panel (Snowsight pattern).
//
// Hiển thị saved queries dưới dạng file `.sql` (giống VS Code file explorer).
// Bảng `saved_queries` đã có cột `folder` nên chỉ cần group client-side.
//
// Tương tác:
//   - Click file → load SQL vào tab hiện tại
//   - Shift+click → open trong tab mới
//   - Double-click → rename inline (chỉ nếu owner)
//   - "+ Add new" → tạo tab trống, file thật sẽ được lưu khi user nhấn Save
//   - Kebab menu: Rename, Delete (chỉ nếu owner)
import { useMemo, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { toast } from 'sonner';
import { toastApiError } from '@/lib/apiError';
import {
  ChevronDown,
  ChevronRight,
  FileCode2,
  Folder,
  FolderOpen,
  Loader2,
  MoreVertical,
  Plus,
  Search,
  Trash2,
} from 'lucide-react';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { ScrollArea } from '@/components/ui/scroll-area';
import { Skeleton } from '@/components/ui/skeleton';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from '@/components/ui/alert-dialog';
import { Badge } from '@/components/ui/badge';
import { cn } from '@/lib/utils';
import { useAuthStore } from '@/stores/authStore';
import {
  useDeleteSavedQuery,
  useSavedQueries,
  useUpdateSavedQuery,
} from '@/hooks/useQuery';
import type { SavedQuery } from '@/types/query';

interface Props {
  /** Open file in current tab. [M11-M1 audit round 3] Added fileId param. */
  onOpen: (sql: string, name: string, fileId?: string) => void;
  /** Open file in NEW tab (Shift+click). [M11-M1 audit round 3] Added fileId param. */
  onOpenNew: (sql: string, name: string, fileId?: string) => void;
  /** "+ Add new" — create blank tab. */
  onAddNew: () => void;
  /** ID of currently active saved query (highlighted). Optional. */
  activeFileId?: string | null;
}

const DEFAULT_FOLDER = 'My Saved';

export default function MyWorkspacePanel({
  onOpen,
  onOpenNew,
  onAddNew,
  activeFileId,
}: Props) {
  const { t } = useTranslation();
  const myId = useAuthStore((s) => s.user?.id);
  const saved = useSavedQueries(1, 200);
  const updateMut = useUpdateSavedQuery();
  const deleteMut = useDeleteSavedQuery();

  const [filter, setFilter] = useState('');
  const [expandedFolders, setExpandedFolders] = useState<Set<string>>(new Set([DEFAULT_FOLDER]));
  const [renamingId, setRenamingId] = useState<string | null>(null);
  const [renameDraft, setRenameDraft] = useState('');
  const [pendingDelete, setPendingDelete] = useState<SavedQuery | null>(null);

  // Group queries by folder.
  const grouped = useMemo(() => {
    const items = saved.data?.items ?? [];
    const q = filter.trim().toLowerCase();
    const filtered = q
      ? items.filter(
          (it) =>
            it.name.toLowerCase().includes(q) ||
            it.sql_text.toLowerCase().includes(q),
        )
      : items;
    const map = new Map<string, SavedQuery[]>();
    for (const item of filtered) {
      const f = item.folder?.trim() || DEFAULT_FOLDER;
      if (!map.has(f)) map.set(f, []);
      map.get(f)!.push(item);
    }
    // Sort folders alphabetically, items by updated_at desc.
    const folders = Array.from(map.entries())
      .map(([name, list]) => ({
        name,
        items: list.sort(
          (a, b) => new Date(b.updated_at).getTime() - new Date(a.updated_at).getTime(),
        ),
      }))
      .sort((a, b) => a.name.localeCompare(b.name));
    return folders;
  }, [saved.data, filter]);

  // Auto-expand folders when filtering.
  const effectiveExpanded = useMemo(() => {
    if (filter.trim()) {
      return new Set(grouped.map((g) => g.name));
    }
    return expandedFolders;
  }, [filter, grouped, expandedFolders]);

  const toggleFolder = (name: string) => {
    setExpandedFolders((prev) => {
      const n = new Set(prev);
      if (n.has(name)) n.delete(name);
      else n.add(name);
      return n;
    });
  };

  const startRename = (item: SavedQuery) => {
    setRenamingId(item.id);
    setRenameDraft(item.name);
  };

  const commitRename = async (item: SavedQuery) => {
    const next = renameDraft.trim();
    setRenamingId(null);
    if (!next || next === item.name) return;
    try {
      await updateMut.mutateAsync({ id: item.id, payload: { name: next } });
      toast.success(t('workspace.myWorkspace.renamed'));
    } catch (e: unknown) {
      toastApiError(e, t('workspace.myWorkspace.renameFailed'));
    }
  };

  const doDelete = async () => {
    if (!pendingDelete) return;
    try {
      await deleteMut.mutateAsync(pendingDelete.id);
      toast.success(t('workspace.myWorkspace.fileDeleted'));
    } catch (e: unknown) {
      toastApiError(e, t('workspace.myWorkspace.deleteFailed'));
    } finally {
      setPendingDelete(null);
    }
  };

  return (
    <div className="flex h-full flex-col border-r bg-card">
      {/* Header */}
      <div className="flex shrink-0 items-center justify-between border-b px-3 py-2">
        <div className="flex items-center gap-1.5 text-sm font-medium">
          <FolderOpen className="h-4 w-4" />
          <span>My Workspace</span>
        </div>
        {saved.data && (
          <Badge variant="outline" className="text-[10px]">
            {saved.data.total}
          </Badge>
        )}
      </div>

      {/* Search */}
      <div className="shrink-0 border-b p-2">
        <div className="relative">
          <Search className="absolute left-2 top-1/2 -translate-y-1/2 h-3 w-3 text-muted-foreground pointer-events-none" />
          <Input
            value={filter}
            onChange={(e) => setFilter(e.target.value)}
            placeholder={t('workspace.myWorkspace.searchPlaceholder')}
            className="h-7 pl-7 text-xs"
          />
        </div>
      </div>

      {/* + Add new */}
      <div className="shrink-0 px-2 py-2">
        <Button
          variant="outline"
          size="sm"
          className="w-full h-7 text-xs justify-start"
          onClick={onAddNew}
        >
          <Plus className="mr-1 h-3.5 w-3.5" /> {t('workspace.myWorkspace.addNew')}
        </Button>
      </div>

      {/* File list */}
      <ScrollArea className="flex-1">
        {saved.isPending ? (
          <div className="space-y-2 p-3">
            <Skeleton className="h-4 w-32" />
            <Skeleton className="h-4 w-28" />
            <Skeleton className="h-4 w-24" />
          </div>
        ) : grouped.length === 0 ? (
          <div className="p-3 text-xs text-muted-foreground">
            {filter ? t('workspace.myWorkspace.noMatch', { filter }) : t('workspace.myWorkspace.noFiles')}
          </div>
        ) : (
          <ul className="px-1 py-1 text-sm">
            {grouped.map((folder) => {
              const open = effectiveExpanded.has(folder.name);
              return (
                <li key={folder.name}>
                  <button
                    type="button"
                    onClick={() => toggleFolder(folder.name)}
                    className="flex w-full items-center gap-1 rounded px-2 py-1 text-left hover:bg-accent"
                  >
                    {open ? (
                      <ChevronDown className="h-3 w-3" />
                    ) : (
                      <ChevronRight className="h-3 w-3" />
                    )}
                    <Folder className="h-3.5 w-3.5 text-muted-foreground" />
                    <span className="text-xs font-medium">{folder.name}</span>
                    <span className="ml-auto text-[10px] text-muted-foreground">
                      {folder.items.length}
                    </span>
                  </button>
                  {open && (
                    <ul className="ml-4">
                      {folder.items.map((item) => {
                        const mine = item.user_id === myId;
                        const renaming = renamingId === item.id;
                        const active = activeFileId === item.id;
                        return (
                          <li key={item.id} className="group">
                            <div
                              className={cn(
                                'flex items-center gap-1 rounded px-2 py-1 hover:bg-accent cursor-pointer',
                                active && 'bg-accent',
                              )}
                              onClick={(e) => {
                                if (renaming) return;
                                // [M11-M1 audit round 3] Pass item.id as fileId for dirty tracking
                                if (e.shiftKey) {
                                  onOpenNew(item.sql_text, item.name, item.id);
                                } else {
                                  onOpen(item.sql_text, item.name, item.id);
                                }
                              }}
                              onDoubleClick={() => mine && startRename(item)}
                              title={
                                mine
                                  ? t('workspace.myWorkspace.fileHintOwner')
                                  : t('workspace.myWorkspace.fileHint')
                              }
                            >
                              <FileCode2 className="h-3.5 w-3.5 text-sky-600 dark:text-sky-400 shrink-0" />
                              {renaming ? (
                                <input
                                  autoFocus
                                  value={renameDraft}
                                  onChange={(e) => setRenameDraft(e.target.value)}
                                  onClick={(e) => e.stopPropagation()}
                                  onBlur={() => void commitRename(item)}
                                  onKeyDown={(e) => {
                                    if (e.key === 'Enter') void commitRename(item);
                                    else if (e.key === 'Escape') setRenamingId(null);
                                  }}
                                  className="flex-1 bg-background border rounded px-1 text-xs h-5"
                                />
                              ) : (
                                <span className="flex-1 truncate text-xs">
                                  {item.name}
                                  <span className="text-muted-foreground">.sql</span>
                                </span>
                              )}
                              {!renaming && item.visibility === 'shared' && (
                                <Badge variant="outline" className="text-[9px] h-4 px-1">
                                  shared
                                </Badge>
                              )}
                              {!renaming && mine && (
                                <DropdownMenu>
                                  <DropdownMenuTrigger asChild>
                                    <button
                                      type="button"
                                      onClick={(e) => e.stopPropagation()}
                                      className="p-0.5 rounded hover:bg-background"
                                      aria-label={t('workspace.myWorkspace.options')}
                                    >
                                      <MoreVertical className="h-3 w-3" />
                                    </button>
                                  </DropdownMenuTrigger>
                                  <DropdownMenuContent
                                    align="end"
                                    onClick={(e) => e.stopPropagation()}
                                  >
                                    <DropdownMenuItem onClick={() => onOpen(item.sql_text, item.name, item.id)}>
                                      {t('workspace.myWorkspace.openCurrentTab')}
                                    </DropdownMenuItem>
                                    <DropdownMenuItem
                                      onClick={() => onOpenNew(item.sql_text, item.name, item.id)}
                                    >
                                      {t('workspace.myWorkspace.openNewTab')}
                                    </DropdownMenuItem>
                                    <DropdownMenuSeparator />
                                    <DropdownMenuItem onClick={() => startRename(item)}>
                                      {t('workspace.myWorkspace.rename')}
                                    </DropdownMenuItem>
                                    <DropdownMenuItem
                                      onClick={() => setPendingDelete(item)}
                                      className="text-destructive"
                                    >
                                      <Trash2 className="mr-2 h-3.5 w-3.5" /> {t('workspace.myWorkspace.deleteFile')}
                                    </DropdownMenuItem>
                                  </DropdownMenuContent>
                                </DropdownMenu>
                              )}
                            </div>
                          </li>
                        );
                      })}
                    </ul>
                  )}
                </li>
              );
            })}
          </ul>
        )}
        {(updateMut.isPending || deleteMut.isPending) && (
          <div className="flex items-center gap-2 p-2 text-xs text-muted-foreground">
            <Loader2 className="h-3 w-3 animate-spin" /> {t('workspace.myWorkspace.processing')}
          </div>
        )}
      </ScrollArea>

      <AlertDialog
        open={pendingDelete !== null}
        onOpenChange={(o) => !o && setPendingDelete(null)}
      >
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>{t('workspace.myWorkspace.deleteTitle')}</AlertDialogTitle>
            <AlertDialogDescription>
              <strong>"{pendingDelete?.name}.sql"</strong> — {t('workspace.myWorkspace.deleteConfirm')}
            </AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel>{t('workspace.myWorkspace.cancel')}</AlertDialogCancel>
            <AlertDialogAction
              onClick={(e) => {
                e.preventDefault();
                void doDelete();
              }}
              disabled={deleteMut.isPending}
              className="bg-destructive text-destructive-foreground hover:bg-destructive/90"
            >
              {deleteMut.isPending && <Loader2 className="mr-2 h-4 w-4 animate-spin" />}
              {t('workspace.myWorkspace.delete')}
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
    </div>
  );
}
