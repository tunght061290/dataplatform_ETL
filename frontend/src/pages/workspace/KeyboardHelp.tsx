// B3 — Keyboard shortcuts cheatsheet overlay.
// Snowsight pattern: power-user dialog liệt kê tất cả phím tắt. Mở bằng
// nút trên toolbar HOẶC nhấn `?` ở chế độ không-focus-input.
import { useEffect } from 'react';
import { useTranslation } from 'react-i18next';
import type { TFunction } from 'i18next';
import { Keyboard } from 'lucide-react';
import {
  Dialog,
  DialogContent,
  DialogHeader,
  DialogTitle,
  DialogDescription,
} from '@/components/ui/dialog';
import { modalOpen } from '@/lib/rowLink';

interface Props {
  open: boolean;
  onOpenChange: (o: boolean) => void;
}

interface Shortcut {
  keys: string[];
  desc: string;
}

interface Group {
  title: string;
  items: Shortcut[];
}

function buildGroups(t: TFunction): Group[] {
  return [
    {
      title: t('workspace.kbd.groupEditor'),
      items: [
        { keys: ['Ctrl', 'Enter'], desc: t('workspace.kbd.runSelection') },
        { keys: ['Ctrl', 'S'], desc: t('workspace.kbd.saveQuery') },
        { keys: ['Ctrl', '/'], desc: t('workspace.kbd.toggleComment') },
        { keys: ['Ctrl', 'F'], desc: t('workspace.kbd.findInEditor') },
        { keys: ['Ctrl', 'H'], desc: t('workspace.kbd.findReplace') },
        { keys: ['Alt', '↑/↓'], desc: t('workspace.kbd.moveLine') },
        { keys: ['Shift', 'Alt', '↑/↓'], desc: t('workspace.kbd.copyLine') },
        { keys: ['Ctrl', 'D'], desc: t('workspace.kbd.multiCursor') },
      ],
    },
    {
      title: t('workspace.kbd.groupWorkspace'),
      items: [
        { keys: ['Ctrl', 'K'], desc: t('workspace.kbd.commandPalette') },
        { keys: ['?'], desc: t('workspace.kbd.openCheatsheet') },
        { keys: ['Esc'], desc: t('workspace.kbd.closeDialog') },
      ],
    },
    {
      title: t('workspace.kbd.groupResults'),
      items: [
        { keys: ['Click', t('workspace.kbd.colKey')], desc: t('workspace.kbd.sortColumn') },
        { keys: [t('workspace.kbd.filterKey')], desc: t('workspace.kbd.filterSubstring') },
      ],
    },
    {
      title: t('workspace.kbd.groupTab'),
      items: [
        { keys: ['Double-click', t('workspace.kbd.tabNameKey')], desc: t('workspace.kbd.renameTab') },
        { keys: ['×', t('workspace.kbd.onTabKey')], desc: t('workspace.kbd.closeTab') },
      ],
    },
  ];
}

function Kbd({ children }: { children: React.ReactNode }) {
  return (
    <kbd className="inline-flex h-5 min-w-[20px] items-center justify-center rounded border bg-muted px-1.5 text-[10px] font-mono font-medium text-foreground/80 shadow-sm">
      {children}
    </kbd>
  );
}

export default function KeyboardHelp({ open, onOpenChange }: Props) {
  const { t } = useTranslation();
  const GROUPS = buildGroups(t);
  // Hot-key `?` toàn cục — chỉ kích hoạt nếu không đang focus input/textarea/
  // monaco editor (textarea ẩn).
  useEffect(() => {
    const handler = (e: KeyboardEvent) => {
      if (e.key !== '?' || e.metaKey || e.ctrlKey || e.altKey) return;
      if (modalOpen()) return;
      const target = e.target as HTMLElement | null;
      if (!target) return;
      const tag = target.tagName;
      if (tag === 'INPUT' || tag === 'TEXTAREA' || target.isContentEditable) return;
      e.preventDefault();
      onOpenChange(true);
    };
    window.addEventListener('keydown', handler);
    return () => window.removeEventListener('keydown', handler);
  }, [onOpenChange]);

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-w-2xl">
        <DialogHeader>
          <DialogTitle className="flex items-center gap-2">
            <Keyboard className="h-5 w-5" /> {t('workspace.kbd.title')}
          </DialogTitle>
          <DialogDescription>
            {t('workspace.kbd.descPrefix')} <Kbd>?</Kbd> {t('workspace.kbd.descSuffix')}
          </DialogDescription>
        </DialogHeader>
        <div className="grid gap-6 sm:grid-cols-2 mt-2 max-h-[60vh] overflow-y-auto">
          {GROUPS.map((g) => (
            <div key={g.title}>
              <h4 className="mb-2 text-xs font-semibold uppercase tracking-wide text-muted-foreground">
                {g.title}
              </h4>
              <ul className="flex flex-col gap-2 text-sm">
                {g.items.map((it, i) => (
                  <li key={i} className="flex items-start gap-3">
                    <div className="flex shrink-0 items-center gap-1">
                      {it.keys.map((k, ki) => (
                        <span key={ki} className="flex items-center gap-1">
                          {ki > 0 && <span className="text-muted-foreground">+</span>}
                          <Kbd>{k}</Kbd>
                        </span>
                      ))}
                    </div>
                    <span className="text-muted-foreground">{it.desc}</span>
                  </li>
                ))}
              </ul>
            </div>
          ))}
        </div>
      </DialogContent>
    </Dialog>
  );
}
