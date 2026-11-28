// [Module 12 P0-4 2026-05-19] Single global keyboard shortcut handler — replaces
// duplicate Cmd/Ctrl+K listeners trong Header.tsx + Sidebar.tsx. Wire trong
// AppLayout (mount-once parent) thay vì leaf component để tránh fragile binding.
//
// Hiện chỉ handle Cmd+K (Command Palette). `/` shortcut cho page-search vẫn
// nằm trong Header — nó target [data-page-search] DOM nên không generic được.
import { useEffect } from 'react';
import { useLocation } from 'react-router-dom';
import { useCommandPaletteStore } from '@/stores/commandPaletteStore';

export function useGlobalKeyboardShortcuts() {
  const { pathname } = useLocation();
  const toggle = useCommandPaletteStore((s) => s.toggle);
  const isOpen = useCommandPaletteStore((s) => s.open);

  // Preserve existing UX: workspace route does NOT skip Cmd+K (Sidebar pattern
  // — Sidebar luôn mount nên listener trước đây cover mọi route, kể cả
  // /workspace). Header trước đây có guard `!showQuickActions return` chỉ vì
  // workspace ẩn Header → tránh double-bind. Bây giờ state đã single-source
  // nên không cần guard nữa.
  useEffect(() => {
    const handler = (e: KeyboardEvent) => {
      // toLowerCase: with CapsLock on, e.key is 'K' and the shortcut died.
      if (e.key.toLowerCase() !== 'k' || !(e.metaKey || e.ctrlKey)) return;
      // A second Ctrl+K closes the palette — its own search box has focus,
      // which the "typing in an input" guard below used to block.
      if (isOpen) {
        e.preventDefault();
        toggle();
        return;
      }
      // Don't open over another dialog (its fields, focus trap and Esc).
      if (document.querySelector('[role="dialog"][data-state="open"], [role="alertdialog"][data-state="open"]')) return;
      const target = e.target as HTMLElement | null;
      const tag = target?.tagName;
      // Tránh hijack khi user đang gõ trong input — INPUT / TEXTAREA / SELECT /
      // contentEditable. Pattern đã có trong Header.tsx (page-search `/`).
      if (
        tag === 'INPUT' ||
        tag === 'TEXTAREA' ||
        tag === 'SELECT' ||
        target?.isContentEditable
      ) {
        return;
      }
      e.preventDefault();
      toggle();
    };
    window.addEventListener('keydown', handler);
    return () => window.removeEventListener('keydown', handler);
    // pathname không trigger re-bind, listener cùng instance ổn định.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [toggle, isOpen]);

  // Reference pathname để future per-route shortcut additions không cần đổi
  // signature. Hiện không dùng — guard tomorrow có thể swap vào.
  void pathname;
}
